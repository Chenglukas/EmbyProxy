package proxy

// 稳定性 / 吞吐压测（默认参与 `go test ./...`，用 -short 跳过）。
//
// 目标：把反代最容易被压垮的几条路径钉在测试里，回归时立刻暴露：
//   - 单流 / 并发流吞吐（流水线拷贝 + 缓冲预算）
//   - 客户端中途断开（goroutine / 缓冲预算泄漏）
//   - 上游中途断流（Range 续传必须补齐字节，且不能挂死）
//   - 上游迟迟不给响应头（attempt 超时 + 故障切换）
//   - 图片缓存并发回源（单飞，只打一次上游）
//   - WebSocket 双向转发（握手 + 回显 + 连接关闭后不泄漏 goroutine）
//   - Range 语义（206 / 416 / 多段）

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"embyproxy/internal/config"
	"embyproxy/internal/identity"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

const (
	stressMiB            = 1 << 20
	stressSettleDeadline = 8 * time.Second
)

// ---------------------------------------------------------------------------
// 假上游：一个够像 Emby 的源站，带 Range / ETag / 断流 / 延迟 / 图片 / WS。
// ---------------------------------------------------------------------------

type stressOrigin struct {
	srv        *httptest.Server
	size       int64 // 媒体文件大小
	cutAt      int64 // >0：无 Range 的首个 GET 写到这里就掐断连接
	imageFetch atomic.Int64
	mediaFetch atomic.Int64
	slowHeader time.Duration
}

func newStressOrigin(t *testing.T, size int64) *stressOrigin {
	t.Helper()
	o := &stressOrigin{size: size}
	mux := http.NewServeMux()

	// 媒体流：完整 200 / Range 206 / 416 都支持，ETag 强校验，允许续传。
	mux.HandleFunc("/emby/videos/1/stream.mp4", func(w http.ResponseWriter, r *http.Request) {
		o.mediaFetch.Add(1)
		h := w.Header()
		h.Set("Content-Type", "video/mp4")
		h.Set("Accept-Ranges", "bytes")
		h.Set("ETag", `"stress-v1"`)
		h.Set("Last-Modified", time.Now().Add(-time.Hour).UTC().Format(http.TimeFormat))

		start, length, ok := parseStressRange(r.Header.Get("Range"), o.size)
		if !ok {
			h.Set("Content-Range", fmt.Sprintf("bytes */%d", o.size))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if start > 0 || length != o.size {
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, o.size))
			h.Set("Content-Length", fmt.Sprintf("%d", length))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			h.Set("Content-Length", fmt.Sprintf("%d", o.size))
			w.WriteHeader(http.StatusOK)
		}

		chunk := make([]byte, 256<<10)
		var sent int64
		limit := length
		// 首段故意断流：模拟上游抖动/被墙，逼代理走 Range 续传。
		if o.cutAt > 0 && start == 0 {
			limit = o.cutAt
		}
		for sent < limit {
			n := int64(len(chunk))
			if rem := limit - sent; rem < n {
				n = rem
			}
			stressPattern(start+sent, chunk[:n])
			if _, err := w.Write(chunk[:n]); err != nil {
				if o.cutAt > 0 && start == 0 {
					abortStressConn(w)
				}
				return
			}
			sent += n
		}
		if o.cutAt > 0 && start == 0 && sent < length {
			abortStressConn(w)
		}
	})

	// 图片：带 ETag，统计真实回源次数。
	imageBytes := []byte("\x89PNG\r\n\x1a\nstress-image-body")
	mux.HandleFunc("/emby/Items/1/Images/Primary", func(w http.ResponseWriter, r *http.Request) {
		o.imageFetch.Add(1)
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("ETag", `"img-v1"`)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(imageBytes)))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(imageBytes)
	})

	// HLS 清单：绝对地址，供 URL 重写路径走一遍。
	mux.HandleFunc("/emby/videos/1/master.m3u8", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		fmt.Fprintf(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\n%s/emby/videos/1/seg0.ts\n", strings.TrimSuffix(o.srvURL(r), "/"))
	})

	// 系统信息：LocalAddress 应被改写。
	mux.HandleFunc("/emby/System/Info", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ServerName":"origin","LocalAddress":"http://10.9.9.9:8096","Version":"4.8"}`)
	})

	// 慢上游：迟迟不给响应头，用来触发 attempt 超时与故障切换。
	mux.HandleFunc("/emby/slow/info", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(o.slowHeader)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ServerName":"slow"}`)
	})

	// WebSocket 回显。
	mux.HandleFunc("/embywebsocket", func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		_ = rw.Flush()
		buf := make([]byte, 4096)
		for {
			n, err := rw.Read(buf)
			if n > 0 {
				if _, werr := conn.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	})

	o.srv = httptest.NewServer(mux)
	t.Cleanup(o.srv.Close)
	return o
}

func (o *stressOrigin) srvURL(r *http.Request) string {
	if r == nil {
		return o.srv.URL
	}
	return "http://" + r.Host
}

func abortStressConn(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if conn, _, err := hj.Hijack(); err == nil {
			_ = conn.Close()
			return
		}
	}
	panic(http.ErrAbortHandler)
}

func parseStressRange(value string, size int64) (int64, int64, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, size, true
	}
	if !strings.HasPrefix(value, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimPrefix(value, "bytes=")
	if strings.Contains(spec, ",") {
		// 多段请求在压测里不需要真正的 multipart，返回整体即可。
		return 0, size, true
	}
	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	var start, end int64 = 0, size - 1
	if parts[0] != "" {
		if _, err := fmt.Sscanf(parts[0], "%d", &start); err != nil {
			return 0, 0, false
		}
	}
	if parts[1] != "" {
		if _, err := fmt.Sscanf(parts[1], "%d", &end); err != nil {
			return 0, 0, false
		}
	}
	if start < 0 || start >= size || end < start {
		return 0, 0, false
	}
	if end >= size {
		end = size - 1
	}
	return start, end - start + 1, true
}

// ---------------------------------------------------------------------------
// 被测环境
// ---------------------------------------------------------------------------

type stressEnv struct {
	h      *Handler
	server *httptest.Server
	origin *stressOrigin
	store  *storage.Store
	node   storage.Node
}

func newStressEnv(t *testing.T, size int64) *stressEnv {
	t.Helper()
	origin := newStressOrigin(t, size)
	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	node := storage.Node{Name: "stress", Target: origin.srv.URL}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{CWD: t.TempDir()}
	ids := identity.NewManager(store)
	h := New(cfg, store, ids, logging.New("silent", false))
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return &stressEnv{h: h, server: server, origin: origin, store: store, node: node}
}

func (e *stressEnv) url(path string) string { return e.server.URL + "/stress" + path }

func (e *stressEnv) closeUpstreamIdleConns() {
	for _, c := range []*http.Client{
		e.h.noRedirectClient,
		e.h.defaultFollowClient,
		e.h.playbackActionClient,
		e.h.playbackStreamClient,
		e.h.playbackStreamProbeClient,
		e.h.imageFollowClient,
		e.h.rawDirectClient,
	} {
		if c != nil {
			c.CloseIdleConnections()
		}
	}
}

// verifyStreamPattern 边收边校验，避免 io.ReadAll 把整段视频堆进测试进程（会污染堆指标）。
func verifyStreamPattern(client *http.Client, url string, start int64) error {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if start > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("status=%d", res.StatusCode)
	}
	buf := make([]byte, 256<<10)
	offset := start
	for {
		n, err := res.Body.Read(buf)
		if n > 0 {
			if verr := verifyStressPattern(offset, buf[:n]); verr != nil {
				return verr
			}
			offset += int64(n)
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func stressClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 128,
		DisableCompression:  true,
		ForceAttemptHTTP2:   false,
		IdleConnTimeout:     30 * time.Second,
	}, Timeout: 2 * time.Minute}
}

func waitForGoroutines(t *testing.T, base int, slack int) int {
	t.Helper()
	deadline := time.Now().Add(stressSettleDeadline)
	last := runtime.NumGoroutine()
	for time.Now().Before(deadline) {
		last = runtime.NumGoroutine()
		if last <= base+slack {
			return last
		}
		time.Sleep(100 * time.Millisecond)
	}
	return last
}

// waitForStreamBudget 等到预留缓冲全部归还。拷贝的收尾发生在客户端断开之后的一小段
// 时间里，所以这里允许一个很短的收敛窗口；超过窗口仍未归零就是真泄漏。
func waitForStreamBudget(t *testing.T, budget int64) int64 {
	t.Helper()
	deadline := time.Now().Add(stressSettleDeadline)
	var reserved int64
	for time.Now().Before(deadline) {
		reserved, _ = StreamBudget()
		if reserved == 0 {
			return reserved
		}
		time.Sleep(50 * time.Millisecond)
	}
	return reserved
}

// ---------------------------------------------------------------------------
// 1. 吞吐
// ---------------------------------------------------------------------------

func TestStressSingleStreamThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 128 * stressMiB
	env := newStressEnv(t, size)
	client := stressClient()

	start := time.Now()
	res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", res.StatusCode)
	}
	n, err := io.Copy(io.Discard, res.Body)
	if err != nil {
		t.Fatalf("copy: %v", err)
	}
	if n != size {
		t.Fatalf("bytes=%d want=%d", n, size)
	}
	elapsed := time.Since(start)
	rate := float64(n) / (1024 * 1024) / elapsed.Seconds()
	t.Logf("单流 %d MiB: %s => %.1f MiB/s", n/stressMiB, elapsed.Round(time.Millisecond), rate)
	if rate < 100 {
		t.Fatalf("单流吞吐过低: %.1f MiB/s", rate)
	}
}

func TestStressConcurrentThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const (
		conns = 8
		size  = 32 * stressMiB
	)
	env := newStressEnv(t, size)
	client := stressClient()

	before, limit := StreamBudget()
	if before != 0 {
		t.Fatalf("压测开始前缓冲预算未归零: reserved=%d", before)
	}

	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, conns)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
			if err != nil {
				errs <- err
				return
			}
			defer res.Body.Close()
			n, err := io.Copy(io.Discard, res.Body)
			if err != nil {
				errs <- err
				return
			}
			if n != size {
				errs <- fmt.Errorf("bytes=%d want=%d", n, size)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	total := float64(conns*size) / (1024 * 1024)
	t.Logf("%d 并发 x %d MiB: %s => %.1f MiB/s 聚合", conns, size/stressMiB, elapsed.Round(time.Millisecond), total/elapsed.Seconds())

	reserved := waitForStreamBudget(t, limit)
	if reserved != 0 {
		t.Fatalf("并发结束后缓冲预算泄漏: reserved=%d limit=%d", reserved, limit)
	}
}

// ---------------------------------------------------------------------------
// 2. 客户端中途断开：不泄漏 goroutine / 缓冲预算
// ---------------------------------------------------------------------------

func TestStressClientAbortChurn(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const (
		aborts = 240
		size   = 16 * stressMiB
	)
	env := newStressEnv(t, size)
	client := stressClient()

	base := runtime.NumGoroutine()
	var wg sync.WaitGroup
	sem := make(chan struct{}, 24)
	for i := 0; i < aborts; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
			if err != nil {
				return
			}
			// 读一点点就跑，模拟拖动进度条 / 切换码率。
			buf := make([]byte, 128<<10)
			_, _ = res.Body.Read(buf)
			_ = res.Body.Close()
		}()
	}
	wg.Wait()

	_, limit := StreamBudget()
	final := waitForGoroutines(t, base, 24)
	reserved := waitForStreamBudget(t, limit)
	t.Logf("aborts=%d goroutines base=%d final=%d reserved=%d/%d", aborts, base, final, reserved, limit)
	if final > base+24 {
		t.Fatalf("goroutine 泄漏: base=%d final=%d", base, final)
	}
	if reserved != 0 {
		t.Fatalf("缓冲预算泄漏: reserved=%d", reserved)
	}
}

// ---------------------------------------------------------------------------
// 3. 上游中途断流：必须用 Range 续传把字节补齐
// ---------------------------------------------------------------------------

func TestStressUpstreamCutResume(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 24 * stressMiB
	env := newStressEnv(t, size)
	env.origin.cutAt = 8 * stressMiB
	client := stressClient()

	res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", res.StatusCode)
	}
	if got := res.Header.Get("Content-Length"); got != fmt.Sprintf("%d", size) {
		t.Fatalf("Content-Length=%q want=%d", got, size)
	}
	n, err := io.Copy(io.Discard, res.Body)
	if err != nil {
		t.Fatalf("续传后读体失败: %v (已读 %d)", err, n)
	}
	if n != size {
		t.Fatalf("续传字节数不对: got=%d want=%d", n, size)
	}
	if fetch := env.origin.mediaFetch.Load(); fetch < 2 {
		t.Fatalf("上游只被请求 %d 次，续传没有发生", fetch)
	}
	t.Logf("上游断流后续传补齐 %d MiB, 上游请求 %d 次", n/stressMiB, env.origin.mediaFetch.Load())
}

// 没有 ETag / Last-Modified 的上游不能续传：必须干净收尾，不能挂死。
func TestStressUpstreamCutWithoutValidator(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	// 换一个不带校验头的上游。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", 8*stressMiB))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 2*stressMiB))
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	defer srv.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	node := storage.Node{Name: "raw", Target: srv.URL}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatal(err)
	}
	h := New(config.Config{CWD: t.TempDir()}, store, identity.NewManager(store), logging.New("silent", false))
	ts := httptest.NewServer(h)
	defer ts.Close()

	client := stressClient()
	done := make(chan struct{})
	go func() {
		defer close(done)
		res, err := client.Get(ts.URL + "/raw/emby/videos/1/stream.mp4")
		if err != nil {
			return
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, res.Body)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("上游断流且不可续传时代理挂死")
	}
}

// ---------------------------------------------------------------------------
// 4. 上游不给响应头：attempt 超时 + 切到下一个 target
// ---------------------------------------------------------------------------

func TestStressFailoverOnHeaderTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Second)
		_, _ = io.WriteString(w, `{"ServerName":"slow"}`)
	}))
	defer slow.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ServerName":"healthy"}`)
	}))
	defer healthy.Close()

	store, err := storage.New(filepath.Join(t.TempDir(), "proxy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	node := storage.Node{Name: "fo", Target: slow.URL + "," + healthy.URL}
	if err := store.SaveNode(context.Background(), "admin", node); err != nil {
		t.Fatal(err)
	}
	h := New(config.Config{CWD: t.TempDir()}, store, identity.NewManager(store), logging.New("silent", false))
	h.targetAttemptTimeout = 300 * time.Millisecond
	ts := httptest.NewServer(h)
	defer ts.Close()

	client := stressClient()
	start := time.Now()
	res, err := client.Get(ts.URL + "/fo/emby/System/Info")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	elapsed := time.Since(start)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", res.StatusCode, body)
	}
	if !strings.Contains(string(body), "healthy") {
		t.Fatalf("没有切到健康 target: %s", body)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("故障切换太慢: %s", elapsed)
	}
	t.Logf("故障切换 %s 内完成，响应来自健康 target", elapsed.Round(time.Millisecond))
}

// ---------------------------------------------------------------------------
// 5. 图片缓存：并发回源只打一次上游，命中后不再回源
// ---------------------------------------------------------------------------

func TestStressImageCacheStampede(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	env := newStressEnv(t, 8*stressMiB)
	cfg := storage.DefaultSystemConfig()
	cfg.ImageCacheEnabled = true
	if err := env.store.SaveSystemConfig(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}

	client := stressClient()
	const clients = 40
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := client.Get(env.url("/emby/Items/1/Images/Primary"))
			if err != nil {
				errs <- err
				return
			}
			defer res.Body.Close()
			if res.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("status=%d", res.StatusCode)
				return
			}
			body, err := io.ReadAll(res.Body)
			if err != nil {
				errs <- err
				return
			}
			if !strings.HasPrefix(string(body), "\x89PNG") {
				errs <- fmt.Errorf("body=%q", body)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	fetches := env.origin.imageFetch.Load()
	if fetches != 1 {
		t.Fatalf("并发 %d 个请求打了 %d 次上游，单飞失效", clients, fetches)
	}
	// 再打一次，必须命中缓存。
	res, err := client.Get(env.url("/emby/Items/1/Images/Primary"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	if got := env.origin.imageFetch.Load(); got != fetches {
		t.Fatalf("缓存命中后又回源了: %d -> %d", fetches, got)
	}
}

// ---------------------------------------------------------------------------
// 6. Range 语义
// ---------------------------------------------------------------------------

func TestStressRangeRequests(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 16 * stressMiB
	env := newStressEnv(t, size)
	client := stressClient()

	req, _ := http.NewRequest(http.MethodGet, env.url("/emby/videos/1/stream.mp4"), nil)
	req.Header.Set("Range", "bytes=1048576-2097151")
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusPartialContent {
		t.Fatalf("status=%d want 206", res.StatusCode)
	}
	if len(body) != 1048576 {
		t.Fatalf("range 长度=%d want 1048576", len(body))
	}
	if got := res.Header.Get("Content-Range"); !strings.HasPrefix(got, "bytes 1048576-2097151/") {
		t.Fatalf("Content-Range=%q", got)
	}
	if res.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("Accept-Ranges=%q", res.Header.Get("Accept-Ranges"))
	}

	// 越界 Range → 416 原样透传。
	req, _ = http.NewRequest(http.MethodGet, env.url("/emby/videos/1/stream.mp4"), nil)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-", size+1024))
	res, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusRequestedRangeNotSatisfiable && res.StatusCode != http.StatusOK {
		t.Fatalf("越界 range status=%d", res.StatusCode)
	}
}

// ---------------------------------------------------------------------------
// 7. WebSocket 双向转发 + 关闭后不泄漏
// ---------------------------------------------------------------------------

func TestStressWebSocketEcho(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	env := newStressEnv(t, stressMiB)
	base := runtime.NumGoroutine()

	addr := strings.TrimPrefix(env.server.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	req := "GET /stress/embywebsocket HTTP/1.1\r\nHost: " + addr +
		"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	// 先把握手响应头读干净：读到空行为止，避免把剩余的头部当成回显数据。
	var head strings.Builder
	buf := make([]byte, 512)
	for !strings.Contains(head.String(), "\r\n\r\n") {
		n, err := conn.Read(buf)
		if err != nil {
			t.Fatalf("握手读取失败: %v", err)
		}
		head.Write(buf[:n])
		if head.Len() > 8192 {
			t.Fatalf("握手响应过长: %q", head.String())
		}
	}
	if !strings.Contains(head.String(), "101") {
		t.Fatalf("握手失败: %q", head.String())
	}
	if _, err := conn.Write([]byte("ping-through-proxy")); err != nil {
		t.Fatal(err)
	}
	echo := make([]byte, len("ping-through-proxy"))
	if _, err := io.ReadFull(conn, echo); err != nil {
		t.Fatalf("回显读取失败: %v", err)
	}
	if string(echo) != "ping-through-proxy" {
		t.Fatalf("回显内容=%q", echo)
	}
	_ = conn.Close()

	if final := waitForGoroutines(t, base, 8); final > base+8 {
		t.Fatalf("WS 关闭后 goroutine 泄漏: base=%d final=%d", base, final)
	}
}

// ---------------------------------------------------------------------------
// 8. 小请求风暴：API/清单类请求的延迟与稳定性
// ---------------------------------------------------------------------------

func TestStressSmallRequestStorm(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	env := newStressEnv(t, stressMiB)
	client := stressClient()
	const total = 600
	var wg sync.WaitGroup
	sem := make(chan struct{}, 32)
	var failures atomic.Int64
	for i := 0; i < total; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			res, err := client.Get(env.url("/emby/System/Info"))
			if err != nil {
				failures.Add(1)
				return
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != http.StatusOK {
				failures.Add(1)
				return
			}
			// LocalAddress 必须被改写成代理自己的地址。
			if strings.Contains(string(body), "10.9.9.9") {
				failures.Add(1)
			}
		}()
	}
	wg.Wait()
	if f := failures.Load(); f > 0 {
		t.Fatalf("%d/%d 个小请求失败或被改写错误", f, total)
	}
}

// ---------------------------------------------------------------------------
// 9. 速度归因：同一条链路直连源站 vs 经过反代
// ---------------------------------------------------------------------------

func stressDownload(client *http.Client, url string, want int64) (int64, time.Duration, error) {
	start := time.Now()
	res, err := client.Get(url)
	if err != nil {
		return 0, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 0, 0, fmt.Errorf("status=%d", res.StatusCode)
	}
	n, err := io.Copy(io.Discard, res.Body)
	elapsed := time.Since(start)
	if err != nil {
		return n, elapsed, err
	}
	if n != want {
		return n, elapsed, fmt.Errorf("bytes=%d want=%d", n, want)
	}
	return n, elapsed, nil
}

func TestStressProxyOverheadVsDirect(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 128 * stressMiB
	env := newStressEnv(t, size)
	client := stressClient()

	// 各跑两轮，取较快的一轮，避开首轮建连 / 预热噪声。
	best := func(u string) float64 {
		var bestRate float64
		for i := 0; i < 2; i++ {
			n, el, err := stressDownload(client, u, size)
			if err != nil {
				t.Fatalf("%s: %v", u, err)
			}
			rate := float64(n) / (1024 * 1024) / el.Seconds()
			if rate > bestRate {
				bestRate = rate
			}
		}
		return bestRate
	}
	directRate := best(env.origin.srv.URL + "/emby/videos/1/stream.mp4")
	proxyRate := best(env.url("/emby/videos/1/stream.mp4"))
	ratio := proxyRate / directRate
	t.Logf("直连源站 %.1f MiB/s；经反代 %.1f MiB/s；保留率 %.0f%%", directRate, proxyRate, ratio*100)
	if proxyRate < 100 {
		t.Fatalf("经反代单流吞吐过低: %.1f MiB/s", proxyRate)
	}
	if ratio < 0.25 {
		t.Fatalf("反代相对直连只剩 %.0f%%，拷贝路径异常", ratio*100)
	}
}

// ---------------------------------------------------------------------------
// 10. 缓冲预算收缩：高并发下不许 OOM，字节也不许错
// ---------------------------------------------------------------------------

func TestStressBudgetShrinkUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const (
		conns = 48
		size  = 4 * stressMiB
	)
	env := newStressEnv(t, size)

	original := streamBudgetLimits.Load()
	streamBudgetLimits.Store(24 << 20) // 逼近 512 MiB 容器里的真实挤压
	defer streamBudgetLimits.Store(original)

	client := stressClient()
	var wg sync.WaitGroup
	errs := make(chan error, conns)
	var peakReserved atomic.Int64
	stopSampling := make(chan struct{})
	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampling:
				return
			case <-ticker.C:
				if r, _ := StreamBudget(); r > peakReserved.Load() {
					peakReserved.Store(r)
				}
			}
		}
	}()

	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
			if err != nil {
				errs <- err
				return
			}
			defer res.Body.Close()
			n, err := io.Copy(io.Discard, res.Body)
			if err != nil {
				errs <- err
				return
			}
			if n != size {
				errs <- fmt.Errorf("bytes=%d want=%d", n, size)
			}
		}()
	}
	wg.Wait()
	close(stopSampling)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("%d 并发 x %d MiB，预算 24 MiB：峰值预留 %.1f MiB，HeapAlloc %.1f MiB，峰值 goroutine 已收敛",
		conns, size/stressMiB, float64(peakReserved.Load())/(1024*1024), float64(ms.HeapAlloc)/(1024*1024))
	if peak := peakReserved.Load(); peak > 24<<20 {
		t.Fatalf("预留超出预算上限: %d > %d", peak, int64(24<<20))
	}
	if ms.HeapAlloc > 512<<20 {
		t.Fatalf("堆占用过高: %.1f MiB", float64(ms.HeapAlloc)/(1024*1024))
	}
	if reserved := waitForStreamBudget(t, 24<<20); reserved != 0 {
		t.Fatalf("预算未归还: %d", reserved)
	}
}

// ---------------------------------------------------------------------------
// 11. 字节级正确性：Range / 偏移改写不许错位
// ---------------------------------------------------------------------------

// stressPatternByte 让同一份字节在任意绝对偏移上都可复算，任何错位都会被抓到。
func stressPatternByte(offset int64) byte {
	v := (offset*7 + 13) % 251
	if v < 0 {
		v += 251
	}
	return byte(v)
}

func stressPattern(offset int64, buf []byte) {
	for i := range buf {
		buf[i] = stressPatternByte(offset + int64(i))
	}
}

func verifyStressPattern(offset int64, data []byte) error {
	for i := range data {
		if want := stressPatternByte(offset + int64(i)); data[i] != want {
			return fmt.Errorf("偏移 %d 处字节不符（相对第 %d 字节）: got=%#x want=%#x", offset+int64(i), i, data[i], want)
		}
	}
	return nil
}

func TestStressRangeByteCorrectness(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 32 * stressMiB
	env := newStressEnv(t, size)
	client := stressClient()

	seed := int64(20261213)
	for i := 0; i < 24; i++ {
		seed = (seed*6364136223846793005 + 1442695040888963407) & 0x7fffffffffffffff
		start := seed % (size - 1)
		seed = (seed*6364136223846793005 + 1442695040888963407) & 0x7fffffffffffffff
		length := (seed % (size - start))
		if length > 3*stressMiB {
			length = 3 * stressMiB
		}
		if length == 0 {
			continue
		}
		req, _ := http.NewRequest(http.MethodGet, env.url("/emby/videos/1/stream.mp4"), nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, start+length-1))
		res, err := client.Do(req)
		if err != nil {
			t.Fatalf("range %d-%d: %v", start, start+length-1, err)
		}
		if res.StatusCode != http.StatusPartialContent {
			res.Body.Close()
			t.Fatalf("range %d-%d: status=%d", start, start+length-1, res.StatusCode)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			t.Fatalf("range %d-%d: 读取失败 %v", start, start+length-1, err)
		}
		if int64(len(body)) != length {
			t.Fatalf("range %d-%d: 字节数 %d != %d", start, start+length-1, len(body), length)
		}
		if err := verifyStressPattern(start, body); err != nil {
			t.Fatalf("range %d-%d: %v", start, start+length-1, err)
		}
	}
}

// ---------------------------------------------------------------------------
// 12. 池化连接被上游单方面关掉：必须自动重试，不能给客户端 502
// ---------------------------------------------------------------------------

func TestStressStalePooledConnReuse(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	const size = 1 * stressMiB
	env := newStressEnv(t, size)
	// 上游空闲 3ms 就关连接，远小于反代侧 IdleConnTimeout，必然出现「拿到死连接」。
	env.origin.srv.Config.IdleTimeout = 3 * time.Millisecond

	client := stressClient()
	for i := 0; i < 40; i++ {
		res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
		if err != nil {
			t.Fatalf("第 %d 次请求失败: %v", i, err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			t.Fatalf("第 %d 次读取失败: %v", i, err)
		}
		if res.StatusCode != http.StatusOK {
			t.Fatalf("第 %d 次状态码=%d（死连接未被重试）", i, res.StatusCode)
		}
		if int64(len(body)) != size {
			t.Fatalf("第 %d 次字节数=%d", i, len(body))
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// 13. 混合流量长跑：跑一段时间，看指标是否随时间单调上涨
// ---------------------------------------------------------------------------

func TestStressSoakMixedTraffic(t *testing.T) {
	if testing.Short() {
		t.Skip("stress")
	}
	duration := 12 * time.Second
	if d := os.Getenv("EMBYPROXY_SOAK"); d != "" {
		if v, err := time.ParseDuration(d); err == nil && v > 0 {
			duration = v
		}
	}
	const size = 8 * stressMiB
	env := newStressEnv(t, size)
	client := stressClient()

	base := waitForGoroutines(t, runtime.NumGoroutine(), 8)
	var failures atomic.Int64
	var firstErr atomic.Value
	record := func(err error) {
		failures.Add(1)
		firstErr.CompareAndSwap(nil, err)
	}

	deadline := time.Now().Add(duration)
	var wg sync.WaitGroup
	// 正片播放：完整拉流并逐段校验（不落整段到内存）
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				if err := verifyStreamPattern(client, env.url("/emby/videos/1/stream.mp4"), 0); err != nil {
					record(err)
				}
			}
		}()
	}
	// 拖进度条：随机 Range
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			for time.Now().Before(deadline) {
				seed = (seed*6364136223846793005 + 1442695040888963407) & 0x7fffffffffffffff
				start := seed % (size - 1)
				if start+int64(1<<20) > size {
					start = size - (1 << 20)
				}
				if start < 0 {
					start = 0
				}
				req, _ := http.NewRequest(http.MethodGet, env.url("/emby/videos/1/stream.mp4"), nil)
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
				res, err := client.Do(req)
				if err != nil {
					record(err)
					continue
				}
				if res.StatusCode != http.StatusPartialContent {
					res.Body.Close()
					record(fmt.Errorf("range status=%d", res.StatusCode))
					continue
				}
				buf := make([]byte, 256<<10)
				offset := start
				want := int64(1 << 20)
				for got := int64(0); got < want; {
					n, rerr := res.Body.Read(buf)
					if n > 0 {
						if verr := verifyStressPattern(offset, buf[:n]); verr != nil {
							record(verr)
							break
						}
						offset += int64(n)
						got += int64(n)
					}
					if rerr != nil {
						if rerr != io.EOF {
							record(rerr)
						}
						break
					}
				}
				res.Body.Close()
			}
		}(int64(i)*7919 + 17)
	}
	// 元数据 + 图片
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				for _, path := range []string{"/emby/System/Info", "/emby/Items/1/Images/Primary", "/emby/videos/1/master.m3u8"} {
					res, err := client.Get(env.url(path))
					if err != nil {
						record(err)
						continue
					}
					_, _ = io.Copy(io.Discard, res.Body)
					res.Body.Close()
					if res.StatusCode != http.StatusOK {
						record(fmt.Errorf("%s status=%d", path, res.StatusCode))
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	// 中途退出（关播放器 / 切码率）
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 64<<10)
			for time.Now().Before(deadline) {
				res, err := client.Get(env.url("/emby/videos/1/stream.mp4"))
				if err != nil {
					record(err)
					continue
				}
				_, _ = res.Body.Read(buf)
				res.Body.Close()
				time.Sleep(3 * time.Millisecond)
			}
		}()
	}

	// 采样：只看是否随时间单调上涨。
	type sample struct {
		at       time.Duration
		goros    int
		heapMiB  float64
		reserved int64
	}
	var samples []sample
	start := time.Now()
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				reserved, _ := StreamBudget()
				samples = append(samples, sample{
					at:       time.Since(start),
					goros:    runtime.NumGoroutine(),
					heapMiB:  float64(ms.HeapAlloc) / (1024 * 1024),
					reserved: reserved,
				})
			}
		}
	}()
	wg.Wait()
	close(done)
	time.Sleep(300 * time.Millisecond)

	for _, s := range samples {
		t.Logf("t=%5.1fs goroutines=%3d heap=%6.1f MiB reserved=%.1f MiB", s.at.Seconds(), s.goros, s.heapMiB, float64(s.reserved)/(1024*1024))
	}
	if n := len(samples); n >= 6 {
		// 判断的是"有没有随时间持续上涨"，不是某一趟的瞬时值：这里 16 个并发客户端
		// （其中 4 个每轮都新建连接）会让连接池反复扩缩，单点采样上下浮动几十个
		// goroutine 属于正常抖动（本机实测 185～236 来回跳）。所以取前 1/3 与后 1/3
		// 的中位数比较，容差随观测窗口增长（12s 窗口约 72 个）；真按每次请求漏一个
		// goroutine，12s 内早就远超这个量。
		early, late := samples[:n/3], samples[2*n/3:]
		earlyGoros := make([]int, len(early))
		lateGoros := make([]int, len(late))
		earlyHeap := make([]float64, len(early))
		lateHeap := make([]float64, len(late))
		for i, s := range early {
			earlyGoros[i], earlyHeap[i] = s.goros, s.heapMiB
		}
		for i, s := range late {
			lateGoros[i], lateHeap[i] = s.goros, s.heapMiB
		}
		g0, g1 := medianInt(earlyGoros), medianInt(lateGoros)
		h0, h1 := medianFloat(earlyHeap), medianFloat(lateHeap)
		spanSec := late[len(late)-1].at.Seconds() - early[0].at.Seconds()
		slack := 24.0 + 4*spanSec
		t.Logf("前段(中位数) goroutines=%d heap=%.1f MiB → 后段(中位数) goroutines=%d heap=%.1f MiB，容差 +%.0f 个",
			g0, h0, g1, h1, slack)
		if float64(g1) > float64(g0)+slack {
			t.Fatalf("goroutine 随时间上涨: %d → %d（容差 +%.0f）", g0, g1, slack)
		}
		if h1 > h0*2+128 {
			t.Fatalf("堆随时间上涨: %.1f MiB → %.1f MiB", h0, h1)
		}
	}
	if got := failures.Load(); got != 0 {
		t.Fatalf("混合流量出现 %d 次失败，首个错误: %v", got, firstErr.Load())
	}
	// 池化连接本身会常驻一对读写 goroutine，先显式关掉再判断是否泄漏：
	// 否则量到的是 keep-alive 连接数，不是泄漏。
	client.CloseIdleConnections()
	env.closeUpstreamIdleConns()
	final := waitForGoroutines(t, base, 12)
	t.Logf("收尾 goroutines base=%d final=%d（已关闭两侧空闲连接）", base, final)
	if final > base+12 {
		t.Fatalf("goroutine 未收敛: base=%d final=%d", base, final)
	}
	if reserved := waitForStreamBudget(t, 0); reserved != 0 {
		t.Fatalf("缓冲预算未归还: %d", reserved)
	}
}

// medianInt / medianFloat 取一组采样值的中位数，用来抵掉单个采样点的抖动。
func medianInt(xs []int) int {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]int(nil), xs...)
	sort.Ints(cp)
	return cp[(len(cp)-1)/2]
}

func medianFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]float64(nil), xs...)
	sort.Float64s(cp)
	return cp[(len(cp)-1)/2]
}
