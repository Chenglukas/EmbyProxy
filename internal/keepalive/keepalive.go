// Package keepalive executes the recurring "keep the upstream account alive"
// actions configured per node: a login, a playback session of a minimum length,
// or a plain check-in request.
//
// The engine is deliberately stateless apart from storage.KeepaliveRuleState:
// every decision to run is derived from the rule (EveryDays / At) plus the last
// run timestamp, so a restart never loses or duplicates a run beyond one tick.
package keepalive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"embyproxy/internal/identity"
	"embyproxy/internal/logging"
	"embyproxy/internal/storage"
)

const (
	// uidAdmin is the account the keepalive engine reads nodes from.
	uidAdmin = "admin"

	// tickInterval is how often the scheduler looks for due rules.
	tickInterval = 30 * time.Second
	// failureRetryInterval / skipRetryInterval bound how long a broken rule stays
	// dormant: the configured EveryDays only applies after a successful run.
	failureRetryInterval = 5 * time.Minute
	skipRetryInterval    = time.Hour

	// requestTimeout bounds a single upstream HTTP request.
	requestTimeout = 20 * time.Second

	// embyUserAgent mimics a real Emby web client so upstream rate limits and
	// "same client" checks behave like a human session.
	embyUserAgent = "Emby/4.8.0 (Windows; 10.0) Emby Web/4.8.0"

	defaultPlaySeconds = 120
	minPlaySeconds     = 5
	maxPlaySeconds     = 3600

	// progressEvery is the playback progress cadence in seconds of playback.
	progressEvery = 10
	// ticksPerSecond is the number of 100ns ticks in one second (Emby unit).
	ticksPerSecond = 10_000_000
)

// Rule execution statuses stored in storage.KeepaliveRuleState.LastStatus.
const (
	StatusOK      = "ok"
	StatusFailed  = "failed"
	StatusSkipped = "skipped"
	StatusRunning = "running"
)

// ErrRuleRunning is returned when the same node+rule is already executing.
var ErrRuleRunning = errors.New("规则正在执行")

// RuleResult is the outcome of one rule execution.
type RuleResult struct {
	Node      string `json:"node"`
	RuleID    string `json:"ruleId"`
	Status    string `json:"status"`
	Detail    string `json:"detail,omitempty"`
	Error     string `json:"error,omitempty"`
	LastRunTS int64  `json:"lastRunTs"`
}

// Runner schedules and executes keepalive rules.
type Runner struct {
	store  *storage.Store
	log    *logging.Logger
	client *http.Client
	// ids resolves the impersonated identity (shared device ID) so keepalive
	// traffic looks like the same client as everything else proxied to the node.
	ids *identity.Manager
	now func() time.Time
	// unit is the wall-clock length of one "second" of playback. Production
	// keeps 1s; tests shrink it so a play rule finishes instantly.
	unit time.Duration
	// verifyDelay is how long to wait before re-reading UserData after a play.
	// Emby writes UserData asynchronously on some servers, so one short retry
	// avoids reporting a false negative.
	verifyDelay time.Duration

	mu    sync.Mutex
	locks map[string]*sync.Mutex

	lifecycleMu  sync.Mutex
	lifecycleCtx context.Context
	wg           sync.WaitGroup
}

// New builds a runner bound to store. log may be nil.
func New(store *storage.Store, log *logging.Logger) *Runner {
	return NewWithIdentity(store, log, nil)
}

// NewWithIdentity builds a runner that also honours each node's impersonation
// settings (client label plus shared device ID).
func NewWithIdentity(store *storage.Store, log *logging.Logger, ids *identity.Manager) *Runner {
	return &Runner{
		store:       store,
		log:         log,
		client:      &http.Client{Timeout: requestTimeout},
		ids:         ids,
		now:         time.Now,
		unit:        time.Second,
		verifyDelay: 1500 * time.Millisecond,
		locks:       map[string]*sync.Mutex{},
	}
}

// Start runs the scheduler loop: one tick every 30 seconds until ctx is done.
func (r *Runner) Start(ctx context.Context) {
	r.lifecycleMu.Lock()
	r.lifecycleCtx = ctx
	r.lifecycleMu.Unlock()
	if r.store != nil {
		resetCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		reset, err := r.store.ResetStaleKeepaliveRuleStates(resetCtx)
		cancel()
		if err != nil {
			r.logf("warn", "重置中断的保号任务状态失败", map[string]any{"event": "keepaliveResetStaleFailed", "error": err.Error()})
		} else if reset > 0 {
			r.logf("info", "已重置上次中断的保号任务", map[string]any{"event": "keepaliveResetStale", "count": reset})
		}
	}
	ticker := time.NewTicker(tickInterval)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer ticker.Stop()
		r.logf("debug", "保号调度已启动", map[string]any{"event": "keepaliveStarted", "tickSeconds": int(tickInterval.Seconds())})
		for {
			select {
			case <-ctx.Done():
				r.logf("debug", "保号调度已停止", map[string]any{"event": "keepaliveStopped"})
				return
			case <-ticker.C:
				r.Tick(ctx)
			}
		}
	}()
}

// Wait blocks until the scheduler loop and every background rule it started
// have returned. The lifecycle context cancels them on shutdown.
func (r *Runner) Wait() {
	if r == nil {
		return
	}
	r.wg.Wait()
}

// backgroundContext keeps request values (logging/tracing) but replaces the
// request's cancellation with the runner's application lifecycle context.
func (r *Runner) backgroundContext(ctx context.Context) (context.Context, func()) {
	base := context.Background()
	r.lifecycleMu.Lock()
	if r.lifecycleCtx != nil {
		base = r.lifecycleCtx
	}
	r.lifecycleMu.Unlock()
	if base.Err() != nil {
		done, cancel := context.WithCancel(context.Background())
		cancel()
		return done, func() {}
	}
	merged, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(base, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}

// Tick performs one scheduling pass over every node and rule.
func (r *Runner) Tick(ctx context.Context) {
	if r.store == nil {
		return
	}
	nodes, err := r.store.ListNodes(ctx, uidAdmin)
	if err != nil {
		r.logf("error", "读取节点失败", map[string]any{"event": "keepaliveListNodesFailed", "error": err.Error()})
		return
	}
	for _, node := range nodes {
		for _, rule := range node.KeepaliveRules {
			if !rule.Enabled {
				continue
			}
			// Each rule is re-read and re-checked under its per-rule lock. The
			// old single pass snapshot could re-run a rule that a concurrent
			// manual trigger had already completed.
			if res, ran := r.runIfDue(ctx, node, rule); ran {
				r.logResult(res)
			}
		}
	}
}

// RunRule executes one rule synchronously and returns the human readable
// detail. A failed run returns a non-nil error carrying the same message.
func (r *Runner) RunRule(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (string, error) {
	res := r.RunRuleResult(ctx, node, rule)
	switch res.Status {
	case StatusFailed:
		if res.Error == "" {
			return res.Detail, errors.New("执行失败")
		}
		return res.Detail, errors.New(res.Error)
	case StatusRunning:
		return res.Detail, ErrRuleRunning
	}
	return res.Detail, nil
}

// RunRuleResult is RunRule with the full result, so callers can render the
// exact status (ok / failed / skipped / running).
func (r *Runner) RunRuleResult(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) RuleResult {
	return r.runOnce(ctx, node, rule)
}

// RunNode runs every rule configured on the named node ("立即执行全部"),
// regardless of Enabled, because the call is an explicit manual trigger.
func (r *Runner) RunNode(ctx context.Context, nodeName string) []RuleResult {
	name := strings.ToLower(strings.TrimSpace(nodeName))
	if r.store == nil {
		return []RuleResult{{Node: name, Status: StatusFailed, Error: "存储未初始化"}}
	}
	node, err := r.store.GetNode(ctx, uidAdmin, name)
	if err != nil {
		return []RuleResult{{Node: name, Status: StatusFailed, Error: err.Error()}}
	}
	if node == nil {
		return []RuleResult{{Node: name, Status: StatusFailed, Error: "节点不存在"}}
	}
	out := make([]RuleResult, 0, len(node.KeepaliveRules))
	for _, rule := range node.KeepaliveRules {
		out = append(out, r.runOnce(ctx, *node, rule))
	}
	return out
}

// RunInBackground executes rules without blocking the caller. A "running"
// state is written only when a rule actually starts executing (inside runOnce),
// never for queued rules that have not been reached yet. Request cancellation
// is detached, but application shutdown cancels the work and Wait tracks it.
func (r *Runner) RunInBackground(ctx context.Context, node storage.Node, rules []storage.KeepaliveRule) {
	bg, release := r.backgroundContext(ctx)
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer release()
		for _, rule := range rules {
			if bg.Err() != nil {
				return
			}
			res := r.runOnce(bg, node, rule)
			r.logResult(res)
		}
	}()
}

// StateKey is the map key storage uses for one node+rule pair.
func StateKey(node, ruleID string) string {
	return node + "\x00" + ruleID
}

// ShouldRun reports whether a rule is due at now.
//
// What counts depends on rule.Mode:
//
//	window   — the interval (EveryDays + EveryHours) must have elapsed AND now
//	           must fall inside the daily [At, Until] window;
//	interval — only the interval matters, the clock is ignored;
//	daily    — once per calendar day, at the first tick after At.
//
// The window is [At, Until] in local time; an empty Until means "any time after
// At today", and Until earlier than At means the window crosses midnight, so a
// nightly 23:00-03:00 keepalive is a single rule instead of two.
func ShouldRun(now time.Time, rule storage.KeepaliveRule, st storage.KeepaliveRuleState) bool {
	mode := storage.KeepaliveScheduleMode(rule.Mode)
	if mode == storage.KeepaliveModeDaily {
		return dailyDue(now, rule, st)
	}
	if st.LastRunTS > 0 {
		elapsed := now.Sub(time.UnixMilli(st.LastRunTS))
		wait := intervalWait(rule)
		// A failed or skipped run must not consume the whole interval: with a
		// 30-day rule one transient timeout used to silence the rule for a month,
		// which looked like "the keepalive never works". Retry soon instead.
		switch st.LastStatus {
		case StatusFailed:
			wait = failureRetryInterval
		case StatusSkipped:
			wait = skipRetryInterval
		}
		if elapsed < wait {
			return false
		}
	}
	if mode == storage.KeepaliveModeInterval {
		return true
	}
	return inWindow(now, rule.At, rule.Until)
}

// intervalWait turns EveryDays + EveryHours into a duration. A rule that sets
// neither is a daily rule; anything below one hour is clamped up to one hour so
// a stray 0 cannot turn the scheduler into a busy loop.
func intervalWait(rule storage.KeepaliveRule) time.Duration {
	days := rule.EveryDays
	if days < 0 {
		days = 0
	}
	hours := rule.EveryHours
	if hours < 0 {
		hours = 0
	}
	wait := time.Duration(days)*24*time.Hour + time.Duration(hours)*time.Hour
	if wait < time.Hour {
		wait = 24 * time.Hour
	}
	return wait
}

// dailyDue reports whether a "every day at At" rule still owes today's run.
// Comparing against today's At (instead of "24h since the last run") keeps the
// run on its wall-clock slot even after the process was down for a while.
func dailyDue(now time.Time, rule storage.KeepaliveRule, st storage.KeepaliveRuleState) bool {
	hour, minute := parseAt(rule.At)
	target := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, now.Location())
	if now.Before(target) {
		return false
	}
	if st.LastRunTS <= 0 {
		return true
	}
	last := time.UnixMilli(st.LastRunTS)
	if last.After(now) {
		return false
	}
	// Retry a broken run quickly instead of waiting for tomorrow's slot.
	switch st.LastStatus {
	case StatusFailed:
		return now.Sub(last) >= failureRetryInterval
	case StatusSkipped:
		return now.Sub(last) >= skipRetryInterval
	}
	return last.Before(target)
}

// inWindow reports whether now sits inside the daily execution window.
func inWindow(now time.Time, at, until string) bool {
	startHour, startMinute := parseAt(at)
	start := time.Date(now.Year(), now.Month(), now.Day(), startHour, startMinute, 0, 0, now.Location())
	if strings.TrimSpace(until) == "" {
		return !now.Before(start)
	}
	endHour, endMinute := parseAt(until)
	end := time.Date(now.Year(), now.Month(), now.Day(), endHour, endMinute, 0, 0, now.Location())
	if !end.After(start) {
		// Cross-midnight: everything up to Until belongs to the window that began
		// yesterday, everything from At onward to the one beginning today.
		if !now.After(end) {
			return true
		}
		return !now.Before(start)
	}
	return !now.Before(start) && !now.After(end)
}

// parseAt accepts "HH:MM"; anything unparsable (including "") means 00:00.
func parseAt(at string) (int, int) {
	parts := strings.SplitN(strings.TrimSpace(at), ":", 2)
	if len(parts) != 2 {
		return 0, 0
	}
	hour, errHour := strconv.Atoi(strings.TrimSpace(parts[0]))
	minute, errMinute := strconv.Atoi(strings.TrimSpace(parts[1]))
	if errHour != nil || errMinute != nil {
		return 0, 0
	}
	if hour < 0 || hour > 23 {
		hour = 0
	}
	if minute < 0 || minute > 59 {
		minute = 0
	}
	return hour, minute
}

// playSeconds clamps the configured playback length.
func playSeconds(rule storage.KeepaliveRule) int {
	n := rule.PlaySeconds
	if n <= 0 {
		return defaultPlaySeconds
	}
	if n < minPlaySeconds {
		return minPlaySeconds
	}
	if n > maxPlaySeconds {
		return maxPlaySeconds
	}
	return n
}

// runOnce takes the per node+rule lock, executes, and persists the state.
func (r *Runner) runOnce(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (res RuleResult) {
	key := StateKey(node.Name, rule.ID)
	if !r.tryLock(key) {
		return RuleResult{
			Node: node.Name, RuleID: rule.ID, Status: StatusRunning,
			Detail: "上一次执行尚未结束", LastRunTS: r.now().UnixMilli(),
		}
	}
	defer r.unlock(key)
	return r.runLocked(ctx, node, rule)
}

// runIfDue is the scheduler path: after taking the per-rule lock it re-reads
// the persisted state and only executes when the rule is still due.
func (r *Runner) runIfDue(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (RuleResult, bool) {
	key := StateKey(node.Name, rule.ID)
	if !r.tryLock(key) {
		return RuleResult{}, false
	}
	defer r.unlock(key)
	if r.store != nil {
		st, ok, err := r.store.GetKeepaliveRuleState(ctx, node.Name, rule.ID)
		if err != nil {
			r.logf("warn", "读取保号规则状态失败", map[string]any{"event": "keepaliveGetStateFailed", "node": node.Name, "ruleId": rule.ID, "error": err.Error()})
			return RuleResult{}, false
		}
		if !ok {
			st = storage.KeepaliveRuleState{}
		}
		if !ShouldRun(r.now(), rule, st) {
			return RuleResult{}, false
		}
	}
	return r.runLocked(ctx, node, rule), true
}

// runLocked executes a rule whose per-rule lock is already held.
func (r *Runner) runLocked(ctx context.Context, node storage.Node, rule storage.KeepaliveRule) (res RuleResult) {

	defer func() {
		// A single malformed rule must never take down the tick loop.
		if p := recover(); p != nil {
			res = RuleResult{
				Node: node.Name, RuleID: rule.ID, Status: StatusFailed,
				Error: fmt.Sprintf("规则执行异常: %v", p), LastRunTS: r.now().UnixMilli(),
			}
			r.persist(res)
			r.logResult(res)
		}
	}()

	started := r.now().UnixMilli()
	if r.store != nil {
		runningCtx := context.WithoutCancel(context.Background())
		if err := r.store.SetKeepaliveRuleState(runningCtx, storage.KeepaliveRuleState{
			Node: node.Name, RuleID: rule.ID, LastRunTS: started,
			LastStatus: StatusRunning, LastDetail: "执行中",
		}); err != nil {
			r.logf("warn", "写入执行中状态失败", map[string]any{"event": "keepaliveStateWriteFailed", "node": node.Name, "ruleId": rule.ID, "error": err.Error()})
		}
	}
	status, detail, errText := r.execute(ctx, node, rule)
	res = RuleResult{Node: node.Name, RuleID: rule.ID, Status: status, Detail: detail, Error: errText, LastRunTS: started}
	r.persist(res)
	return res
}

func (r *Runner) persist(res RuleResult) {
	if r.store == nil {
		return
	}
	// The write must survive a cancelled request context: an aborted play still
	// has to record its failure.
	ctx := context.WithoutCancel(context.Background())
	if err := r.store.SetKeepaliveRuleState(ctx, storage.KeepaliveRuleState{
		Node:       res.Node,
		RuleID:     res.RuleID,
		LastRunTS:  res.LastRunTS,
		LastStatus: res.Status,
		LastError:  res.Error,
		LastDetail: res.Detail,
	}); err != nil {
		r.logf("warn", "写入保号状态失败", map[string]any{"event": "keepaliveStateWriteFailed", "node": res.Node, "ruleId": res.RuleID, "error": err.Error()})
	}
}

func (r *Runner) logResult(res RuleResult) {
	switch res.Status {
	case StatusFailed:
		r.logf("warn", "保号规则失败", map[string]any{
			"event": "keepaliveRuleFailed", "node": res.Node, "ruleId": res.RuleID,
			"detail": res.Detail, "error": res.Error,
		})
	case StatusSkipped:
		r.logf("warn", "保号规则已跳过", map[string]any{
			"event": "keepaliveRuleSkipped", "node": res.Node, "ruleId": res.RuleID,
			"detail": res.Detail,
		})
	case StatusRunning:
		r.logf("info", "保号规则已在执行", map[string]any{
			"event": "keepaliveRuleRunning", "node": res.Node, "ruleId": res.RuleID,
		})
	default:
		r.logf("info", "保号规则执行完成", map[string]any{
			"event": "keepaliveRuleOK", "node": res.Node, "ruleId": res.RuleID, "detail": res.Detail,
		})
	}
}

func (r *Runner) logf(level, msg string, meta map[string]any) {
	if r.log == nil {
		return
	}
	switch level {
	case "error":
		r.log.Error("keepalive", msg, meta)
	case "warn":
		r.log.Warn("keepalive", msg, meta)
	case "debug":
		r.log.Debug("keepalive", msg, meta)
	default:
		r.log.Info("keepalive", msg, meta)
	}
}

func (r *Runner) tryLock(key string) bool {
	r.mu.Lock()
	lock, ok := r.locks[key]
	if !ok {
		lock = &sync.Mutex{}
		r.locks[key] = lock
	}
	r.mu.Unlock()
	return lock.TryLock()
}

func (r *Runner) unlock(key string) {
	r.mu.Lock()
	lock := r.locks[key]
	r.mu.Unlock()
	if lock != nil {
		lock.Unlock()
	}
}

// SortedResults orders results for stable API output.
func SortedResults(in []RuleResult) []RuleResult {
	out := append([]RuleResult(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].RuleID < out[j].RuleID
	})
	return out
}
