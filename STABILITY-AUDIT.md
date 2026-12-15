# EmbyProxy 反代：稳定性与速度核查报告

核查日期：2026-12-13 · 环境：Windows 宿主机 + WSL2 Ubuntu 24.04（16 核 / 15 GB）、Go 交叉编译 CGO 关闭
范围：`internal/proxy` 全部请求路径（媒体流、图片、Range、WebSocket、图片缓存、故障转移、连接池）

---

## 一、结论

| 项 | 判定 | 依据 |
| --- | --- | --- |
| **是否稳定** | **现在稳定；核查前存在一个会静默损坏视频字节的隐患，已修复** | 15 项压力/故障注入测试在 Linux 与 Windows 全绿；修复前后字节级比对结果不同（详见 §2） |
| **是否快** | **快：经反代 == 直连源站的 98%~100%** | Linux 单流 837 MiB/s（直连 860）、8 并发 3371 MiB/s、保留率 100% |
| **是否有回归护栏** | 原先**没有**：CI 只 build 不 test | 已补 `.github/workflows/ci.yml`（双平台 test + Linux 专项开 splice 跑） |

一句话：**默认路径（用户态流水线拷贝）本来就是对的，慢不了也坏不了；真正的问题在可选的内核零拷贝路径上——它会把流拼歪，现在已修好并由测试盯住。**

---

## 二、核心发现：`PROXY_SPLICE=on` 会静默丢字节（已修复）

### 症状
开启零拷贝后，客户端收到的字节与源站 payload 不一致，但 **Content-Length 完全正确**——播放器表现为花屏/卡一下继续，不看字节根本发现不了。

```
TestSpliceStreamDeliversExactBytes:
  body bytes differ from upstream payload: len=5242880 diffAt=65536 shift=3961
TestSpliceResumesAfterUpstreamDrop:
  body = 8388608 bytes, firstDiff=65536 shift=3998
```

### 根因（实测定位，不是推测）
`splice.go` 的交接逻辑是「先从 `res.Body` 读掉一段前缀（`drainPrefix`）→ 再 hijack 客户端连接 → 对**源站 socket** 做 `splice`」。这里有个隐含前提：**从 `res.Body` 读掉的字节数 == socket 已被消费的字节数**。

这个前提不成立。net/http 给每条上游连接配的是 `bufio.Reader`，其大小由 `Transport.ReadBufferSize` 决定——本项目设成了 **64 KiB**（`handler.go`）。`bufio.Reader.Read` 的规则是：

- 请求长度 **≥** 缓冲区大小 → 直接 read(2) 到 p，**不预取**；
- 请求长度 **<** 缓冲区大小 → 先把缓冲区填满，只返回你要的那部分，**剩下的留在缓冲区里**。

而 `drainPrefix` 的最后一次读，拿到的切片常常小于 64 KiB（读到目标长度就停了）。于是：

1. 最后那次读把 64 KiB 塞进缓冲区，只返回了 3961 字节；
2. 剩余 65401 字节卡在 transport 缓冲区，**socket 却已经前进了 65536**；
3. 内核泵从「前进了的 socket」开始搬 → 客户端流在这里出现 65401 字节的空洞；
4. 空洞之后由尾部补读/`spliceResumeTail` 续传，总长度恰好凑齐 → **长度校验永远发现不了**。

实测把两个量对上：`shift=3961`、`splice read idle` 时缺的 `65401 = 65536 − 135`，全部是「缓冲区残留」的整数倍特征。

> 顺带排除了另一条流传很广的说法：`SPLICE_F_MOVE` 会在 WSL 上丢 ~61 KiB。独立探针（socket→pipe→userspace，前缀 0/4096/64K/128K × 有无读超时）全部字节精确；`spliceFlags = 0` 已经规避该问题，**不是它**。

### 修复
1. **每次读都请求一个完整传输缓冲区**（`transportReadBuffer = upstreamReadBufferSize`），使 bufio 永远走直读分支，交接点必然对齐；超读出来的字节当作前缀一起写给客户端，因此 `prefix` 长度不再固定，Content-Length 按 `len(prefix)` 结算。
2. **删掉「尾部还给 net/http」的设计**（原 `spliceTailGuard`）。泵一旦搬过 socket，`res.Body` 的偏移就不再描述该 socket，尾部再从 `res.Body` 读会**重复**一段已发出的字节。现在剩余字节全部由泵搬，泵失败则走 `spliceResumeTail` 的 Range 续传（路径本来就正确）。
3. **缓冲大小单一来源**：`handler.go` 新增 `upstreamReadBufferSize` / `upstreamWriteBufferSize`，`splice.go` 直接引用，避免两处常量各自漂移——这正是本次 bug 的温床。

修复后：

```
TestSpliceStreamDeliversExactBytes  PASS
TestSpliceResumesAfterUpstreamDrop  PASS
TestSpliceFallsBackWhenClientRequestsRange PASS
TestSpliceFallsBackWhenUpstreamIsChunked   PASS
TestSplicePumpMovesBytes / ReportsReadIdle PASS
```

---

## 三、速度实测

### Linux（WSL2，回环，128 MiB 单流 / 8×32 MiB 并发）

| 指标 | 直连源站 | 经反代（默认用户态） | 经反代（splice on） |
| --- | --- | --- | --- |
| 单流 | 860 MiB/s | **837 MiB/s（97%）** | 822 MiB/s（96%） |
| 8 并发聚合 | — | **3371 MiB/s** | 3428 MiB/s |
| 保留率（vs 直连） | 100% | **100%** | 98% |
| 流中断后预留缓冲 | — | ≈0（复用池归还） | **0**（零拷贝不占用户态缓冲） |

结论：**内核零拷贝在本机不带来可测吞吐收益**（回环上 syscall 本就不是瓶颈），它的价值在于**不占那 192 MiB 的用户态缓冲预算**；修复后可以放心开启，但默认关闭仍是合理决策。

### Windows（宿主）

单流 564 MiB/s、8 并发 2548~2618 MiB/s、保留率 58%~81%。吞吐与 Linux 同级，但**保留率明显低**，是 Windows 上唯一值得继续调的点（`SO_SNDBUF`/池化缓冲与 GC 抖动），不影响正确性。

---

## 四、稳定性其它核查点（结论：无隐患）

| 关注点 | 结论 |
| --- | --- |
| 上游连接复用 | 按用途复用 transport：普通 API / 跟随重定向 / 图片三类客户端共享一套标准 transport，播放动作、原始直连各自独立；播放流与 probe 共享一套播放流 transport，智能网盘直链的探测/回退复用播放流 transport（只改重定向策略，不新建 transport）；空闲上限按内存预算（低内存档 PerHost 8、常规档 PerHost 64）/ `IdleConnTimeout 90s`，请求期不新建 transport，所有上游 transport 启用 TLS session cache（LRU 64） |
| 内存是否泄漏 | `ttlMap` 有硬上限 `maxTTLMapSize = 100_000` + 每 60s 清理（`internal/scheduler`），压测后 `HeapAlloc` 回落到 85 MiB 量级 |
| 配置读放大 | `store.GetSystemConfig` 有 TTL 缓存，不在每请求打 DB |
| 客户端中断 | 240 次 abort 后 goroutine 从 7 收敛，`reserved=0/201326592`（缓冲全部归还） |
| 上游断流 | `spliceResumeTail` / `resume.go` 按 Range 精确续传，`TestStressUpstreamCutResume` 字节级通过 |
| 故障转移 | 头部超时切换备用上游通过（`TestStressFailoverOnHeaderTimeout`） |
| 图片缓存 | 并发同 key 只回源一次（`TestStressImageCacheStampede`） |

---

## 五、本次改动清单

| 文件 | 改动 |
| --- | --- |
| `internal/proxy/splice.go` | `drainPrefix` 改为「每次请求一个完整传输缓冲区」；删除固定前缀边界假设与 `spliceTailGuard` 尾部回读；`bulk` 直接取剩余全长；注释重写为实测结论 |
| `internal/proxy/handler.go` | 新增 `upstreamReadBufferSize` = `64 << 10`（与 `spliceDrainSize` 单一来源），transport 引用该常量 |
| `.github/workflows/ci.yml` | 新增：ubuntu + windows 双平台 `vet` / `build` / `test`，Linux 额外用 `PROXY_SPLICE=on` 跑 `Splice\|Stress` |
| `internal/proxy/stability_stress_test.go` | 既有 15 项压测/故障注入（本次核查的手段，未改语义） |

验证命令：

```bash
go vet ./... && go build ./cmd/embyproxy
go test ./... -count=1                                    # Windows：全绿，exit 0
PROXY_SPLICE=on go test ./internal/proxy -run 'Splice|Stress' -v   # Linux：全绿
```

---

## 六、建议的下一步（可选）

1. **Windows 保留率**：把 58%~81% 拉到 95%+ 是当前唯一的性能增量空间，先量 `SO_SNDBUF` 与池化缓冲尺寸的匹配度。
2. **splice 默认值**：可以保持关闭（省心），也可以在 `PROXY_SPLICE=on` 部署前跑一次 `TestSpliceStreamDeliversExactBytes` 做本地内核验收——这比相信注释可靠。
3. **竞态检测**：`CGO_ENABLED=0` 下 `-race` 不可用；若要长期护栏，CI 加一个 `CGO_ENABLED=1` 的 `-race` job（ubuntu runner 自带 gcc）。

---

## 七、容器内复核（2026-12-13，Docker 29.6 / kernel 6.6.87.2-microsoft-standard-WSL2）

上面一~六都是在 Windows 宿主 + WSL2 原生二进制上做的，容器里另有三处此前没被覆盖的问题。
本轮把镜像真跑起来重测，结论如下。

### 7.1 发现（按严重度）

| # | 问题 | 证据 |
| --- | --- | --- |
| 1 | `compose.yml` 在 Docker Desktop 上**起不来容器** | `open sysctl net.core.rmem_max file: unsafe procfs detected: ... no such file or directory`；`rmem_max`/`wmem_max`/`rmem_default`/`wmem_default` 四条全失败，`somaxconn` 与 4 条 `net.ipv4.*` 正常 |
| 2 | 容器 netns 根本不暴露 `net.core.*` | 容器内 `/proc/sys/net/core` 只有 `rps_default_mask somaxconn txrehash xfrm_*`；`--privileged --net=host` 另挂 procfs 也一样。VM 内 `rmem_max=212992`，抬到 67108864 后同一条 socket 的 `getsockopt` 从 425984 变 67108864 |
| 3 | 512 MiB 内存上限会被 OOMKilled | `c=16 × 256MiB` → exit 137；内核日志 `anon-rss:19584kB` + `memcg slab_unreclaimable: 943600kB` —— 吃的是 socket/skb 记账，不是 Go 堆 |
| 4 | 面板会把"请求值"当成"实际值"报出来 | `/proc` 读不到时 `clampToKernel` 得 0，`socketBufferEffectiveKB` 仍显示 32 MiB，而真实上限只有 208 KiB |

### 7.2 修完之后的行为（容器内实测，同一台机器）

| 项目 | 结果 |
| --- | --- |
| 吞吐（256 MiB/次） | 直连 `c=1` 6686 MiB/s；经反代 `c=1` 4935、`c=8` 5021、`c=16` 5814、`c=64` 5400 MiB/s |
| `PROXY_SPLICE=on` | `c=1` 5960 MiB/s；字节级一致 `len=268435456 sha256=7cc0c6a9…`（直连/默认/splice 三路径相同） |
| soak | 100 × 256 MiB × `c=4` = 25 GB，中位 6689 MiB/s；结束 VmRSS 88.9 MB / VmHWM 200.6 MB / 63 线程，无重启 |
| `--cpus=1` | 8 并发 1069 MiB/s（`cpu.max=100000 100000`），无错误 |
| 内存 | 512 MiB + 8 并发 OK；512 MiB + 16 并发 OOM；512 MiB + `PROXY_SOCKET_BUFFER_KB=4096` + 16 并发 OK，峰值 333 MB；1 GiB + 32 并发峰值 985 MB；1 GiB + 64 并发峰值 1015 MB |
| 探测修正（新代码） | 三种 VM 上限下启动日志：`33554432` → `clamped=false effective=33554432`；`67108864` → `clamped=false effective=33554432`；`212992` → `clamped=true effective=212992`。**上限 ≥ 32 MiB 就够**，此前"必须 ≥ 64 MiB（2×）"是误判：内核先按 `min(请求值, rmem_max)` 夹、再翻倍记账，`getsockopt` 回读的就是夹完的值 |
| 面板上报 | `socketBufferEffectiveKB=32768 / effectiveKnown=true / kernelLimitsVisible=false / clamped=false`，附 `limitsNote`；上限回落 212992 时变成 `208 / clamped=true` + 3 条 advice + `adviceHint`（会指明要在 VM 里改） |
| 字节一致性（新镜像） | 用户态路径 3 次 `len=268435456 sha256=7cc0c6a9b51ada24d3f02022f66593e535c78c43436bacdd983a832b0af54fac`；`PROXY_SPLICE=on` 2 次同值，`streamCopyMode=splice` 已确认 |
| `deploy/docker-desktop-sysctl.ps1` | 从 212992 起实跑：`mode: rmem=procfs wmem=procfs`（该发行版没有 `sysctl` 二进制，直接写 procfs 生效），`after: rmem_max=33554432 wmem_max=33554432` |
| SQLite（Windows bind mount） | 200 + 600 个并发 admin 写全 200，无 busy/locked；WAL 稳定 4.12 MB（auto-checkpoint）；`integrity_check=ok` |
| 生命周期 | `docker stop` 0.59 s、exit 0；`docker start` 后 8 s 内 healthy；`--read-only` + tmpfs 正常 |

### 7.3 本轮容器侧改动

| 文件 | 改动 |
| --- | --- |
| `internal/nettune/platform_linux.go` | 新增 `probeSocketBuffer`（临时 socket `setsockopt`+`getsockopt` 实测接受值，不依赖 `/proc`）、`probeEffective`、`KernelLimitsVisible` |
| `internal/nettune/nettune.go` | 新增 `EffectiveKnown()`；`init`/`SetBufferKB` 改走探测，同时记录 `requested` |
| `internal/nettune/platform_other.go` | 非 Linux 的 `probeEffective`（直通）/`KernelLimitsVisible`（false） |
| `cmd/embyproxy/main.go` | 启动日志加 `effectiveKnown` / `kernelLimitsRead`，新增 `event=socketBufferUnverified`；容器内被夹时附 `adviceHint`（去 VM 里改） |
| `internal/admin/admin.go` | 运行时上报 `socketBufferEffectiveKnown` / `kernelLimitsVisible` / `adviceHint` |
| `internal/admin/static/index.html` | 探测失败显示「未知（探测失败）」；`net.core.*` 不可见显示「容器内不可见」而不是「未限制」；建议区带 VM 提示 |
| `compose.yml` | 删掉 4 条不可移植的 `net.core.*`；头注释改为"必须在宿主/VM 上配"；补内存说明与注释掉的 `mem_limit` |
| `deploy/docker-desktop-sysctl.ps1` | 新增：在 `docker-desktop` VM 里抬 `rmem_max`/`wmem_max` 并回读校验 |
| `deploy/README.md`、`deploy/sysctl-embyproxy.conf`、`README.md` | 按实测纠正：`net.core.*` 不可写进容器、512 MiB 说法作废、补 Docker Desktop 流程与内存表 |


---

## 八、低配机器专项：1.5C / 1G 下的内存预算与跳片回收（2026-12-14）

目标：在「1.5 核 + 1 GiB」的个人反代机器上不 OOM、不漏内存，同时把带宽跑满。

### 8.1 发现（按严重度）

| # | 问题 | 后果 |
| --- | --- | --- |
| 1 | socket 缓冲固定请求 32 MiB，与机器内存无关（`nettune.DefaultBufferSize`） | 内核按两倍记账，16 条流就把 512 MiB 的 cgroup 打爆；1 GiB 机器上并发一上来同样危险 |
| 2 | 运行期没有任何 Go 堆上限，GC 只有 GOGC=100 默认值 | 内存紧张时 GC 滞后，RSS 冲高后才回收；容器里表现为随机 OOMKilled |
| 3 | 玩家跳片时读协程卡在上游 `Read()`，要等 2 分钟读超时才放手 | 每条被放弃的流钉住 1 goroutine + 2–3 MiB 流水线缓冲，连跳几次就能顶到 OOM |
| 4 | TTL 缓存上限、日志环、日志历史、每主机空闲连接数全是写死的大机器值（10 万条 / 2000 条 / 20 个文件 / 64 条） | 常驻内存与 1 GiB 的预算不相称 |
| 5 | 系统配置里 `SocketBufferKB` 默认 32768 并随配置持久化 | 即使代码改了默认值，老配置仍会把 32 MiB 复活 |

### 8.2 修复

- 新增 `internal/memlimit`：启动时按 cgroup v2 `memory.max` → cgroup v1 → `/proc/meminfo` → 环境变量 的顺序定预算，然后 `debug.SetMemoryLimit` + `debug.SetGCPercent`。≤1.5 GiB 判为低内存档。
- 低内存档取值：堆上限 65%、GOGC 50、socket 缓冲 4 MiB、流式 copy 预算 170 MB、TTL 缓存 2 万条、日志环 500 条、每主机空闲连接 8、日志保留 5 个文件。
- `nettune` 的默认值改为跟着预算走，且 `SetBufferKB` 增加安全夹取：低内存档下即使配置里存着 32768 也只会按 4 MiB 请求。
- `copy.go` / `handler.go` / `resume.go`：写侧失败时 `abortRead()` 取消上游；读侧用 `context.AfterFunc(r.Context(), abort)` 跟客户端连接联动（不新增 goroutine）；上游空闲读超时从 120 s 降到 30 s（`PROXY_UPSTREAM_IDLE_SEC`）。
- `storage.DefaultSystemConfig()` 与 `cmd/embyproxy` 启动日志串起整条链路，被夹时打 `event=socketBufferBudgetClamped` 警告。

### 8.3 实测（WSL2，`taskset -c 0`，`PROXY_MEMORY_LIMIT_MB=1024 GOMEMLIMIT=640MiB GOGC=50`）

| 场景 | 结果 | 峰值 RSS |
| --- | --- | --- |
| 单流 128 MiB | 372–599 MiB/s（两次运行） | 17 MB |
| 直连 / 经代理 | 493 / 554 MiB/s（保留率 112%） | — |
| 8 并发 × 32 MiB | 472–544 MiB/s 聚合 | 108–113 MB |
| 混合流量浸泡 + 断连风暴 + 预算收缩 | 全绿 | 100–113 MB |

启动日志（1 GiB 档，Linux 实跑）：

```text
event=memoryBudgetResolved goHeapMB=665 gogc=50 idlePerHost=8 logRing=500 lowProfile=true socketKB=4096 source=env streamMB=170 totalMB=1024 ttlMapCap=20000
event=socketBufferTuned requested=4194304 clamped=true effective=212992
```

对比改动前的 `requested=33554432`：内核侧每条连接的 slab 记账从 64 MiB 降到 8 MiB，正是 §7 里 512 MiB 容器 OOM 的根因。

### 8.4 回归护栏

| 测试 | 盯的是什么 |
| --- | --- |
| `internal/memlimit/memlimit_test.go` | 各档位取值（1 GiB / 512 MiB / 2 GiB / 8 GiB / 未知）；1 GiB 档不允许拿到 32 MiB 缓冲 |
| `internal/proxy/lowmem_test.go` | 客户端 RST 之后上游必须被撤掉、流式预算必须归零；跳片路径不再挂 2 分钟 |



## 九、持久化边界：哪些状态该落盘，哪些只配当缓存

### 9.1 发现

1. **历史日志重启即失**：`newLogHistory()` 在构造时调用 `reset()`，而 `reset()` 删除所有
   轮转文件并清空索引 —— 也就是说 `data/console-logs.jsonl*` 只在本次进程生命周期内
   有意义。日志本来是最该持久化的东西，结果它是全项目唯一"启动即自毁"的数据。
2. **管理员会话只在内存**：`Checker.sessions` 是 `map[string]sessionRecord`，登录态活不
   过任何一次重启；`store` 明明已经挂在 `Checker` 上，只是一直没用它。
3. 其余状态都有界且可重建：图片缓存索引（扫 `.body` 重建）、TTL 三张表（纯缓存）、
   置空连接（`MaxIdleConnsPerHost` 帽住）、流式缓冲（`sync.Pool`，GC 回收）。
   `rg '^\s*var .*(map\[|\[\])'` 过一遍确认没有包级可变集合，也就是没有会随请求数
   增长的全局 map。

### 9.2 修复

- `internal/logging/logger.go`：新增 `open()` / `pruneStaleRotatedLocked()` /
  `loadIndexLocked()` / `readHistoryFile()` / `NewestID()`，`newLogHistory()` 改调
  `open()`（`reset()` 只留给"清空日志"按钮）。恢复只取磁盘尾部、上限就是索引容量
  （`entriesPerFile*maxFiles`），所以内存与运行时长无关；读盘期间临时占用被压到 2 倍
  容量；坏行（硬杀留下的半行）跳过而不中断恢复；`maxFiles` 变小后够不到的旧轮转文件
  会在这时删掉。
- `internal/logging/logger.go`：`logBuffer.seedNext()` + `EnableHistory()` 把控制台
  计数抬到磁盘上最新的 ID，否则新进程从 1 开始编号，恢复出来的历史会全部"比新日志新"。
- `internal/auth/session_store.go`（新）+ `session.go` / `auth.go`：会话表存进
  `proxy_kv` 的 `auth:sessions` 一行 JSON（只存 token 的 SHA-256，不存 token 本身）。
  写入点只有登录 / 登出 / 2FA 轮换三条冷路径，请求路径上零写库；快照在锁内取、
  写库在锁外做，慢盘不会卡住鉴权。恢复走 `sync.Once` 懒加载，构造器不做 I/O。

### 9.3 回归

- `TestLoggerHistorySurvivesRestart`：重启后 8 条全在、顺序对、ID 继续递增。
- `TestLoggerHistoryRestoreHonorsCapacityAndPrunesRotated`：用更小的配置重开，只恢复
  容量那么多条，且 `maxFiles` 变小后够不到的 `.2` 被删除。
- `TestLoggerHistoryRestoreSkipsCorruptTail`：尾部半行被跳过，前 3 条照常恢复。
- `TestSessionSurvivesRestart`：同一库上新建 Checker 等价于重启，会话仍有效；登出后
  再"重启"不会复活。
- `TestExpiredSessionIsNotRestored`、`TestSessionPersistSkipsNilStore`：过期的不恢复；
  无 store 时持久化是 no-op（测试/嵌入场景不受影响）。

### 9.4 代价

- 启动多一次目录扫描 + 尾部 JSONL 解析：常规档最多 40000 条、约 8 MB 文本，几十毫秒级。
- 登录/登出各多一次 SQLite 写（单连接、单行 upsert），毫秒级，不在请求热路径。
- 常驻内存不变或更省：历史索引本来就是常驻的，现在只是内容也进了磁盘；预分配数组
  仍是 104 B/条（低内存档 2500 条 ≈ 260 KB，常规档 40000 条 ≈ 4.2 MB）。

---

## 十、代理性能优化（2026-12-15）：小响应缓冲自适应、连接池共享、TLS 会话恢复

### 10.1 改动

| 文件 | 改动 | 目的 |
| --- | --- | --- |
| `internal/proxy/copy.go` | 新增 `capGeometryToHint` / `acquireStreamGeometryFor` / `copyStreamPipelinedHint`；已知响应长度时把 1 MiB × 3 流水线按长度收缩，最小 64 KiB × 1；≤64 KiB 走 `copyStreamDirect` | 小 Range、图片、JSON API 不再按 3 MiB 计费，低配机多并发时省内存且减少 goroutine |
| `internal/proxy/handler.go` | `copyResponseBody` 把 `res.ContentLength` 作为 hint 传入；删除不再使用的 `bodyCopyBufferPool`；`bodyCopyWriter.Write` 合并 `time.Now()`；标准请求（noRedirect / defaultFollow / imageFollow）共享一套 `standardTransport`；`newProxyTransport` 配置 `tls.Config{ClientSessionCache: tls.NewLRUClientSessionCache(64)}` | 减少热路径分配与缓冲占用；普通 API 预热连接可被图片等复用（3 个空闲池变 1 个）；跨洋断连重连免完整 TLS 握手；播放池保持独立，不互相挤占 |
| `internal/proxy/resume.go` | 断点续传每段改用 `copyStreamPipelinedHint(..., remaining)`，删除每响应额外的 1 MiB staging buf | 续传小段不再多占 1 MiB |
| `internal/proxy/response_test.go` | 既有缓冲尺寸测试改为直接调用 `copyStreamPipelined`，删除 `copyStreamResumeChunk` 包装 | 保持既有缓冲尺寸测试并少一层无用中转 |
| `internal/proxy/copy_geometry_test.go` | 新增 geometry 收缩与直拷路径测试 | 回归护栏 |
| `internal/proxy/transport_sharing_test.go` | 新标准连接池共享、播放池隔离、TLS session cache 测试 | 回归护栏 |

### 10.2 语义与边界

- hint 仅用于**估算缓冲大小**，不截断响应；即使上游 Content-Length 与实际略有不符，拷贝仍以 EOF 为准。
- `hint <= 0`（chunked / 未知长度）仍走原流水线，取当前内存预算允许的档位（常规/低负载下为 1 MiB × 3），影片大流吞吐路径不变。
- 播放流与 probe 仍共享同一 transport；播放动作、原始直连各自独立（保持流隔离与直链隔离语义）。
- 标准 transport 共享只合并 socket 池，不合并重定向策略：`noRedirect` 不跟随、`defaultFollow`/`imageFollow` 跟随，`CheckRedirect` 仍按客户端各自生效。

### 10.3 验证

```bash
go vet ./...
go build ./...
go test ./...                      # 全部包通过
go test ./internal/proxy -run 'Geometry|BodyCopy|Transport|TLS' -count=1 -v
```

### 10.4 未改动

- 线上服务器、宿主机内核参数、容器配置与运行中的镜像均未改；本次只是本地代码与文档改动，发布/部署需另行走 release 流程。
- 未改动路由、配置项、数据库结构与客户端协议。

---

## 附注（2026-12-15）：本报告之后的增量改动

本报告核查范围截至 2026-12-13；此后同一批次还合入了以下改动，操作与验证命令以 README 为准：

- 播放热点缓存（`internal/proxy/hot_cache.go` / `hot_stream.go`，`PROXY_HOT_CACHE_MB`，默认按内存预算自动开启，重启清空，不迁移数据库）与续播/拖动保留原始 `Range`（访问日志 `hotCache=seek-pass`）。
- 起播与拖动优化：首包立即刷新、≤4 KiB 小包 20 ms 合并刷新、断流续传（`PROXY_RESUME_IDLE_MS`，默认 5 秒、最多 2 次）、访问日志增加 `startupReadWaitMs` / `startupReadAfterBytes` / `startupWriteWaitMs`。
- HLS 音轨路径与重定向基准修复：代理内部跟随同主机同端口重定向后按最终清单地址解析相对引用（`internal/proxy/manifest.go` 的 `rewriteHLS`）。
- 智能网盘直链（`directPlay: "smart"`，`internal/proxy/smart_play.go`）、最近播放线路（`play_stats` 的 `route` / `route_ts`，启动自动迁移）与上游超限提示识别（`/_gl_notice/over_limit.mp4`）。
