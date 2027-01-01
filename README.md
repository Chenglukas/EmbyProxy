# EmbyProxy · AI 二创版

[![CI](https://github.com/Chenglukas/EmbyProxy/actions/workflows/ci.yml/badge.svg)](https://github.com/Chenglukas/EmbyProxy/actions/workflows/ci.yml)
[![Release](https://github.com/Chenglukas/EmbyProxy/actions/workflows/release.yml/badge.svg)](https://github.com/Chenglukas/EmbyProxy/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Emby 反向代理：一个二进制把多个 Emby 节点藏到随机路径后面，带故障转移、302 跟随、
断点续传、播放统计、上游保号和管理面板。

---

## 关于这个仓库（请先读）

| | |
| --- | --- |
| 本仓库 | **AI 二创分支** — 由 AI 在原项目代码基础上二次开发，`Chenglukas/EmbyProxy` |
| 上游项目 | [hkfires/EmbyProxy](https://github.com/hkfires/EmbyProxy) —— 上游 README 自称 MIT |
| 更上游 | [chenhr454/emby---worker](https://github.com/chenhr454/emby---worker) —— 上游是在它基础上重写的 |

**和上游一致的部分**：HTTP 路由、节点路径格式、已有配置项名称与默认值、管理面板的接口协议。
数据库沿用原有表结构，本分支新增的字段在启动时自动增量迁移（见[与上游的差异](#与上游的差异)结尾）。
所以上游的节点配置、`data/` 目录、Emby 客户端填法都可以直接沿用，本分支不需要额外迁移步骤。

**本分支改了什么**：在传输正确性、低内存稳定性、代理性能、持久化边界和容器部署之外，
还增加了智能网盘直链、播放线路统计、上游超限提示识别，以及续播/拖动与播放热点缓存优化。
全部有测试或实测支撑，逐条见 [与上游的差异](#与上游的差异)，完整证据在
[STABILITY-AUDIT.md](STABILITY-AUDIT.md)。

> 本工具只做 HTTP 中转，不含任何破解或解密逻辑；请在你自有或获授权的 Emby 服务上使用。

## 目录

- [功能](#功能)
- [与上游的差异](#与上游的差异)
- [智能网盘直链](#智能网盘直链)
- [快速开始](#快速开始)
- [部署方式一：Docker Compose（推荐）](#部署方式一docker-compose推荐)
- [部署方式二：纯 Docker](#部署方式二纯-docker)
- [部署方式三：直接跑二进制](#部署方式三直接跑二进制)
- [从源码构建](#从源码构建)
- [配置项](#配置项)
- [数据、备份与迁移](#数据备份与迁移)
- [播放热点缓存部署与验证](#播放热点缓存部署与验证)
- [起播或拖动后等待](#起播或拖动后等待)
- [声音先走，首帧停留一段时间才动](#声音先走首帧停留一段时间才动)
- [起播有画面但没有声音](#起播有画面但没有声音)
- [内核参数（带宽上不去的头号原因）](#内核参数带宽上不去的头号原因)
- [内存预算与低配机器](#内存预算与低配机器)
- [吞吐实测](#吞吐实测)
- [排障](#排障)
- [开发与测试](#开发与测试)
- [致谢与许可](#致谢与许可)

## 功能

- **节点化反代**：每个 Emby 节点一条随机路径 `/{节点名}/{密钥?}/...`，路径段不符合
  `^[a-z0-9_-]{1,32}$` 或密钥不对时一律 404，扫不到特征。
- **故障转移与重定向跟随**：节点组内按优先级切换；可选由本机中转、直连源站或[智能网盘直链](#智能网盘直链)。
- **断点续传**：透传 `Range` / `If-Range` / `Content-Range`，配合跳片后的缓冲回收，
  拖动进度条不会把上游连接和内存一起拖死。
- **播放热点缓存**：在内存中保留近期读取的文件头尾和拖动位置，复用前向上游核对权限和文件版本。[部署与验证](#播放热点缓存部署与验证)
- **上游保号**：登录 / 播放 / 签到三类规则，三种执行方式任选——「按间隔」每 N 天 M 小时跑一次、「每天定时」固定在某个时刻跑、「间隔 + 时段」间隔到了还要落在时段内才跑，防止 Emby 因长期不活跃被回收。
  每条规则可单独启用、留空结束时间表示从开始时间起一直有效、结束早于开始按跨夜处理；
  「立即执行」忽略间隔与时段只跑这一条；「测试账号连通」会分步报告上游连通 / 账号登录 / 媒体库，
  失败时直接给出是哪一步挂了。
- **播放统计与访问日志**：按用户/节点/客户端统计播放次数与流量，并按天记录同一节点、客户端的
  [最近播放线路](#智能网盘直链)；请求日志带 `range`、`contentRange`、状态码与耗时；可导出抓包（JSONL）复现问题。
- **请求头伪装与访问控制**：全局请求头覆盖、UA/客户端白名单、按节点限速、
  连续失败自动封禁。
- **Telegram 通知**：节点上下线、保号结果、异常告警、可选每日日报。面板里可直接「验证 Token」
  （调 getMe 回显 bot 用户名）和「读取最近会话」（列出最近的 chat ID 一键填），并支持自定义
  **API 域名**（服务器到不了 api.telegram.org 时填自建 Bot API 或中转地址）。
- **图片缓存**：海报/剧照本地缓存 + 可选压缩，减少上游请求。
- **管理面板**：`/admin`，单文件内嵌页面；支持 TOTP 两步验证，会话落库，重启不掉登录。
- **单文件部署**：纯静态 Go 二进制（`CGO_ENABLED=0`），一个文件 + 一个数据目录即可跑；
  也提供 amd64/arm64 多架构镜像。

## 与上游的差异

| 改动 | 为什么 | 怎么验证 |
| --- | --- | --- |
| **Linux `splice` 零拷贝泵修字节丢失** | 上游在"上一个请求只消费了 skb 的一部分"时，下一次 splice 会从错位处继续，流里出现静默空洞（表现为视频花屏/卡在某一帧，日志无异常）。改成每次请求都把缓冲完整传输，并用字节级测试覆盖 | `PROXY_SPLICE=on go test ./internal/proxy -run Splice -v` |
| **低内存自动降档** | 上游按连接写死 32 MiB socket 缓冲，1 GiB 机器上十几条并发就被 OOMKilled（anon-rss 才 19 MB，memcg slab 已 943 MB）。现在按 cgroup 内存上限选档，1.5 GiB 以下自动降到 4 MiB 量级 | 启动日志 `event=memoryBudgetResolved` / `event=socketBufferTuned` |
| **跳片后的三层回收** | 客户端跳片时上游连接还挂着，缓冲不会自己回来。改为：读侧 `abortRead` + 请求结束时 `context.AfterFunc` 拆连接 + 上游 30 秒不吐字节即断开 | 跳片后看 `event=bodyCopyInterrupted`，观察 RSS 回落 |
| **拷贝缓冲按响应长度自适应** | 以前每个响应都按 1 MiB × 3 的最大流水线预留，Range、图片、API 这类小响应也照付；续传路径还额外持有一块用不到的 1 MiB staging buffer。现在已知 `Content-Length` 时按长度收缩缓冲（≤64 KiB 直接拷贝），预算不足仍逐档降级，未知长度/大流保持原流水线 | `go test ./internal/proxy -run 'Geometry\|BodyCopy'` |
| **标准请求共享连接池 + TLS 会话恢复** | 普通 API、跟随重定向、图片三类客户端原本各建一套 transport，空连接池重复占内存；所有上游 transport 也没开 TLS session cache，跨洋断连后每次都要完整握手。现在三者共享一套标准 transport（播放动作/播放流/原始直连仍独立），并为每个上游 transport 配置 LRU 64 的 TLS 会话缓存 | `go test ./internal/proxy -run 'Transport\|TLS'` |
| **持久化边界补齐** | 控制台历史原本只存在内存（重启即空）、管理员会话原本重启即掉。现在历史索引从磁盘恢复，会话表落 `proxy_kv`（只存 token 哈希） | 重启容器后刷新面板：历史还在、不用重新登录 |
| **CI 双平台 + splice 专项** | 上游 CI 只在 ubuntu 跑；splice 是 Linux 专有路径，必须有独立用例 | `.github/workflows/ci.yml` |
| **容器加固** | 非 root（uid 10001）、只读根文件系统、`cap_drop: ALL`、`no-new-privileges`、内置 healthcheck、`stop_grace_period: 25s`、日志滚动上限、amd64+arm64 双架构 | 本 README 的部署章节 |
| **智能网盘直链（115）** | 新增 `directPlay: "smart"` 策略：播放信息里的原片地址与上游跳转先交给代理判断，只有跳到 `115.com` / `anxia.com` / `115cdn.com` 标准端口的媒体地址才 302 给播放器直连；普通外链、HLS/DASH 和上游直接返回的 200/206 仍走代理。该策略会关闭「直连外链」。详见[智能网盘直链](#智能网盘直链) | `go test ./internal/proxy -run SmartPlay -count=1 -v` |
| **最近播放线路与上游超限提示识别** | 按天记录同一节点、客户端的最近一次媒体线路（`115 网盘直链` / `源站直连` / `VPS 代理中转` / `其他外链直连` / `上游播放受限`）；识别到 `/_gl_notice/over_limit.mp4` 时保留原提示并单独标成「上游播放受限」 | 面板「播放统计 → 最近线路」；`go test ./internal/storage -run 'TestMediaRoutesVisibleWithoutPlaybackStart\|TestPlayStatsKeepLatestMediaRouteAcrossReports' -count=1` |
| **续播/拖动保留原始 Range** | 播放器探测后又发 `Range: bytes=N-`（N > 0）时保持原始范围，不再拼接热点缓存前缀，避免短时换签导致整段重下；后续有界请求仍可复用已缓存数据，访问日志标 `hotCache=seek-pass` | `go test ./internal/proxy -run 'Playback\|HotCache' -count=1` |
| **HLS 重定向后的相对地址解析** | 代理内部跟随同主机、同端口的重定向后，按最终清单地址解析子清单、`#EXT-X-MAP` 初始化段和分片的相对引用，避免播放器仍向旧目录请求而 404 | `go test ./internal/proxy -run 'HLS' -count=1` |
| **起播等待诊断字段** | 普通媒体转发把前 4 MiB 内 ≥250 ms 的最长单次读取或写入等待写进访问日志：`startupReadWaitMs`、`startupReadAfterBytes`、`startupWriteWaitMs`；配合已有的 `streamResumeAttempts` 区分「首包快、随后停顿」 | 访问日志，见[起播或拖动后等待](#起播或拖动后等待) |

升级时自动为 `play_stats` 增加 `route` 和 `route_ts` 字段，旧记录显示「未记录」。已有节点的播放策略保持原样。

## 智能网盘直链

在管理面板编辑单个节点，选择 **直链播放 → 智能网盘直链**（`directPlay: "smart"`），保存后重新打开影片。该策略会关闭「直连外链」。系统配置里的默认策略用于新建节点。

- 播放信息或单项详情的 `MediaSources` 中，符合条件的 `DirectStreamUrl` / `StreamUrl` 会替换为本站签名入口。播放器请求该入口时才收到 302。`TranscodingUrl` 和需要额外 HTTP 请求头的媒体源走代理。
- 原片请求先发给上游，遇到符合条件的网盘跳转才交给播放器。匹配 `115.com`、`anxia.com`、`115cdn.com` 及其子域名，限标准 HTTP(S) 端口。普通外链、HLS/DASH 和上游直接返回的 200/206 仍由 VPS 转发。
- 在 **播放统计 → 最近线路** 查看当天同一节点、客户端的最近一次媒体请求。`115 网盘直链` 表示已发出网盘跳转；`源站直连` 是旧策略跳到 Emby；`VPS 代理中转` 表示由本机转发；`其他外链直连` 对应普通外链跳转。`上游播放受限` 表示识别到 `/_gl_notice/over_limit.mp4`，会保留原提示，具体原因以上游为准。

直链会让播放器看到临时地址。302 发出后，后续请求由播放器直接完成，代理看不到实际下载速度或播放结果。遇到地址过期、IP 或 UA 限制时，切回「全部代理」、关闭「直连外链」再重新播放。上游只返回媒体数据时，代理无法从中推导出网盘地址。

## 快速开始

三选一，都在 5 分钟内跑起来：

| 方式 | 适合 | 需要什么 |
| --- | --- | --- |
| [Docker Compose](#部署方式一docker-compose推荐) | 长期跑在服务器/NAS 上（**推荐**） | Docker + Compose v2 |
| [纯 Docker](#部署方式二纯-docker) | 已有自己的容器管理方式，不想引入 compose 文件 | Docker |
| [二进制](#部署方式三直接跑二进制) | 不想用容器，或要跑在 ARM/Windows 上 | 一个可执行文件 |

不管哪种方式，跑起来之后都是同一套流程：

1. 浏览器打开 `http://<服务器IP>:8787/admin`；
2. 粘贴 `ADMIN_TOKEN` 登录；
3. 「节点」→「新增节点」：填 Emby 上游地址和展示名，需要隐藏路径就设一个访问密钥；
4. 节点列表的「访问地址」列点小眼睛显示、点「复制」拿走的
   `http://<你的域名或IP>:8787/<节点名>[/<密钥>]` 就是 Emby 客户端要填的服务器地址；
5. 「规则」页配访问控制（UA/客户端过滤、限速、失败封禁），「统计」「日志」看流量与请求。

```bash
# 三个方式共用的自检命令
curl -s -w ' %{http_code}\n' http://127.0.0.1:8787/healthz   # 期望 ok 200
```

`/healthz` 是给健康检查用的轻量端点：不读数据库、不访问上游，健康时返回 200 和 3 字节 `ok`；
`ADMIN_TOKEN` 没配置或还是默认值时返回 **500**，这是刻意的——进程活着但配置是坏的，
Docker 的 healthcheck 会因此判 unhealthy。`/admin` 仍然免鉴权返回登录页（token 非法时同样 500），
但每 30 秒一次的健康检查已经不再下载 286KB 的管理页。

## 部署方式一：Docker Compose（推荐）

### 1. 准备文件

只需要两个文件 + 一个目录：

```
EmbyProxy/
├── compose.yml
├── .env            # 从 .env.example 复制
└── data/           # 容器写数据的地方，属主必须是 10001
```

```bash
git clone https://github.com/Chenglukas/EmbyProxy.git
cd EmbyProxy
cp .env.example .env
```

### 2. 生成并写入 ADMIN_TOKEN

```bash
# Linux / macOS / WSL
TOKEN=$(openssl rand -hex 32)
sed -i.bak "s|^ADMIN_TOKEN=.*|ADMIN_TOKEN=$TOKEN|" .env && rm -f .env.bak
```

```powershell
# Windows PowerShell
$token = -join (1..32 | ForEach-Object { '{0:x2}' -f (Get-Random -Maximum 256) })
(Get-Content .env) -replace '^ADMIN_TOKEN=.*', "ADMIN_TOKEN=$token" | Set-Content -Encoding utf8 .env
```

程序只拒绝两种情况：留空，或保留 `change-me-please`。**不检查长度**，但请用随机长串。

### 3. 建数据目录并对齐属主

容器内以 uid/gid **10001** 运行，bind mount 的宿主机目录属主必须对得上，否则 SQLite
打不开写事务（启动日志 `event=databaseInitFailed`）：

```bash
# Linux：这一步不能省（需要 root 或 sudo）
install -d -o 10001 -g 10001 ./data
```

Docker Desktop（Windows / macOS）的 bind mount 由虚拟机模拟属主，**通常不需要**这一步；
万一启动报 `databaseInitFailed`，再按上面的方式处理（Windows 上可用
`docker run --rm -v "$PWD/data:/data" alpine chown -R 10001:10001 /data` 对齐）。

### 4. 启动

```bash
docker compose up -d
docker compose ps            # State=running，Health 先 starting 约 20s，之后 healthy
docker compose logs -f --tail=50
```

启动日志里会先出现这几行（goroutine 与主流程交错，相对顺序不保证）：

```
event=memoryBudgetResolved  source=cgroup2 totalMB=... lowProfile=true socketKB=4096
event=socketBufferTuned     requested=... effective=... effectiveKnown=true
event=serverListening       addr=0.0.0.0:8787 db=/app/data/proxy.db
```

`effective` 比 `requested` 小就是被内核夹了，日志会顺带给 `advice` 字段（怎么抬上限，
见 [内核参数](#内核参数带宽上不去的头号原因)）。

### 5. 升级 / 停服 / 卸载

```bash
docker compose pull            # 拉新镜像
docker compose up -d           # 只重建变化的容器，数据在 ./data 里不动
docker compose logs --tail=30

docker compose stop            # 停，保留容器
docker compose down            # 删容器与网络，./data 仍然保留
rm -rf ./data                  # 真要清空数据才执行，不可恢复
```

想用固定版本而不是 `latest`：在 `.env` 里加 `EMBYPROXY_IMAGE=ghcr.io/chenglukas/embyproxy:1.2.3`，
`compose.yml` 会优先用它。

### 6. 换端口

`compose.yml` 里 `PORT` 同时决定**容器内监听端口**和**宿主机映射端口**，所以：

```bash
# 改宿主端口，容器内仍是 8787
sed -i 's|"${PORT:-8787}:${PORT:-8787}"|"8080:8787"|' compose.yml
docker compose up -d
```

或者直接在 `.env` 里改 `PORT=8080`（两边一起变成 8080，效果一样）。

### 7. 用自己构建的镜像

```bash
docker build -t embyproxy:local .

# 方式 A：构建并启动（compose 会先 build，然后直接用这个镜像）
docker compose up -d --build

# 方式 B：镜像已经构建好，指定 image 名
EMBYPROXY_IMAGE=embyproxy:local docker compose up -d --pull never
```

> 注意 `compose.yml` 里 `pull_policy: always`：普通 `docker compose up` 会**强制去仓库拉**镜像，
> 本地标签（`embyproxy:local`）不在仓库里就会报 `pull access denied`。所以上面两条命令
> 要么带 `--build`，要么带 `--pull never`。

## 部署方式二：纯 Docker

不需要 `compose.yml`，一条 `docker run` 等价于上面的编排。**下面这条命令可以直接复制**，
只需要替换 `ADMIN_TOKEN`、`/opt/embyproxy/data` 两处：

```bash
# 1. 数据目录（Linux 上属主必须是 10001）
sudo install -d -o 10001 -g 10001 /opt/embyproxy/data

# 2. 启动
docker run -d \
  --name embyproxy \
  --init \
  --restart unless-stopped \
  -p 8787:8787 \
  -e PORT=8787 \
  -e ADMIN_TOKEN='把这里换成 32 位以上随机串' \
  -e TZ=Asia/Shanghai \
  -v /opt/embyproxy/data:/app/data \
  --user 10001:10001 \
  --read-only \
  --tmpfs /tmp:rw,size=64m,mode=1777 \
  --security-opt no-new-privileges:true \
  --cap-drop ALL \
  --sysctl net.core.somaxconn=8192 \
  --sysctl net.ipv4.tcp_rmem="4096 87380 67108864" \
  --sysctl net.ipv4.tcp_wmem="4096 65536 67108864" \
  --sysctl net.ipv4.tcp_mtu_probing=1 \
  --sysctl net.ipv4.tcp_slow_start_after_idle=0 \
  --ulimit nofile=65536:65536 \
  --stop-timeout 25 \
  --log-opt max-size=10m \
  --log-opt max-file=5 \
  ghcr.io/chenglukas/embyproxy:latest
```

每个参数为什么在这里：

| 参数 | 作用 | 去掉会怎样 |
| --- | --- | --- |
| `--init` | 收尸 + 转发信号 | 长时间运行后可能留下僵尸进程 |
| `--user 10001:10001` | 与镜像内用户一致，非 root 运行 | 镜像的 `USER` 仍是 10001，显式写出只是为了提示 bind mount 要对齐 |
| `--read-only` | 根文件系统只读，程序只写 `/app/data` | 失去"被入侵也改不了系统文件"这层限制 |
| `--tmpfs /tmp` | SQLite 临时表/排序要写 `$TMPDIR` | 只读根下 SQLite 可能报 `unable to open database file` |
| `--cap-drop ALL` | 只监听 8787（>1024），不需要任何 capability | 白送一组用不到的特权 |
| `--sysctl net.ipv4.tcp_*` | 容器 netns 内可写，放宽拥塞窗口与 MTU 探测 | 高延迟链路带宽上不去 |
| `--ulimit nofile` | 每路播放至少 2 个 fd，默认 1024 不够 | 并发一高就 `too many open files` |
| `--stop-timeout 25` | 程序内部 Shutdown 宽限 10s，给够时间 | 正在传输的流会被 SIGKILL 打断 |
| `--log-opt` | 限制 json-file 日志体积 | 跑几个月把磁盘写满 |

> ⚠ **不要**加 `--sysctl net.core.rmem_max=...`：很多内核（含 Docker Desktop / WSL2）
> 根本不把 `net.core.rmem_max` 暴露给子 netns，加了容器会**启动失败**
> （`unsafe procfs detected` / `no such file or directory`）。这四项必须在宿主/虚拟机上配，
> 见 [内核参数](#内核参数带宽上不去的头号原因)。程序自己会用一条临时 socket 实测
> 真实生效值，不需要你猜。

### 纯 Docker 下的日常操作

```bash
docker ps --filter name=embyproxy            # STATUS 里应出现 (healthy)
docker logs --tail=50 embyproxy
docker inspect --format '{{.State.Health.Status}}' embyproxy
docker exec embyproxy /app/embyproxy --version

# 升级：拉新镜像 → 删旧容器 → 用同一条 docker run 再起（数据在 /opt/embyproxy/data）
docker pull ghcr.io/chenglukas/embyproxy:latest
docker rm -f embyproxy
# ...重新执行上面的 docker run

# 停 / 删
docker stop embyproxy
docker rm embyproxy
```

升级要重敲一遍 `docker run`，所以建议把这条命令存成 `run.sh` 或直接改用 Compose。

## 部署方式三：直接跑二进制

从 [Releases](https://github.com/Chenglukas/EmbyProxy/releases/latest) 下载对应平台的压缩包：

| 平台 | 文件 |
| --- | --- |
| Linux x86-64 | `embyproxy-linux-x64.tar.gz` |
| Linux x86（32 位） | `embyproxy-linux-x86.tar.gz` |
| Linux arm64 | `embyproxy-linux-arm64.tar.gz` |
| Linux armv7 | `embyproxy-linux-armv7.tar.gz` |
| Windows x64 | `embyproxy-windows-x64.zip` |
| Windows x86（32 位） | `embyproxy-windows-x86.zip` |
| Windows arm64 | `embyproxy-windows-arm64.zip` |

压缩包里是二进制 + `.env.example`，以及同一 Release 里的 `sha256sums.txt`。

```bash
tar -xzf embyproxy-linux-x64.tar.gz
mv embyproxy-linux-x64 embyproxy      # 压缩包里是平铺的二进制 + .env.example
cp .env.example .env
sed -i "s|^ADMIN_TOKEN=.*|ADMIN_TOKEN=$(openssl rand -hex 32)|" .env
./embyproxy --version          # EmbyProxy v0.1.0 (072b544, built 2026-12-14T11:16:11+08:00)
./embyproxy
```

程序的工作目录就是数据目录的基准：默认 `DB_PATH=./data/proxy.db`，
控制台历史写 `./data/console-logs.jsonl`，图片缓存写 `./data/image-cache/`。
换目录跑就把 `DB_PATH` 一起改掉，或者直接在目标目录里启动。

Windows 上双击 exe 也能跑（同目录要有 `.env`），控制台窗口关掉进程就退。

## 从源码构建

```bash
go version                     # 需要 1.26+（go.mod 写的是 1.26.0）
go build -trimpath -o embyproxy ./cmd/embyproxy
./embyproxy --version
```

交叉编译（不需要 CGO，产物是纯静态二进制）：

```bash
GOOS=linux  GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -o embyproxy ./cmd/embyproxy
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o embyproxy.exe ./cmd/embyproxy
```

自己做镜像（amd64 + arm64 一起出，构建阶段交叉编译，arm64 只是运行阶段要 QEMU）：

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  --build-arg VERSION=$(git describe --tags --always) \
  --build-arg COMMIT=$(git rev-parse --short HEAD) \
  --build-arg BUILT_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ) \
  -t embyproxy:local --load .
```

只在本机构建单架构，去掉 `--platform` 与 `--load` 之外的参数即可。

## 配置项

所有配置都是环境变量（Compose 里走 `.env`）。**标「可选」的留空即用默认值。**

### 基础

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ADMIN_TOKEN` | 无，**必填** | 管理面板与 API 的凭证。留空或等于 `change-me-please` 时进程直接退出（exit 1）。不校验长度 |
| `PORT` | `8787` | 监听端口，绑定 `0.0.0.0` |
| `DB_PATH` | `./data/proxy.db`（镜像内 `/app/data/proxy.db`） | SQLite 路径，父目录不存在会自动创建 |
| `SERVER_NAME` | 空 | 抓包日志文件名后缀，多实例共用一个目录时用来区分 |
| `TZ` | `Asia/Shanghai`（镜像内置） | 面板时间显示与保号任务的本地时间 |
| `ADMIN_2FA_DISABLED` | `false` | 紧急恢复用：`true` 时跳过 2FA 校验。改回 `false` 需重启 |
| `GOMEMLIMIT` | 空（由内存预算自动设定） | 手动限制 Go 堆，建议容器内存上限的 ~80%，如 `1536MiB` |

### 性能与内存（一般不用动）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PROXY_MEMORY_LIMIT_MB` | 自动探测 | 显式声明内存预算（MB）。容器 `memory.max` 不准时用 |
| `PROXY_GOGC` | 低档 50 / 常规 100 | GC 频率；调低更省内存、更吃 CPU |
| `PROXY_SOCKET_BUFFER_KB` | 内存预算的 1/256，上限 32768 | 单连接 socket 缓冲请求值（KiB），会被低内存档夹到安全上限 |
| `PROXY_STREAM_BUDGET_MB` | 低档 170 / 常规 192 | 全站流式拷贝缓冲总量上限 |
| `PROXY_HOT_CACHE_MB` | 自动 | 播放热点数据容量（MiB）。自动取内存预算的 1/64，向下取整，最高 64；探测失败或不足 1 MiB 时关闭。手动设 `0` 关闭，`1` 至 `256` 指定容量 |
| `PROXY_TTL_MAP_CAP` | 低档 20000 / 常规 100000 | TTL 缓存条目上限 |
| `PROXY_UPSTREAM_IDLE_SEC` | `30` | 上游多少秒不吐字节就断开（夹在 5..600）。跳片后靠它回收连接 |
| `PROXY_UPSTREAM_WARM_INTERVAL_SEC` | `20` | 上游连接预热探测间隔（秒）；默认取上游空闲超时的 2/3（空闲 30 秒时 20 秒，最高 30 秒），`0` 关闭，显式设置小于 5 按 5 处理。每轮对每个节点当前生效的上游目标发一次 `GET /System/Ping`，覆盖 API/播放动作/播放流三套连接池，详见下文「连接预热」 |
| `PROXY_API_SWR_FRESH_SEC` | `30` | `Latest/Resume/NextUp/Episodes/Seasons` 及 `Items` 列表 GET 的新鲜期（秒），夹在 5..3600；`0` 关闭 SWR。按认证请求头隔离用户，单条上限 2MiB、最多 256 条 / 32MiB |
| `PROXY_API_SWR_STALE_SEC` | `300` | 超过新鲜期后仍先回旧数据的窗口（秒，最大 6 小时，小于新鲜期时自动对齐）；命中陈旧数据时后台单飞刷新，刷新失败继续回旧值 |
| `PROXY_IMAGE_PREFETCH_WIDTH` | 自动 | 列表预取海报请求的 `maxWidth`（夹在 160..2160）。不设时按近期客户端 `Primary` 图片的请求宽度做 EWMA，自动选 320 / 480 / 720；冷启动默认 720 |
| `PROXY_NO_IDLE_DEADLINE` | 空 | 设为任意非空值即关闭上游空闲断开，**仅排障用** |
| `PROXY_SPLICE` | `off` | Linux 零拷贝内核泵。要开先在目标内核上跑 `PROXY_SPLICE=on go test ./internal/proxy -run Splice -v` |

### 连接预热

远程上游的连接池冷时，起播要先付一次完整的 TCP + TLS 握手（实测某上游约 290ms）。二创版内置了低频保活探测：

- 启动后立即探一轮，之后每 `PROXY_UPSTREAM_WARM_INTERVAL_SEC` 秒一轮；默认取上游空闲读超时的 2/3（空闲超时 30 秒时为 20 秒，最高 30 秒），必须严格早于空闲超时，否则连接在两次探测之间已被回收；
- 每个已配置节点只探**当前生效的那条上游线路**，故障切换后自动改探新线路；
- 每轮对 `http.Transport` 的三套池各发一次匿名 `GET /System/Ping`：`standard`（API/图片）、`playbackAction`（播放进度上报）、`playbackStream`（媒体流）。三个客户端共享各自池的同一 `Transport`，响应体读尽后关闭，连接回到空闲池，下一次真实请求直接复用已握手的连接；
- 探测是尽力而为的旁路：不跟随重定向、不改健康/封禁状态、不影响路由；探测复用的旧连接若已失效，会等 50ms 后换新连接重试一次，成功细节在 debug 日志的 `event=upstreamWarmed`（带 `attempts`）；两次都失败才记一条 `event=upstreamWarmFailed` 的 warn，下一轮再试；
- 间隔必须小于传输层 `IdleConnTimeout`（90s）和上游自己的空闲超时，否则连接在两次探测之间仍会被关掉。设为 `0` 可完全关闭；
- 代价是每个节点最多多出三条空闲连接（每个池一条），都是极小的 `Ping` 请求，不会走账号鉴权，也不消耗播放流量。

### 起播与列表延迟优化

- **图片缓存**：缓存键剥掉认证/设备/会话/缓存破坏参数和可统一的分辨率参数（语义不明确的 `t/version/userId/client` 与 `blur` 不剥）；`Items` 列表 JSON 返回后后台预取前 16 张 `Primary` 海报（含 Series/Parent 回退，2 并发）；预取宽度按近期客户端 `Primary` 请求自适应 320/480/720，并记录 `VariantWidth` 以便大图升级；404 负缓存 2 分钟、5xx 负缓存 30 秒；并发同键请求通过已有 fill 合并。客户端中途取消的图片 GET 会脱离请求上下文重试一次并写完缓存，浏览器下次再要同一张直接命中。访问日志带 `imageCacheSource=prefetch|request`、`imageCacheNegativeHit`。
- **0-0 探头本地合成**：真实 200/206 流响应会记下总长度、`Content-Type/ETag/Last-Modified` 与首字节（5 分钟）；之后同身份的精确 `Range: bytes=0-0` 直接本地回 `206`，不再等上游一轮。
- **进度上报异步**：格式合法的 `POST /Sessions/Playing/Progress` 立即回 `204` 并打开节流窗口，真实转发在后台按播放会话串行执行，超时 20 秒、并发预算 32；同一会话积压时只保留最新一条待发进度，中间位置合并丢弃（`progressAsyncCoalesced`）。上游失败只记日志，不影响播放器。畸形 JSON 仍同步交给上游校验。
- **stream 读预取**：`hotCache` 不再因上游 `Cache-Control: private, no-store` 直接 bypass；验证器优先强 ETag，其次 `Last-Modified`，都没有时用文件总长度做短 TTL 版本。上游仍带 `If-Range`/范围校验，播放器侧响应仍是 `no-store, no-transform`。
- **幂等 GET 重试**：GET/HEAD 在拿到响应前失败（客户端仍在线）会原目标重试一次并换新请求/连接；客户端已取消时，图片、0-0 探头与 SWR 列表 GET 会后台重试并预热对应缓存。POST 不重试；已经开始的流仍走既有按已传字节的续传。
- **API SWR**：列表 GET 首次回源并缓存；新鲜期内直接命中，陈旧期内立即回旧数据并后台刷新一次。`Cache-Control: no-cache/no-store`、带 `Range` 的请求不缓存。播放进度只失效该身份/用户的 `Resume/NextUp`；播放开始/停止、收藏、已看标记及用户条目变更失效对应用户的全部列表；节点 epoch 保证变更前已在途的刷新不会把旧数据写回。
- **统计口径**：管理面板“真实命中率”按正向图片命中计算；`negativeHits` 单列负缓存命中，`prefetchStores/prefetchHits` 统计预取写入与命中，`hotCacheReason`/`hotCacheValidator` 记录 bypass 原因与验证器类型。
- **日志降噪**：`requestStarted` 仅在 `debug` 日志级别产生；`/healthz` 探针完全不计入访问日志与历史环；`/favicon.ico` 的访问日志降为 debug（info 级别不记录）。

### 播放排障日志

每个请求结束都会有一条 `event=requestFinished` 访问日志，播放相关字段已足够直接从单行定位慢在哪一段：

- **请求分类**：`requestKind=stream|playback-api|playback-lifecycle|progress|image|api|streaming|static`，播放/图片请求附带 `clientUA/clientName/clientVersion`。
- **阶段耗时**：`responseReadyMs`（到上游响应头可用）、`firstReadMs`（到首字节）、`copyMs`（拷贝阶段）、`totalMs`（整请求）、`throughputBps`（拷贝吞吐）。
- **上游网络**：`upstreamPool`、`upstreamAttempts`、`upstreamNewConns`、`connReused`、`connIdleMs`、`dnsMs`、`connectMs`、`tlsMs`、`reqWriteMs`、`upstreamTTFBMs`、`tlsVersion`、`tlsResumed`、`upstreamAddr`、`upstreamProto`、`target/nodeTarget`。复用热连接时 `connReused=true` 且 `dns/connect/tls` 通常为 0；冷连接/TLS 慢会直接体现在 `tlsMs`。
- **拷贝瓶颈**：`streamCopyMode=copy|copy+resume|splice|splice+resume`、`upstreamReadBytes/downstreamWriteBytes`、`upstreamReadWaitMs`（等上游读取累计）、`downstreamWriteWaitMs`（等客户端写累计）、`upstreamReadMaxMs/downstreamWriteMaxMs`（单次最长阻塞）、`upstreamReadSlowCalls/downstreamWriteSlowCalls`（≥250ms 的慢调用次数）、`startupReadWaitMs/startupWriteWaitMs`（起播 4MiB 内等待）。上游抖动表现为 `upstreamReadWaitMs/maxMs` 高；客户端链路慢表现为 `downstreamWriteWaitMs` 高。
- **流恢复与缓存**：`range/contentRange`、`hotCache=hit|miss|bypass|fallback|seek-pass` 及 `hotCacheValidator/hotCacheReason/hotCacheBytes`、`streamProbe=local`、`streamResumeAttempts/Failures/Bytes/From/Error`、`idempotentRetry=success|failed|warm-aborted`、`streamCopyMode`。
- **进度异步**：`progressForward=async`；后台失败单独打 `event=progressAsyncFailed` / `progressAsyncUpstreamRejected`（含 `id/node/target/status/elapsed/error`），积压合并打 `event=progressAsyncCoalesced`。
- **错误事件**：`event=requestFailed`（含 id/method/uri/error 与全部访问字段）、`event=targetFailed`（目标、耗时、错误）、`event=upstreamRetryableStatus`（状态与原因）、`event=bodyCopyInterrupted`（`side/reason/bodyCopyError/bodyCopyContextErr/firstReadMs/lastReadMs/lastWriteMs` + 续传与网络字段）。日志级别默认 `info`，`debug` 才额外打 `requestStarted`、`upstreamReady`、`upstreamWarmed` 等细节。

### 调试（正常部署别开）

| 变量 | 说明 |
| --- | --- |
| `PROXY_DEBUG_COPY` | 打印每次拷贝的读写阻塞耗时 |
| `PROXY_DRAIN_UPSTREAM` | 额外把上游剩余字节读完再关，用于对比验证 |
| `PROXY_SPLICE_TRACE` / `PROXY_SPLICE_IDLE` / `PROXY_SPLICE_PIPE_KB` | splice 每流诊断行 / 空闲阈值 / 管道大小 |
| `PROXY_SYNTH_WRITE` | 不读上游正文，按同样体量向客户端写合成数据（512 MiB），单独测量客户端写路径 |
| `EMBYPROXY_SOAK` | 长跑混合流量压测的时长（Go duration 写法，如 `30s`；测试用，默认 12s） |

## 数据、备份与迁移

`data/` 目录里有什么：

| 路径 | 内容 | 少了会怎样 |
| --- | --- | --- |
| `proxy.db` + `proxy.db-wal` + `proxy.db-shm` | 全部业务数据：节点、用户、统计、配置、管理员会话 | 配置与统计全丢 |
| `console-logs.jsonl`（+ 轮转的 `.1`…`.N`） | 控制台历史 | 只是面板上看不到旧日志 |
| `image-cache/` | 海报/剧照缓存（按 hex 分片存 `.body` + `.json`） | 会被重新从上游拉，可安全删除 |
| `traffic-captures[-SERVER_NAME].jsonl` | 抓包导出 | 仅影响问题复现 |

**冷备（最稳）**：

```bash
docker compose stop
tar -czf embyproxy-data-$(date +%F).tar.gz -C . data
docker compose start
```

**热备（不停服）**：SQLite 在 WAL 模式下不能只 `cp proxy.db`——最近的事务还在 `-wal` 里。
要么连同 `-wal` / `-shm` 一起拷（拷贝期间有写入风险），要么用 SQLite 的在线备份：

```bash
sqlite3 data/proxy.db ".backup 'backup.db'"     # 宿主机需要装 sqlite3
```

**迁移到新机器**：停旧容器 → 打包整个 `data/` → 在新机器解包 → 对齐属主
`chown -R 10001:10001 data` → 起容器。`DB_PATH` 不需要改。

**别把 `data/` 放在 NFS / SMB / Windows 共享目录上**：SQLite 的文件锁语义在网络文件系统上
不可靠，轻则 `database is locked`，重则库损坏。

## 播放热点缓存部署与验证

**推送到 `main` 只跑 CI，发布版本标签后才会更新 GHCR 镜像。** 要立即使用 `main`，在完整源码仓库的 `main` 分支执行下列命令。先按上面的 Compose 步骤准备 `.env`、`./data`，升级时保留原数据目录和管理员配置，建议先备份。重建容器会中断当前播放。

```bash
git pull --ff-only origin main
export EMBYPROXY_IMAGE=embyproxy:local
COMMIT=$(git rev-parse --short HEAD) docker compose build app
docker compose up -d --pull never --force-recreate app
docker compose ps app
docker compose logs --tail=50 app
```

后续沿用本地构建时，在 `.env` 固定 `EMBYPROXY_IMAGE=embyproxy:local`，启动仍带 `--pull never`。切回正式版时取消上面导出的变量（`unset EMBYPROXY_IMAGE`），恢复 `.env` 原镜像配置，再执行 `docker compose pull app && docker compose up -d app`。

- **默认开启**：1 GiB 环境默认 16 MiB，按需分配 64 KiB 数据页，按最近使用顺序淘汰，5 分钟未访问的页过期。每个实例独立，重启清空；无需迁移数据库或挂载新目录。索引另占少量内存，命中时的临时副本计入流式拷贝预算。
- **调整或关闭**：在 `.env` 写 `PROXY_HOT_CACHE_MB=16` 或 `PROXY_HOT_CACHE_MB=0`。本地镜像重新执行上面的 `up` 命令，正式镜像执行 `docker compose up -d --force-recreate app`。只执行 `restart` 不会更新容器环境变量。纯 Docker 用 `-e PROXY_HOT_CACHE_MB=16` 重建，二进制启动前设置同名环境变量。
- **适用范围**：普通反代原片流按实际读取缓存头部 4 MiB、尾部 2 MiB 和中段请求起点后最多 1 MiB，未读部分不预取。只对单段 Range GET 复用连续前缀，每次最多 4 MiB。请求路径、节点、最终目标、IP、身份、查询串或请求头变化都可能导致未命中。直连 302、HLS 清单、条件请求、多段 Range、弱或缺失 ETag、压缩响应及上游 `private` / `no-store` 等情况跳过复用。
- **续播与拖动**：对 `Range: bytes=N-`（N > 0，从指定位置读到末尾）保留播放器给出的原始范围，不拼接探测请求留下的缓存前缀，避免短时换签导致重复回源。可缓存的响应仍会为后续指定结束位置的请求填充数据。代价是可能重新下载一段已探测过的内容。`bytes=0-`、有结束位置的范围和尾部探测仍按原规则复用。
- **校验与收益**：命中时用 `If-Range` 请求余下部分，完整命中也向上游取最后 1 字节。核对 `206`、强 ETag、最终 URL、总大小与区间后才发送缓存。版本或区间不一致时按原请求重取；鉴权失败直接走原错误处理。节省重复下载量，仍有一次上游往返。若上游频繁换签或不兼容 `If-Range`，可关闭对比。

验证时，用同一个有效播放地址和身份连续请求两次，避免将带密钥的 URL 贴进公开日志。下面的 `PLAY_URL` 需在本机预先设置为带有效鉴权的代理地址：

```bash
for i in 1 2; do
  curl -fsS -r 0-131071 -o /dev/null -w 'HTTP %{http_code} bytes=%{size_download} first=%{time_starttransfer}\n' "$PLAY_URL"
done
docker compose logs --tail=100 app | grep hotCache
```

支持 Range 且足够大的文件，两次均应看到 `206` 和 `131072` 字节。开启访问日志后查 `hotCache=miss`（未命中）、`hit`（命中）、`fallback`（按原范围重取）、`seek-pass`（非零起点读到末尾，保留原始请求）或 `bypass`（跳过），`hotCacheBytes` 表示选用的缓存前缀长度。关闭缓存或请求未进入候选路径时可能没有该字段。

## 起播或拖动后等待

默认转发路径下，媒体 `200` / `206` 响应的每一次写入都立即刷新（不再按 20 ms 窗口合并）。代理不重排、不拆并音视频字节，所有刷新都按上游到达顺序进行。
播放器关闭短请求时，已完整读完的上游连接仍可复用。若前面还有 Nginx，确认它接受
`X-Accel-Buffering: no`，或仅在媒体转发位置设置 `proxy_buffering off;`。

可续传的媒体响应若有 ETag / Last-Modified 校验器、支持字节范围且长度已知，默认在单次上游读取连续 5 秒没有数据后尝试 `Range` + `If-Range`，恢复位置为已转发字节之后。只有连续 3 次恢复尝试都没有产生任何字节才算失败；任何一次恢复了字节都会把计数清零，所以长片播放可以经历多次断流。恢复请求本身传输失败时按 250 ms 起、最多 2 s 退避重试；响应校验失败（范围错配、校验器变化）立即终止。空闲看门狗对每一次尝试（包括最后一次）都生效。等待下游写入时不启动新的读计时。
没有长度的分块媒体流若在上游异常中断，代理会中止下游响应，避免播放器把断流当成正常结束。
环境变量 `PROXY_RESUME_IDLE_MS` 可设为 `500` 到 `600000`（毫秒），默认 `5000`，`0` 关闭提前恢复，常规连接超时仍有效。转码分片生成较慢时可调高阈值；不建议直接用最低值。访问日志中 `streamResumeAttempts` 为发起的恢复请求数，`streamResumeFailures` 为当前连续无进展失败计数。实验性的 Linux 零拷贝路径使用独立的 `PROXY_SPLICE_IDLE`。

若 HLS 有画面但缺音轨，检查播放器带 `Range: bytes=0-` 或 `bytes=0-65535` 获取的清单。有界请求仅在确认从头覆盖整个清单时才重写。重写后返回 `200` 与新长度，同源根路径音轨地址应包含节点前缀。真正的局部清单按原范围透传。分块 `206` 若声明覆盖整个清单，但实际字节数与 `Content-Range` 不符，代理返回 `502`。

用同一客户端、同一片源对比直连、仅经过 EmbyProxy、经过完整入口三种情况。拖动后查看对应请求的访问日志：

- 非零起点的 `Range` 通常应返回 `206`，`Content-Range` 起点应与请求一致。若返回 `200`，检查上游是否忽略范围或 `If-Range` 校验是否失效。
- `responseReadyMs` 高：检查线路、建连、重定向和上游处理。`firstReadMs` 高：响应已就绪，但代理读到首批正文较晚。两者都不是客户端首帧时间。
- 首包快但随后停顿：普通媒体转发会在请求结束时把前 4 MiB 内 ≥250 ms 的最长单次读取或写入等待记入访问日志。`startupReadWaitMs` 和 `startupReadAfterBytes` 表示读取等待时长和此前读到的字节数（相对本次响应）；`startupWriteWaitMs` 表示写给下游的等待时长。若出现 `streamResumeAttempts`，同时检查是否发生断流续传。这些字段不统计解码、多个短延迟相加或后续 4 MiB 以外的等待。
- 对比 Flow TV 等播放器的偶发续播停顿时，固定影片、音轨、续播点和节点，重复多次，记录发生时间和播放模式。若返回 `302` 由客户端直连，视频传输耗时应在最终地址测量；代理只看到跳转。分享日志时仅摘取状态码、范围、缓存和耗时字段，省略完整 URL、IP 和身份信息。

回归测试：`go test ./internal/proxy -run 'TestPlayback|TestHLS|TestSplice' -count=1 -v`。复制微基准：`go test ./internal/proxy -run '^$' -bench BenchmarkPlaybackDelivery -benchmem`，该指标不含网络及解码耗时。

## 声音先走，首帧停留一段时间才动

先用同一播放器、同一音轨分别从头播放和从问题位置续播，记录 Emby 播放信息中的直放、重新封装或视频转码模式。

- **只在代理下出现且使用 HLS**：对照音轨和视频的子清单、初始化段（`#EXT-X-MAP`）与首个分片是否成功。代理内部跟随同主机、同端口的重定向后，会按最终清单地址解析相对引用；检查后续请求是否仍发往旧目录并返回 `404`。这和播放器自己收到 `302` 去直连是两种情况。
- **直连也出现，特别是续播或拖动后**：如果从非关键帧位置开始复制压缩流，音频可能先开始，而第一个可解码画面的显示时间还在后面。播放器提前显示它时就会像定格一样。可对比原片直放与临时强制视频转码（确认不是只转音频），或切换播放器的精确定位选项。仅对照同一播放起点生成的实际流，整部原片的起始时间不能代表续播结果。
- **核对时间戳**：对本地保存的自包含起播样片执行 `ffprobe -v error -show_entries stream=index,codec_type,start_time -of csv sample.mp4`。若选中视频轨比音轨晚约等于定格时长，再核对首帧显示时间。代理不会移动媒体时间戳或丢弃开头的声音。

## 起播有画面但没有声音

先看 Emby 播放信息，确认是转码分片还是原片直放：

- **HLS 独立音轨**：检查主清单 `#EXT-X-MEDIA:TYPE=AUDIO` 的 `URI`、音频子清单及首个音频分片。代理会给根相对路径和普通代理模式下的同上游绝对路径补齐节点前缀，保留 `AudioStreamIndex` 等参数。观察首个音频请求是否出现 404、重试或明显晚于视频。入口反代应保留节点路径和查询串，避免额外缓冲。
- **原片直放**：同一文件的音视频字节一起传输。用同一客户端、同一音轨对比直连与反代；两者都静音时，检查片源音轨起始时间，临时关闭播放器的音频直通或切换 AAC 音轨对比。客户端收到直连 `302` 后，媒体流量走最终地址。

专项回归：`go test ./internal/proxy -run 'Playback|HotCache|HLS|SpliceResumeTail|DirectPlaySkipsManifests' -count=1 -v`。

## 内核参数（带宽上不去的头号原因）

代理要把每个字节搬两次：一次从上游 socket 出来，一次进客户端 socket。用系统默认缓冲
（Windows 64 KiB、多数 Linux 208 KiB）时，单条流的速率被"缓冲 ÷ RTT"卡住，而不是被链路卡住：
512 MiB 的 loopback 单流实测只有 **0.42 GiB/s**，把两端缓冲抬到 16/32 MiB 后到 **1.88 / 2.05 GiB/s**
（对照：直接传输 2.21 GiB/s）。

程序会自动 `setsockopt(SO_RCVBUF/SO_SNDBUF)` 到内存预算允许的值，但 Linux 会把它夹到
`net.core.rmem_max` / `wmem_max`（多数发行版默认 **212992**，约 208 KiB）。

### 哪些参数能在容器里设（2026-12 实测，Docker 29.6 / kernel 6.6.87）

| 参数 | 容器 netns 内可写 | 怎么配 |
| --- | --- | --- |
| `net.core.somaxconn` | ✅ | 写进 `compose.yml` 的 `sysctls` 或 `docker run --sysctl` |
| `net.ipv4.tcp_rmem` / `tcp_wmem` | ✅ | 同上 |
| `net.ipv4.tcp_mtu_probing` | ✅ | 同上 |
| `net.ipv4.tcp_slow_start_after_idle` | ✅ | 同上 |
| `net.core.rmem_max` / `wmem_max` / `rmem_default` / `wmem_default` | ❌ **不可写** | 只能在宿主 / Docker Desktop 的 VM 里配 |
| `net.core.netdev_max_backlog`、`fs.file-max` | ❌（全局参数） | 同上 |

实测依据：容器内 `ls /proc/sys/net/core` 只剩 `somaxconn`、`rps_default_mask`、`txrehash`、
`xfrm_*`，读 `rmem_max` 直接 `No such file or directory`。此时把它写进 `sysctls` 会让容器
**启动失败**：

```
open sysctl net.core.rmem_max file: unsafe procfs detected: ...
proc/./sys/net/core/rmem_max: no such file or directory
```

### 原生 Linux 宿主机

```bash
sudo cp deploy/sysctl-embyproxy.conf /etc/sysctl.d/99-embyproxy.conf
sudo sysctl --system
sysctl net.core.rmem_max net.core.wmem_max     # 期望 33554432
```

`deploy/sysctl-embyproxy.conf` 里是带注释的整套值；只关心最小集的话就三行：

```bash
net.core.rmem_max = 33554432
net.core.wmem_max = 33554432
net.ipv4.tcp_rmem = 4096 87380 67108864
```

### Docker Desktop（Windows / macOS，WSL2 后端）

内核在 WSL2 里，`/etc/sysctl.d` 不在宿主上。用仓库里的脚本：

```powershell
# 管理员 PowerShell（在仓库根目录）
powershell -ExecutionPolicy Bypass -File deploy\docker-desktop-sysctl.ps1
```

脚本内部就是往 VM 里写 `/proc/sys`（发行版里常常没有 `sysctl` 二进制，所以默认不调它）：

```powershell
wsl -d docker-desktop -e sh -c "printf '%s' 33554432 > /proc/sys/net/core/rmem_max"
wsl -d docker-desktop -e sh -c "printf '%s' 33554432 > /proc/sys/net/core/wmem_max"
```

**Docker Desktop 重启后会回落到 212992**，脚本要跟着开机/启动一起跑（放进任务计划程序）。

### 怎么确认生效

程序不看 `/proc` 猜，而是开一条临时 socket 实测：

```bash
docker compose logs | grep -E 'memoryBudgetResolved|socketBufferTuned'
# effective 接近 requested，effectiveKnown=true 即正常
# effective 明显小于 requested，日志里的 advice 字段就是该执行的 sysctl
```

面板「系统配置 → 性能 → Socket 缓冲区」里也能看到实测生效值、运行环境与内核上限的
读取状态（容器内看不到 `rmem_max` 时显示"容器内不可见"，而不是谎报未限制）。

## 内存预算与低配机器

启动时按 `cgroup v2 memory.max` → `cgroup v1` → `/proc/meminfo` 的顺序探测可用内存，
**≤ 1.5 GiB 走低内存档**，否则走常规档：

| 项目 | 低内存档（≤1.5 GiB） | 常规档（>1.5 GiB） |
| --- | --- | --- |
| Go 堆软上限 | 内存的 65% | 内存的 80% |
| `GOGC` | 50 | 100 |
| socket 缓冲 | 内存/256（夹在 1..32 MiB，1 GiB → 4 MiB） | 内存/256（夹在 1..32 MiB） |
| 流式拷贝预算 | 内存/6（夹在 32..192 MB，1 GiB → 170 MB） | 同左（大机器到 192 MB 封顶） |
| TTL 缓存条目 | 20 000 | 100 000 |
| 日志环 / 历史文件 | 500 条 / 5 个 | 2000 条 / 20 个 |
| 空闲连接数（每个 transport、每主机） | 8 | 64 |

单个连接的拷贝缓冲最大档为 **1 MiB × 3 块**（未知长度或大流）；已知 `Content-Length`
的小响应会按长度收缩到 512 KiB、256 KiB、128 KiB、64 KiB，≤64 KiB 直接直拷。预算不足时
继续降低块数与块大小，最终走 64 KiB 直拷——所以低配机器上的表现是"吞吐略降"或"小响应少占内存"，
不是"直接 OOM"。播放动作、播放流、原始直连各自使用独立 transport；普通 API、图片和
跟随重定向共享一套标准 transport（空闲连接上限按每个 transport 单独计算）。智能网盘直链的
探测与回退复用播放流 transport，只改变重定向策略（遇到符合条件的 115 目标直接返回 302，不下载网盘内容）。

想验证选档是否正确：

```bash
docker compose logs | grep memoryBudgetResolved
# source=cgroup2 totalMB=1024 lowProfile=true socketKB=4096 streamMB=170
```

## 吞吐实测

同一台机器、loopback、单流 512 MiB、端到端走代理（数值来自 `internal/nettune` 的注释与
STABILITY-AUDIT.md，可自行复现）：

| 配置 | 吞吐 |
| --- | --- |
| 系统默认缓冲（208 KiB） | 0.42 GiB/s |
| 两端 16 MiB | 1.88 GiB/s |
| 两端 32 MiB | **2.05 GiB/s** |
| 两端 64 MiB | 1.76 GiB/s（过了甜点，回退） |
| 只抬一侧 | 0.5 ~ 0.9 GiB/s |
| 直连基线 | 2.21 GiB/s |

结论：32 MiB 是甜点；**两端都要抬**，只抬一侧几乎没收益。

## 排障

| 现象 | 原因 | 处置 |
| --- | --- | --- |
| `docker compose ps` 一直 `unhealthy`，日志有 `event=adminTokenConfigInvalid` | `ADMIN_TOKEN` 空着或还是 `change-me-please` | 填一个随机串，`docker compose up -d` 重建 |
| 启动即退出，日志 `event=databaseInitFailed`，报 `unable to open database file` / `readonly database` | `./data` 属主不是 10001，或挂在 NFS/SMB 上 | `install -d -o 10001 -g 10001 ./data`；换到本地磁盘 |
| 启动即退出，报 `address already in use` | 8787 被占 | 改 `PORT`，或 `ss -ltnp \| grep 8787` 找占用者 |
| `/admin` 返回 500 | 同第一条（token 非法时登录页故意 500） | 同上 |
| 面板能开但播放卡、带宽只有几 MB/s | 内核 socket 上限被夹 | 见[内核参数](#内核参数带宽上不去的头号原因)；看 `socketBufferTuned` 的 `effective` |
| 视频花屏/卡在固定位置，日志无报错 | 开了 `PROXY_SPLICE` 且内核有 skb 语义差异 | 先关掉 `PROXY_SPLICE` 复跑；确认要在该内核用就跑 splice 专项测试 |
| 拖动进度条后内存不回落 | 上游连接没断 | 确认 `PROXY_NO_IDLE_DEADLINE` 没被设；看 `PROXY_UPSTREAM_IDLE_SEC` 是否过大 |
| 并发一高就 `too many open files` | fd 上限 | `--ulimit nofile=65536:65536` |
| 重启后要重新登录 | 会话没落库 | 正常版本不会；检查 `data/` 是否可写 |
| 想临时关 2FA 进后台 | 手机丢了/验证器没了 | `.env` 加 `ADMIN_2FA_DISABLED=true` 重启，处理完改回 `false` 再重启 |

看日志的姿势：

```bash
docker compose logs -f --tail=200 | grep -E 'event=(serverListening|memoryBudgetResolved|socketBufferTuned|databaseInitFailed|bodyCopyInterrupted)'
```

## 开发与测试

```bash
go vet ./...
go build ./...
go test ./...                                   # 约 60s，含 SQLite 与代理集成测试

# Linux 专有：splice 零拷贝泵的字节级回归 + 压力用例
PROXY_SPLICE=on go test ./internal/proxy -run 'Splice|Stress' -v

# 可选：用本地带音轨的 MP4 样片跑热点缓存音频用例（未设置时该用例自动跳过）
PROXY_TEST_AUDIO_FILE=/path/to/sample.mp4 go test ./internal/proxy -run TestHotCacheAudioSample -v
```

CI（`.github/workflows/ci.yml`）在 ubuntu 与 windows 上各跑一遍 `vet/build/test`，
Linux 额外跑 splice 专项；打 tag 即触发 Release：7 个平台的压缩包（Linux x64 / x86 /
arm64 / armv7、Windows x64 / x86 / arm64）+ `sha256sums.txt` + 多架构镜像
`ghcr.io/chenglukas/embyproxy:<tag>` 与 `:latest`。

Release 正文由 `.github/release-notes-template.md` 渲染（署名、镜像地址、二进制用法
是固定的），末尾自动追加「上一个 tag 到本次 tag」的提交列表与完整对比链接，所以
发版只需要打 tag，不用手写正文。

```bash
# 本地构建镜像，并验证二进制自报版本
docker build -t embyproxy:local .
docker run --rm embyproxy:local --version
```

## 致谢与许可

- 上游项目：[hkfires/EmbyProxy](https://github.com/hkfires/EmbyProxy) —— 本仓库的代码基线
- 更上游：[chenhr454/emby---worker](https://github.com/chenhr454/emby---worker)

本仓库以 **MIT** 许可发布，见 [LICENSE](LICENSE)（保留上游版权声明，并标注 AI 二创的修改）。
上游 README 同样声明 MIT。
