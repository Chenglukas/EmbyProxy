# EmbyProxy 部署手册（Linux / Docker）

三种部署方式任选一种。所有方式都只持久化一个目录：`data/`（SQLite 主库
`proxy.db` 加 `-wal` / `-shm` 旁文件、抓包日志、控制台历史、图片缓存）。

---

## 0. 公共准备

### 0.1 生成 ADMIN_TOKEN

`ADMIN_TOKEN` 必填，缺失（空值）或仍是占位值 `change-me-please` 时，管理接口会直接
返回 500 并拒绝启动（`auth.ValidateAdminToken` 只拦这两种情况，不检查长度）。

```bash
openssl rand -hex 32
```

把输出写进 `.env`：

```bash
cp .env.example .env
sed -i "s|^ADMIN_TOKEN=.*|ADMIN_TOKEN=$(openssl rand -hex 32)|" .env
```

### 0.2 数据目录属主

容器以固定 uid/gid `10001` 运行。宿主机目录如果是 root 建的，SQLite 会因为
拿不到写锁而启动失败（`database init failed`）。首启前先对齐属主：

```bash
mkdir -p data
sudo chown -R 10001:10001 data
```

不要把这个目录放在 NFS / SMB / Windows 共享上 —— SQLite 的文件锁语义在那类
文件系统上不可靠，WAL 模式尤其容易读到半写状态。

### 0.3 宿主机内核参数

```bash
sudo install -m 0644 deploy/sysctl-embyproxy.conf /etc/sysctl.d/99-embyproxy.conf
sudo sysctl --system
sysctl net.core.rmem_max net.core.wmem_max
# 期望：33554432 / 33554432
```

**这一步不能用容器内的 `sysctls:` 代替。** `net.core.rmem_max` / `wmem_max` /
`rmem_default` / `wmem_default` 在不少内核上并不暴露给子 netns（容器内
`ls /proc/sys/net/core` 只剩 `somaxconn`、`rps_default_mask`、`txrehash`、`xfrm_*`），
写进 `compose.yml` 或 `docker run --sysctl` 会让容器直接启动失败：

```text
open sysctl net.core.rmem_max file: unsafe procfs detected:
openat2 fsmount:fscontext:proc/./sys/net/core/rmem_max: no such file or directory
```

必须在宿主（Docker Desktop 则是它自己的 VM，见 0.4）上抬；抬到 ≥ 32 MiB 就够（内核按 min(请求值, 上限) 夹，回读到 32 MiB 即完整接受）；容器 netns 只负责
`somaxconn` 与 `net.ipv4.tcp_*` 这几项。裸机部署同样必须做这一步，否则 32 MiB 的
setsockopt 会被夹回 212992。

### 0.4 Docker Desktop（Windows / macOS）

Docker Desktop 跑在自己的 Linux VM 里，宿主机的 `sysctl` 和容器的 `/proc` 都看不到
`net.core.*`。用仓库里的脚本在 VM 内抬（要求 WSL2 后端）：

```powershell
powershell -ExecutionPolicy Bypass -File deploy\docker-desktop-sysctl.ps1
# 期望：rmem_max=33554432 wmem_max=33554432
```

等价的手工命令：

```powershell
# docker-desktop 发行版里通常没有 sysctl 二进制，直接写 procfs 更稳：
wsl -d docker-desktop -e sh -c "printf '%s' 33554432 > /proc/sys/net/core/rmem_max"
wsl -d docker-desktop -e sh -c "printf '%s' 33554432 > /proc/sys/net/core/wmem_max"
wsl -d docker-desktop -e cat /proc/sys/net/core/rmem_max
# 有 sysctl 的镜像也可以用：wsl -d docker-desktop -e sysctl -w net.core.rmem_max=33554432 net.core.wmem_max=33554432
```

**Docker Desktop 重启后这两项会回落到 212992**，所以脚本要在每次启动 Docker Desktop
之后重跑一次（可以丢进「启动」文件夹或计划任务）。没抬之前请求 32 MiB 的
`getsockopt` 只回 212992（= 208 KiB），程序会在启动日志里以
`event=socketBufferTuned clamped=true` 警告出来。

容器里不需要（也不能）设这四个键；`somaxconn` 和 `net.ipv4.tcp_*` 照旧写在 compose 的
`sysctls` 里即可。

---

## 1. Docker Compose（推荐）

```bash
git clone https://github.com/Chenglukas/EmbyProxy.git
cd EmbyProxy

cp .env.example .env
sed -i "s|^ADMIN_TOKEN=.*|ADMIN_TOKEN=$(openssl rand -hex 32)|" .env

mkdir -p data && sudo chown -R 10001:10001 data
sudo install -m 0644 deploy/sysctl-embyproxy.conf /etc/sysctl.d/99-embyproxy.conf
sudo sysctl --system

docker compose up -d
docker compose ps          # 等 STATUS 变成 healthy
docker compose logs -f --tail=100
```

更新：

```bash
docker compose pull
docker compose up -d
```

改端口只改 `.env` 里的 `PORT`（compose 的 ports 与容器内 `PORT` 是联动的）：

```bash
sed -i 's|^PORT=.*|PORT=9000|' .env
docker compose up -d
```

停止：

```bash
docker compose down          # 保留 ./data
```

---

## 2. docker run

与 compose 等价的最小命令（把 `ADMIN_TOKEN` 换成自己的值）：

```bash
mkdir -p data && sudo chown -R 10001:10001 data

docker run -d \
  --name embyproxy \
  --restart unless-stopped \
  --init \
  --stop-signal SIGTERM \
  --stop-timeout 25 \
  -p 8787:8787 \
  --env-file .env \
  -e PORT=8787 \
  -e TZ=Asia/Shanghai \
  -v "$PWD/data:/app/data" \
  --user 10001:10001 \
  --ulimit nofile=65536:65536 \
  --sysctl net.core.somaxconn=8192 \
  --sysctl "net.ipv4.tcp_rmem=4096 87380 67108864" \
  --sysctl "net.ipv4.tcp_wmem=4096 65536 67108864" \
  --sysctl net.ipv4.tcp_mtu_probing=1 \
  --sysctl net.ipv4.tcp_slow_start_after_idle=0 \
  --read-only \
  --tmpfs /tmp:size=64m,mode=1777 \
  --security-opt no-new-privileges:true \
  --cap-drop ALL \
  --log-driver json-file \
  --log-opt max-size=10m \
  --log-opt max-file=5 \
  ghcr.io/chenglukas/embyproxy:latest
```

说明：

- `--env-file .env` 里已经有 `ADMIN_TOKEN`；直接把 Token 写在 `-e` 上会被
  `docker inspect` 原样读出来，不要那么做。
- **不要**加 `--sysctl net.core.rmem_max=...`：这类全局 netns 键在不少内核上不可写，
  加了会让 `docker run` 直接失败。它们在宿主 / Docker Desktop VM 上配（见 0.3 / 0.4）。
- 内存别卡太紧：socket 缓冲算的是内核内存（内核把 `SO_RCVBUF` 请求值翻倍后生效，
  每条连接两个 socket），预算公式是 `socket = 总内存/256`（1 GiB → 4 MiB、
  512 MiB → 2 MiB，上限 32 MiB）、`流缓冲总额 = 总内存/6`（上限 192 MB）。
  `--memory=512m` 却按 32 MiB 缓冲跑十几条流，就会被 OOMKilled。
  想单独压 socket 缓冲可用 `-e PROXY_SOCKET_BUFFER_KB=4096`。
- 想看日志：`docker logs -f --tail=100 embyproxy`。
- 传参数给程序：`docker run --rm <image> --version`（ENTRYPOINT/CMD 已分离）。

---

## 3. 裸机 systemd（不用 Docker）

```bash
sudo useradd -r -u 10001 -s /usr/sbin/nologin -d /opt/embyproxy embyproxy
sudo mkdir -p /opt/embyproxy/data
sudo tar -xzf embyproxy-linux-x64.tar.gz -C /opt/embyproxy
sudo chown -R 10001:10001 /opt/embyproxy

sudo install -m 0644 deploy/sysctl-embyproxy.conf /etc/sysctl.d/99-embyproxy.conf
sudo sysctl --system

sudo cp /opt/embyproxy/.env.example /opt/embyproxy/.env
sudo sed -i "s|^ADMIN_TOKEN=.*|ADMIN_TOKEN=$(openssl rand -hex 32)|" /opt/embyproxy/.env
sudo chown 10001:10001 /opt/embyproxy/.env
sudo chmod 600 /opt/embyproxy/.env
```

`/etc/systemd/system/embyproxy.service`：

```ini
[Unit]
Description=EmbyProxy
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=embyproxy
Group=embyproxy
WorkingDirectory=/opt/embyproxy
EnvironmentFile=/opt/embyproxy/.env
Environment=TZ=Asia/Shanghai
ExecStart=/opt/embyproxy/embyproxy
Restart=on-failure
RestartSec=3
# 每条连接要两个 socket，高并发下句柄消耗很快
LimitNOFILE=65536
# 程序收到 SIGTERM 后最多 10s 关停，留点余量
TimeoutStopSec=20
# 内存受限时按需打开（取可用内存的 ~80%）
# Environment=GOMEMLIMIT=1536MiB

# 最小权限：只需要写 /opt/embyproxy/data
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/opt/embyproxy/data
CapabilityBoundingSet=
AmbientCapabilities=

[Install]
WantedBy=multi-user.target
```

启用：

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now embyproxy
sudo systemctl status embyproxy --no-pager
sudo journalctl -u embyproxy -f
```

注意：`ProtectSystem=strict` 会让 `/opt/embyproxy` 只读，除了 `ReadWritePaths`
列出的 `data/`。程序的所有写操作（数据库、抓包日志、控制台历史、图片缓存）都在
`data/` 下，所以这样配是安全的。

---

## 4. 带宽跑不满，先查什么

按这个顺序排查，基本三分钟定位：

**① 内核缓冲有没有被夹小**

```bash
# 宿主（原生 Linux 部署）
sysctl net.core.rmem_max net.core.wmem_max
# Docker Desktop 部署：在它的 VM 里查（容器内 /proc 看不到这两项）
wsl -d docker-desktop -e cat /proc/sys/net/core/rmem_max
# 最可靠的是程序自己测出来的值（在一条临时 socket 上 getsockopt）
docker logs embyproxy 2>&1 | grep -E 'socketBufferTuned|socketBufferUnverified'
```

启动日志里 `effective` 就是内核真正接受的字节数，`requested` 是请求值。两者不等
（`clamped: true`）就说明被夹了。在容器里执行 `cat /proc/sys/net/core/rmem_max`
往往直接报 `No such file or directory` —— 那不是配置错误，是这一项在子 netns 里
根本不暴露。改宿主 / VM 上的 `/etc/sysctl.d/99-embyproxy.conf`（Docker Desktop 用
`deploy/docker-desktop-sysctl.ps1`），然后**重建容器**。

**② 实际连接上的缓冲区**

```bash
ss -tinm 'sport = :8787' | head -40
```

看 `skmem:(r<app>,rb<...>,t<app>,tb<...>)` 里的 `rb` / `tb`：

- `rb`/`tb` 在 200 KiB 上下（212992）→ 被 `rmem_max` 夹住了，回到第 ① 步；
- `rb`/`tb` 等于配置的 `requested`（默认 32 MiB，1 GiB 机器是 4 MiB）→ 缓冲已经放开，问题不在内核参数。

再看 `rcv_space` 是否明显偏小（对端窗口），以及重传计数：

```bash
nstat -az | grep -Ei 'retrans|drop|prune'
```

**③ 容器是不是被 CPU 限住了**

```bash
docker stats --no-stream embyproxy
docker exec embyproxy cat /sys/fs/cgroup/cpu.max   # cgroup v2，形如 "200000 100000"
```

`cpu.max` 第二个数是周期，第一个数是配额；`200000 100000` = 2 核。代理是
`io.Copy` 型负载，压缩（brotli/gzip）和 TLS 都会吃 CPU，配额不够时吞吐会被
CPU 卡住而不是被网络卡住。此时 `ss` 里的缓冲看着正常但速率上不去。

**④ 网卡 / qdisc 侧丢包**

```bash
tc -s qdisc show dev eth0
ethtool -S eth0 2>/dev/null | grep -Ei 'drop|error|miss'
```

**⑤ 单流 vs 多流**

单条 TCP 流的吞吐 = 窗口 / RTT。跨洲链路 RTT 200 ms、窗口 64 MiB 时理论上限
约 320 MB/s；如果链路 RTT 很大又只有单流，先确认这不是算术问题，再用多客户端
并发验证总带宽。

**⑥ 确认程序自己的缓冲设置**

```bash
docker logs embyproxy 2>&1 | grep -i socketBufferTuned
```

启动日志里会打印 `socketBufferTuned`：`requested` 是配置要的字节数（默认
33554432），`effective` 是内核在临时 socket 上实测接受的字节数，`effectiveKnown`
为 false 表示连探测都没成功（此时只能按请求值保守理解）。想临时降到 16 MiB 做
A/B：`-e PROXY_SOCKET_BUFFER_KB=16384`。
