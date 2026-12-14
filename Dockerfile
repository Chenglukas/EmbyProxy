# syntax=docker/dockerfile:1

# =============================================================================
# 构建阶段
#
#   CGO_ENABLED=0 + modernc.org/sqlite（纯 Go 实现）=> 产物是完全静态的
#   linux 二进制，不依赖目标机的 libc，运行阶段用哪个基础镜像都不会缺库。
#
#   buildx 会自动注入 TARGETOS / TARGETARCH，构建阶段跑在 BUILDPLATFORM 上
#   （原生架构），只做交叉编译，因此在 amd64 主机上出 arm64 镜像不需要模拟。
#   普通 `docker build` 没有 buildx 变量时会回退到 builder 自身平台（linux +
#   原生架构），同样可用。
# =============================================================================
FROM --platform=$BUILDPLATFORM golang:1.26.4-alpine AS build

WORKDIR /src

# TARGETARCH 刻意不给默认值：留空时 Go 使用构建机原生架构，避免在 arm64
# 主机上被强行编成 amd64 而在运行时 exec format error。TARGETOS 默认 linux
# 是安全的，构建镜像本身就跑在 linux 上。
ARG TARGETOS=linux
ARG TARGETARCH=
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILT_AT=unknown

ENV CGO_ENABLED=0 \
    GOOS=${TARGETOS} \
    GOARCH=${TARGETARCH}

# 依赖层：只有 go.mod / go.sum 变化时才失效，日常改代码不会重下模块。
COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

# -tags netgo,osusergo : 纯 Go 的 DNS 解析与用户/组查询，运行期不碰 libc/NSS，
#                        静态二进制换到任何基础镜像都不会解析失败。
# -trimpath             : 去掉构建机绝对路径，产物可复现。
# -buildvcs=false       : 不把 .git 状态写进二进制（构建上下文里本来也没有）。
# -s -w                 : 去符号表/调试信息，镜像更小。
RUN go build -trimpath -buildvcs=false -tags netgo,osusergo \
    -ldflags="-s -w \
      -X embyproxy/internal/buildinfo.Version=${VERSION} \
      -X embyproxy/internal/buildinfo.Commit=${COMMIT} \
      -X embyproxy/internal/buildinfo.BuiltAt=${BUILT_AT}" \
    -o /out/embyproxy ./cmd/embyproxy

# =============================================================================
# 运行阶段
# =============================================================================
FROM alpine:3.23

# 运行阶段要重新声明构建参数，否则 LABEL 里取不到值。
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILT_AT=unknown

LABEL org.opencontainers.image.title="EmbyProxy" \
      org.opencontainers.image.description="Emby reverse proxy with node routing, admin panel and SQLite storage (AI 二创版, upstream hkfires/EmbyProxy)" \
      org.opencontainers.image.source="https://github.com/Chenglukas/EmbyProxy" \
      org.opencontainers.image.url="https://github.com/Chenglukas/EmbyProxy" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILT_AT}" \
      org.opencontainers.image.licenses="MIT"

# ca-certificates：访问上游 Emby / Telegram 的 TLS 校验。
# tzdata：TZ 与保号提醒的本地时间计算。
# 固定 uid/gid 10001：宿主机 bind mount 的属主只要对齐这个数字即可，
# 不依赖用户名，换基础镜像也不会变。
RUN apk add --no-cache ca-certificates tzdata \
 && addgroup -g 10001 -S embyproxy \
 && adduser -u 10001 -S -D -H -G embyproxy -h /app -s /sbin/nologin embyproxy \
 && mkdir -p /app/data \
 && chown -R 10001:10001 /app

WORKDIR /app

COPY --from=build --chown=10001:10001 /out/embyproxy /app/embyproxy

# DB_PATH 显式指到卷内，避免依赖进程 cwd；PORT 与 compose 的端口映射联动。
# GOMEMLIMIT 故意留空（Go 运行时不解析空串，等于未设置），由部署侧按容器
# 内存上限覆盖，例如 GOMEMLIMIT=1536MiB。
# GOTRACEBACK=crash：panic 时发 SIGABRT 而不是安静退出，配合宿主机的
# core_pattern 能留下栈；没有配 core dump 时只是退出码不同，无副作用。
ENV TZ=Asia/Shanghai \
    PORT=8787 \
    DB_PATH=/app/data/proxy.db \
    GOMEMLIMIT= \
    GOTRACEBACK=crash

EXPOSE 8787

# main.go 用 signal.NotifyContext 监听 SIGTERM，并给 http.Server.Shutdown
# 10 秒宽限；compose 的 stop_grace_period 要比它长。
STOPSIGNAL SIGTERM

# 健康检查打真实路由：GET /admin 不需要鉴权即返回 200（内嵌管理页）。
# - ADMIN_TOKEN 配置非法时该路由返回 500，心跳判失败 —— 这是刻意的，
#   进程在跑但部署是坏的，应当显示 unhealthy。
# - 更轻的替代是 GET /favicon.ico（204，无 body、不碰数据库），需要时改这里。
# - alpine 自带 busybox wget，不需要额外装 curl。
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD wget -q -O /dev/null "http://127.0.0.1:${PORT:-8787}/admin" || exit 1

USER 10001:10001

# ENTRYPOINT / CMD 分离：`docker run <image> --version` 之类能直接透传参数，
# `docker run <image>` 也能正常起服务。
ENTRYPOINT ["/app/embyproxy"]
CMD []
