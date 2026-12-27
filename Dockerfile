# syntax=docker/dockerfile:1

# ==============================================================================
# Stage 1: 构建物理隔离的 Web Console (dist/console) 与独立 TCB (dist/tcb)
# ==============================================================================
FROM node:22-slim AS web-builder

WORKDIR /src

# 安装 pnpm（兼容仓库 pnpm-lock.yaml lockfileVersion 9.0）
RUN npm install -g --no-audit --no-fund pnpm

# 仅先复制工作区清单与锁文件以最大化依赖安装层缓存
COPY pnpm-workspace.yaml pnpm-lock.yaml ./
COPY sdk/ts/package.json sdk/ts/
COPY clients/packages/ui-core/package.json clients/packages/ui-core/
COPY clients/web-console/package.json clients/web-console/
COPY clients/app-tauri/package.json clients/app-tauri/
COPY clients/plugin-antigravity/package.json clients/plugin-antigravity/
COPY clients/plugin-claude/package.json clients/plugin-claude/
COPY clients/plugin-dsh/package.json clients/plugin-dsh/
COPY clients/plugin-pi/package.json clients/plugin-pi/

RUN pnpm install --frozen-lockfile --filter @nerv/web-console...

# 复制前端构建所需的最小源码子树并执行含 CSP/TCB 安全门禁的构建
COPY sdk/ts sdk/ts
COPY clients/packages/ui-core clients/packages/ui-core
COPY clients/web-console clients/web-console

RUN pnpm --filter @nerv/web-console build

# ==============================================================================
# Stage 2: 注入物理隔离前端产物并静态编译 nervd / nervhub / nervctl
# ==============================================================================
FROM golang:1.27-bookworm AS go-builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd cmd
COPY internal internal
COPY pkg pkg
COPY sdk/go sdk/go
COPY clients/cli-tui clients/cli-tui

# 将 Stage 1 产出的双目录物理隔离前端资源复制到 Go go:embed 目录
COPY --from=web-builder /src/clients/web-console/dist/console/ internal/gateway/webembed/console/
COPY --from=web-builder /src/clients/web-console/dist/tcb/ internal/gateway/webembed/tcb/

ARG TARGETOS=linux
ARG TARGETARCH
RUN set -eu; \
    ARCH="${TARGETARCH:-$(go env GOARCH)}"; \
    CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${ARCH}" go build -trimpath -ldflags="-s -w" -o /out/nervd ./cmd/nervd; \
    CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${ARCH}" go build -trimpath -ldflags="-s -w" -o /out/nervhub ./cmd/nervhub; \
    CGO_ENABLED=0 GOOS="${TARGETOS}" GOARCH="${ARCH}" go build -trimpath -ldflags="-s -w" -o /out/nervctl ./cmd/nervctl

# ==============================================================================
# Stage 3: 精简非 root 运行镜像（含 /healthz 健康检查）
# ==============================================================================
FROM debian:bookworm-slim AS runtime

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl git && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd --gid 10001 nerv && \
    useradd --uid 10001 --gid 10001 --home-dir /var/lib/nerv --shell /usr/sbin/nologin nerv && \
    mkdir -p /var/lib/nerv /etc/nerv && \
    chown -R nerv:nerv /var/lib/nerv /etc/nerv

COPY --from=go-builder /out/nervd /usr/local/bin/nervd
COPY --from=go-builder /out/nervhub /usr/local/bin/nervhub
COPY --from=go-builder /out/nervctl /usr/local/bin/nervctl

USER nerv
WORKDIR /var/lib/nerv

ENV NERV_DATA_DIR=/var/lib/nerv \
    NERV_HEALTH_URL=http://127.0.0.1:7420/healthz

EXPOSE 7420 7421 7422

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -fsS "${NERV_HEALTH_URL}" >/dev/null || exit 1

ENTRYPOINT ["nervd"]
CMD ["standalone", "--listen", "0.0.0.0:7420", "--data-dir", "/var/lib/nerv"]
