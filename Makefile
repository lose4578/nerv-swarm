# nerv Monorepo 构建与契约验证入口
BIN_DIR ?= bin
PREFIX ?= $(HOME)/.local/bin

.PHONY: proto proto-lint proto-gen build-web build-go build install test-go test-scenarios test-web-e2e test-all typecheck-ts clean-sdk

proto: proto-lint proto-gen

proto-lint:
	buf lint

proto-gen:
	buf generate

build-web:
	pnpm --filter @nerv/web-console build

build-go:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/nervd ./cmd/nervd
	go build -o $(BIN_DIR)/nervhub ./cmd/nervhub
	go build -o $(BIN_DIR)/nervctl ./cmd/nervctl

build: build-web build-go

install: build
	@mkdir -p $(PREFIX)
	install -m 755 $(BIN_DIR)/nervd $(PREFIX)/nervd
	install -m 755 $(BIN_DIR)/nervhub $(PREFIX)/nervhub
	install -m 755 $(BIN_DIR)/nervctl $(PREFIX)/nervctl

test-go:
	go test ./...

test-scenarios:
	go test -race -count=1 -v -run '^TestScenario' ./internal/app

test-web-e2e: build
	@if [ ! -d tests/web-e2e/node_modules ]; then cd tests/web-e2e && npm install --no-audit --no-fund; fi
	cd tests/web-e2e && npx playwright test

typecheck-ts:
	pnpm --filter @nerv/sdk-ts typecheck

test-all:
	go test -race ./...
	$(MAKE) test-scenarios
	pnpm --filter @nerv/sdk-ts typecheck
	pnpm --filter @nerv/ui-core test
	pnpm --filter @nerv/web-console typecheck
	pnpm --filter @nerv/web-console test

clean-sdk:
	rm -rf sdk/go sdk/ts/src/gen

.PHONY: build-vnext test-vnext

build-vnext:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/nerv-next ./cmd/nerv-next

test-vnext:
	go test -race -count=1 ./vnext/... ./cmd/nerv-next/...
