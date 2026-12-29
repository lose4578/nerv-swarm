# nerv-swarm 纯 Go 构建与测试入口
BIN_DIR ?= bin
PREFIX ?= $(HOME)/.local/bin

.PHONY: build build-swarm build-board install test test-arch

build: build-swarm build-board

build-swarm:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/nerv-swarm ./cmd/nerv-swarm

build-board:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/nerv-board ./cmd/nerv-board

install: build
	@mkdir -p $(PREFIX)
	install -m 755 $(BIN_DIR)/nerv-swarm $(PREFIX)/nerv-swarm
	install -m 755 $(BIN_DIR)/nerv-board $(PREFIX)/nerv-board

test:
	go test -race -count=1 ./...

test-arch:
	go test -v ./internal/archtest/...
