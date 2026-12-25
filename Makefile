# nerv Monorepo 构建与契约验证入口
.PHONY: proto proto-lint proto-gen test-go typecheck-ts clean-sdk

proto: proto-lint proto-gen

proto-lint:
	buf lint

proto-gen:
	buf generate

test-go:
	go test ./...

typecheck-ts:
	pnpm --filter @nerv/sdk-ts typecheck

clean-sdk:
	rm -rf sdk/go sdk/ts/src/gen
