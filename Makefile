.PHONY: build lint test web-check check

build:
	go build -o bin/miniacp ./cmd/miniacp

lint:
	golangci-lint run ./...

test:
	go test -race -count=1 -cover ./...

web-check:
	pnpm --dir web typecheck
	pnpm --dir web lint
	pnpm --dir web test
	pnpm --dir web build

check: lint test web-check
