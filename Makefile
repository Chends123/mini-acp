.PHONY: build lint test check

build:
	go build -o bin/miniacp ./cmd/miniacp

lint:
	golangci-lint run ./...

test:
	go test -race -count=1 -cover ./...

check: lint test
