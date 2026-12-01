.PHONY: lint test check

lint:
	golangci-lint run ./...

test:
	go test -race -count=1 -cover ./...

check: lint test
