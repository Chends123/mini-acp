MINIACP_PORT ?= 18080
BASE_URL ?= http://127.0.0.1:$(MINIACP_PORT)
GCP_PROJECT ?= project-2caf212c-849b-4b92-a78
GKE_ZONE ?= asia-east1-b
GKE_CLUSTER ?= miniacp-gke

.PHONY: build lint test web-check check up down demo-cordon demo-failover demo-recover e2e gke-down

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

up:
	MINIACP_PORT="$(MINIACP_PORT)" docker compose up -d --build --wait

down:
	docker compose down -v --remove-orphans

demo-cordon:
	@command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 1; }
	@command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 1; }
	@base_url="$(BASE_URL)"; base_url="$${base_url%/}"; \
	curl -fsS -X PATCH "$${base_url}/api/v1/admin/nodes/node-a/state" \
		-H 'Content-Type: application/json' \
		-d '{"state":"CORDONED"}' && printf '\n' && \
	curl -fsS "$${base_url}/api/v1/nodes" | python3 -c 'import json,sys; [print("%-14s state=%-8s free=%d/%d" % (n["node_id"], n["state"], n["free_gpus"], n["total_gpus"])) for n in json.load(sys.stdin)["items"]]'

demo-failover:
	@command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 1; }
	@command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 1; }
	@base_url="$(BASE_URL)"; base_url="$${base_url%/}"; \
	curl -fsS -X PATCH "$${base_url}/api/v1/admin/nodes/node-a/state" \
		-H 'Content-Type: application/json' \
		-d '{"state":"DOWN"}' && printf '\n' && \
	curl -fsS "$${base_url}/api/v1/nodes" | python3 -c 'import json,sys; [print("%-14s state=%-8s free=%d/%d" % (n["node_id"], n["state"], n["free_gpus"], n["total_gpus"])) for n in json.load(sys.stdin)["items"]]'

demo-recover:
	@command -v curl >/dev/null 2>&1 || { echo "curl is required" >&2; exit 1; }
	@command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 1; }
	@base_url="$(BASE_URL)"; base_url="$${base_url%/}"; \
	curl -fsS -X PATCH "$${base_url}/api/v1/admin/nodes/node-a/state" \
		-H 'Content-Type: application/json' \
		-d '{"state":"READY"}' && printf '\n' && \
	curl -fsS "$${base_url}/api/v1/nodes" | python3 -c 'import json,sys; [print("%-14s state=%-8s free=%d/%d" % (n["node_id"], n["state"], n["free_gpus"], n["total_gpus"])) for n in json.load(sys.stdin)["items"]]'

e2e:
	MINIACP_PORT="$(MINIACP_PORT)" BASE_URL="$(BASE_URL)" ./scripts/e2e-compose.sh

gke-down:
	gcloud container clusters delete "$(GKE_CLUSTER)" \
		--project="$(GCP_PROJECT)" \
		--zone="$(GKE_ZONE)" \
		--quiet
