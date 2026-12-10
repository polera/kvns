.DEFAULT_GOAL := help

JEPSEN_COMPOSE ?= docker compose
JEPSEN_PROJECT ?= kvns-jepsen
JEPSEN := $(JEPSEN_COMPOSE) -p $(JEPSEN_PROJECT) -f jepsen/compose.yaml
JEPSEN_TIME ?= 20
JEPSEN_SEED ?= 419
JEPSEN_FLAGS := --node db1-ssh --data-host db1-data --ssh-private-key /run/jepsen/ssh/id_rsa --seed $(JEPSEN_SEED) --time-limit $(JEPSEN_TIME)

JEPSEN_CLUSTER_FLAGS := --ssh-private-key /run/jepsen/ssh/id_rsa --seed $(JEPSEN_SEED) --time-limit $(JEPSEN_TIME)
JEPSEN_CLUSTER_NODES := db1-ssh,db2-ssh,db3-ssh
JEPSEN_HA_NODES := $(JEPSEN_CLUSTER_NODES),db4-ssh,db5-ssh,db6-ssh
JEPSEN_HA_FLAGS ?=

.PHONY: jepsen-build jepsen-smoke jepsen-migration jepsen-ha jepsen-down

jepsen-build: ## Build the Jepsen database and runner images
	$(JEPSEN) build ssh-keygen
	$(JEPSEN) build runner

jepsen-smoke: jepsen-build ## Run Jepsen register, pair, and crash-recovery workloads
	$(JEPSEN) up -d db1
	$(JEPSEN) run -T --rm runner lein test
	$(JEPSEN) run -T --rm runner lein run test $(JEPSEN_FLAGS) --workload register
	$(JEPSEN) run -T --rm runner lein run test $(JEPSEN_FLAGS) --workload pair
	$(JEPSEN) run -T --rm runner lein run test $(JEPSEN_FLAGS) --workload crash-ledger --persistence sync_all

jepsen-migration: jepsen-build ## Run Jepsen online slot migration workload
	$(JEPSEN) --profile cluster up -d db1 db2 db3
	$(JEPSEN) --profile cluster run -T --rm runner lein run test $(JEPSEN_CLUSTER_FLAGS) --nodes $(JEPSEN_CLUSTER_NODES) --workload migration

jepsen-ha: jepsen-build ## Run Jepsen Raft leader-partition HA workload
	$(JEPSEN) --profile cluster --profile ha up -d db1 db2 db3 db4 db5 db6
	$(JEPSEN) --profile cluster --profile ha run -T --rm runner lein run test $(JEPSEN_CLUSTER_FLAGS) --nodes $(JEPSEN_HA_NODES) --workload ha $(JEPSEN_HA_FLAGS)

jepsen-down: ## Remove Jepsen containers, networks, and test volumes
	$(JEPSEN) --profile cluster --profile ha down --volumes --remove-orphans

.PHONY: help build release check checks audit tools test lint fmt fmt-check clean run bench benchmark benchmark-podman \
	podman-build podman-run podman-compose-up podman-compose-down podman-compose-logs \
	cluster-up cluster-down cluster-logs raft-up raft-down helm-lint \
	podman-login-ghcr podman-push-ghcr site-dev site-build site-clean

CARGO_ENV := (source "$$HOME/.cargo/env" || true) &&
PODMAN ?= podman
IMAGE ?= kvns:local
COMPOSE_FILE ?= docker-compose.yaml
CLUSTER_COMPOSE_FILE ?= docker-compose.cluster.yaml
RAFT_COMPOSE_FILE ?= docker-compose.raft.yaml
GHCR_IMAGE ?= ghcr.io/owner/repo
GHCR_USER ?= $(GITHUB_ACTOR)
TAG ?= latest
PLATFORMS ?= linux/amd64,linux/arm64
PUSH_LATEST ?= true
VERSION := $(shell grep '^version' Cargo.toml | head -1 | sed 's/.*"\(.*\)"/\1/')

help: ## Show available commands
	@grep -E '^[a-zA-Z0-9][a-zA-Z0-9_.-]*:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2}'

build: ## Build with tests
	$(CARGO_ENV) cargo build --tests

release: ## Build release binary
	$(CARGO_ENV) cargo build --release
	cp target/release/kvns .

check: ## Run cargo check
	$(CARGO_ENV) cargo check --tests

tools: ## Install required tooling (clippy, cargo-audit)
	$(CARGO_ENV) rustup component add clippy
	@$(CARGO_ENV) command -v cargo-audit >/dev/null 2>&1 || cargo install --locked cargo-audit

checks: lint audit ## Run all checks (lint + audit)

audit: tools ## Run cargo audit
	$(CARGO_ENV) cargo audit

test: ## Run tests
	$(CARGO_ENV) cargo test

lint: ## Run clippy lints
	$(CARGO_ENV) cargo clippy --all-targets -- -D warnings

fmt: ## Format source code
	$(CARGO_ENV) cargo fmt

fmt-check: ## Check formatting without modifying
	$(CARGO_ENV) cargo fmt -- --check

clean: ## Remove build artifacts
	$(CARGO_ENV) cargo clean

run: ## Run the server
	$(CARGO_ENV) cargo run

bench: ## Run Criterion microbenchmarks
	$(CARGO_ENV) cargo bench --bench hotpath

benchmark: ## Run memtier benchmark suite
	./scripts/benchmark_kvns.sh

benchmark-podman: ## Run memtier throughput and RSS churn benchmark in podman/docker
	$(PODMAN) build -f Dockerfile --build-arg CARGO_FLAGS="$(CARGO_FLAGS)" -t $(IMAGE) .
	@set -eu; \
	cname="kvns-bench-$$$$"; \
	trap '$(PODMAN) rm -f "$$cname" >/dev/null 2>&1 || true' EXIT; \
	$(PODMAN) run -d --name "$$cname" --network=host \
		-e KVNS_PORT=6480 -e KVNS_METRICS_PORT=9090 -e KVNS_DATA_DIR="" \
		-e KVNS_SHARD_COUNT=64 -e KVNS_MEMORY_LIMIT=0 $(IMAGE) >/dev/null; \
	for _ in $$(seq 1 50); do $(PODMAN) exec "$$cname" kvns --healthcheck >/dev/null 2>&1 && break; sleep 0.1; done; \
	echo "=== throughput ($(IMAGE)) ==="; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 -c 20 -t 4 -d 256 --test-time 15 --distinct-client-seed --ratio 1:0 --hide-histogram 2>&1 | awk '/^Totals/{print "  direct_set  " $$0}'; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 -c 20 -t 4 -d 256 --test-time 15 --distinct-client-seed --ratio 0:1 --hide-histogram 2>&1 | awk '/^Totals/{print "  direct_get  " $$0}'; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 --protocol redis --clients 30 --threads 4 --pipeline 30 --requests 100000 --ratio 1:0 --hide-histogram 2>&1 | awk '/^Totals/{print "  pipe_set    " $$0}'; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 --protocol redis --clients 30 --threads 4 --pipeline 30 --requests 100000 --ratio 0:1 --hide-histogram 2>&1 | awk '/^Totals/{print "  pipe_get    " $$0}'; \
	$(PODMAN) rm -f "$$cname" >/dev/null; \
	$(PODMAN) run -d --name "$$cname" --network=host \
		-e KVNS_PORT=6480 -e KVNS_METRICS_PORT=9090 -e KVNS_DATA_DIR="" \
		-e KVNS_SHARD_COUNT=64 -e KVNS_MEMORY_LIMIT=134217728 \
		-e KVNS_EVICTION_POLICY=lfu -e KVNS_EVICTION_THRESHOLD=0.9 $(IMAGE) >/dev/null; \
	for _ in $$(seq 1 50); do $(PODMAN) exec "$$cname" kvns --healthcheck >/dev/null 2>&1 && break; sleep 0.1; done; \
	echo "=== RSS under LFU churn (128 MiB limit) ==="; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 -c 20 -t 4 --test-time 20 --data-size-range=64-4096 --key-maximum=300000 --distinct-client-seed --ratio 1:0 --hide-histogram >/dev/null 2>&1; \
	echo "  after churn  VmRSS: $$($(PODMAN) exec "$$cname" awk '/VmRSS/{print $$2, $$3}' /proc/1/status)"; \
	sleep 5; \
	echo "  after 5s     VmRSS: $$($(PODMAN) exec "$$cname" awk '/VmRSS/{print $$2, $$3}' /proc/1/status)"; \
	$(PODMAN) run --rm --network=host redislabs/memtier_benchmark:latest -s 127.0.0.1 -p 6480 -c 1 -t 1 -n 1 --command="FLUSHALL" >/dev/null 2>&1; \
	sleep 5; \
	echo "  after FLUSH  VmRSS: $$($(PODMAN) exec "$$cname" awk '/VmRSS/{print $$2, $$3}' /proc/1/status)"

podman-build: ## Build container image
	$(PODMAN) build -f Dockerfile -t $(IMAGE) .

podman-run: ## Run container image
	$(PODMAN) run --rm --name kvns -p 6480:6480 -p 9090:9090 -v kvns-data:/data $(IMAGE)

podman-compose-up: ## Start services with podman compose
	$(PODMAN) compose -f $(COMPOSE_FILE) up -d --build

podman-compose-down: ## Stop services with podman compose
	$(PODMAN) compose -f $(COMPOSE_FILE) down

podman-compose-logs: ## Follow logs from podman compose
	$(PODMAN) compose -f $(COMPOSE_FILE) logs -f

cluster-up: ## Start a local 3-node cluster with podman/docker compose
	$(PODMAN) compose -f $(CLUSTER_COMPOSE_FILE) up -d --build

cluster-down: ## Stop the local 3-node cluster
	$(PODMAN) compose -f $(CLUSTER_COMPOSE_FILE) down

cluster-logs: ## Follow logs from the local 3-node cluster
	$(PODMAN) compose -f $(CLUSTER_COMPOSE_FILE) logs -f

raft-up: ## Start a local three-voter Raft shard
	$(PODMAN) compose -f $(RAFT_COMPOSE_FILE) up -d --build

raft-down: ## Stop the local Raft shard, preserving voter data
	$(PODMAN) compose -f $(RAFT_COMPOSE_FILE) down

helm-lint: ## Lint the Helm chart in standalone, cluster, and Raft modes
	helm lint charts/kvns
	helm lint charts/kvns --set mode=cluster
	helm lint charts/kvns --set mode=cluster,raft.enabled=true,raft.shards=2,raft.existingSecret=raft-auth
	helm lint charts/kvns --set mode=cluster,raft.enabled=true,raft.existingSecret=raft-auth,raft.tls.enabled=true,raft.tls.existingSecret=raft-tls

podman-login-ghcr: ## Log in to GHCR
	@test -n "$$GHCR_USER" || (echo "GHCR_USER is required" && exit 1)
	@test -n "$$GHCR_TOKEN" || (echo "GHCR_TOKEN is required" && exit 1)
	@printf '%s' "$$GHCR_TOKEN" | $(PODMAN) login ghcr.io -u "$$GHCR_USER" --password-stdin

podman-push-ghcr: ## Build and push multi-arch image to GHCR
	@test -n "$(GHCR_IMAGE)" || (echo "GHCR_IMAGE is required" && exit 1)
	@test -n "$(TAG)" || (echo "TAG is required" && exit 1)
	$(PODMAN) manifest rm "$(GHCR_IMAGE):$(TAG)" >/dev/null 2>&1 || true
	$(PODMAN) build --platform $(PLATFORMS) --manifest "$(GHCR_IMAGE):$(TAG)" -f Dockerfile .
	$(PODMAN) manifest push --all "$(GHCR_IMAGE):$(TAG)" "docker://$(GHCR_IMAGE):$(TAG)"
	@if [ "$(PUSH_LATEST)" = "true" ] && [ "$(TAG)" != "latest" ]; then \
		$(PODMAN) manifest push --all "$(GHCR_IMAGE):$(TAG)" "docker://$(GHCR_IMAGE):latest"; \
	fi

site-dev: ## Start local Hugo marketing site server
	$(MAKE) -C site dev

site-build: ## Build marketing site into site/public
	$(MAKE) -C site build

site-clean: ## Clean generated marketing site artifacts
	$(MAKE) -C site clean
