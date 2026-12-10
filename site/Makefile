.DEFAULT_GOAL := help

HUGO ?= hugo
PODMAN ?= podman
IMAGE ?= kvns-site:local
PORT ?= 1313

.PHONY: help dev build clean podman-build podman-run compose-up compose-down

help: ## Show available site commands
	@grep -E '^[a-zA-Z0-9][a-zA-Z0-9_.-]*:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

dev: ## Start local Hugo development server
	$(HUGO) server -D --port $(PORT) --bind 0.0.0.0

build: ## Build minified static site into site/public
	$(HUGO) --minify

clean: ## Remove generated Hugo output
	rm -rf public resources .hugo_build.lock

podman-build: ## Build site container image
	$(PODMAN) build -f Dockerfile -t $(IMAGE) .

podman-run: ## Run site container image on port 8080
	$(PODMAN) run --rm --name kvns-site -p 8080:80 $(IMAGE)

compose-up: ## Start containerized site with podman compose
	$(PODMAN) compose -f docker-compose.yaml up -d --build

compose-down: ## Stop containerized site
	$(PODMAN) compose -f docker-compose.yaml down
