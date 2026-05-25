# ═══════════════════════════════════════════════════════════════════════════════
#  NexusPlatform — Makefile
#  Distributed Commerce Platform · 1M+ orders/day
# ═══════════════════════════════════════════════════════════════════════════════

SHELL       := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help

SERVICES    := api-gateway order-service inventory-service payment-service
TS_SERVICES := notification-service
ALL_SERVICES := $(SERVICES) $(TS_SERVICES)
IMAGE_TAG   ?= $(shell git rev-parse --short HEAD)
REGISTRY    ?= ghcr.io/nexus-platform

# Colours
CYAN  := \033[36m
RESET := \033[0m
BOLD  := \033[1m

## ─── Help ────────────────────────────────────────────────────────────────────
help: ## Show this help
	@echo ""
	@echo "$(BOLD)NexusPlatform — Distributed Commerce Platform$(RESET)"
	@echo "────────────────────────────────────────────────────────────"
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*?##/ { printf "  $(CYAN)%-30s$(RESET) %s\n", $$1, $$2 }' $(MAKEFILE_LIST)
	@echo ""

## ─── Local Development Stack ─────────────────────────────────────────────────
stack-up: ## Start full local stack (Kafka, Redis, Postgres, Jaeger, Grafana + all services)
	docker compose up -d --build
	@echo "✓ Stack started. Waiting for health checks..."
	@sleep 5
	@$(MAKE) stack-status

stack-down: ## Stop all containers and remove volumes
	docker compose down -v

stack-restart: ## Restart all containers
	docker compose restart

stack-status: ## Show health status of all containers
	@docker compose ps

stack-logs: ## Tail logs for all services (Ctrl+C to stop)
	docker compose logs -f $(ALL_SERVICES)

stack-infra: ## Start only infrastructure (Kafka, Redis, Postgres, Jaeger) — no app services
	docker compose up -d zookeeper kafka kafka-init postgres-orders postgres-inventory postgres-payments redis jaeger prometheus grafana otel-collector

## ─── Build ───────────────────────────────────────────────────────────────────
build: build-go build-ts ## Build all services

build-go: ## Build all Go services
	@for svc in $(SERVICES); do \
		echo "Building $$svc..."; \
		cd services/$$svc && CGO_ENABLED=0 go build -ldflags="-s -w -X main.version=$(IMAGE_TAG)" -o /tmp/nexus-$$svc ./cmd/server && cd ../..; \
		echo "✓ $$svc built"; \
	done

build-ts: ## Build TypeScript notification service
	cd services/notification-service && npm ci && npm run build

docker-build: ## Build all Docker images
	@for svc in $(ALL_SERVICES); do \
		echo "Building Docker image for $$svc..."; \
		docker build -t $(REGISTRY)/$$svc:$(IMAGE_TAG) services/$$svc; \
		echo "✓ $(REGISTRY)/$$svc:$(IMAGE_TAG)"; \
	done

docker-push: docker-build ## Build and push all images to registry
	@for svc in $(ALL_SERVICES); do \
		docker push $(REGISTRY)/$$svc:$(IMAGE_TAG); \
	done

## ─── Testing ─────────────────────────────────────────────────────────────────
test: test-go test-ts ## Run all tests

test-go: ## Run Go unit tests across all services
	@for svc in $(SERVICES); do \
		echo "Testing $$svc..."; \
		cd services/$$svc && go test -race -count=1 ./... && cd ../..; \
	done

test-go-coverage: ## Run Go tests with coverage report
	@for svc in $(SERVICES); do \
		cd services/$$svc && \
		go test -race -coverprofile=coverage.out -covermode=atomic ./... && \
		go tool cover -html=coverage.out -o coverage.html && \
		cd ../..; \
	done
	@echo "✓ Coverage reports in services/<name>/coverage.html"

test-ts: ## Run TypeScript tests
	cd services/notification-service && npm test

test-integration: stack-infra ## Run integration tests (requires infra running)
	@echo "Running integration tests..."
	@cd services/order-service && go test -v -tags=integration -run TestIntegration ./...

test-load: ## Run k6 load test against local stack
	@which k6 > /dev/null || (echo "Install k6: https://k6.io/docs/get-started/installation/" && exit 1)
	k6 run tests/load/order-placement.js

## ─── Linting & Formatting ────────────────────────────────────────────────────
lint: lint-go lint-ts ## Lint all services

lint-go: ## Lint all Go services with golangci-lint
	@for svc in $(SERVICES); do \
		echo "Linting $$svc..."; \
		cd services/$$svc && golangci-lint run --timeout=3m && cd ../..; \
	done

lint-ts: ## Lint TypeScript services
	cd services/notification-service && npm run lint

fmt: ## Format all Go and TypeScript code
	@for svc in $(SERVICES); do \
		cd services/$$svc && gofmt -w . && cd ../..; \
	done
	cd services/notification-service && npm run format

## ─── Kubernetes ──────────────────────────────────────────────────────────────
k8s-apply: ## Apply all Kubernetes manifests to current context
	kubectl apply -f infrastructure/kubernetes/base/
	kubectl apply -f infrastructure/kubernetes/api-gateway/
	kubectl apply -f infrastructure/kubernetes/order-service/
	kubectl apply -f infrastructure/kubernetes/inventory-service/
	kubectl apply -f infrastructure/kubernetes/payment-service/
	kubectl apply -f infrastructure/kubernetes/notification-service/
	kubectl apply -f infrastructure/kubernetes/istio/
	kubectl apply -f infrastructure/kubernetes/monitoring/

k8s-delete: ## Remove all resources from Kubernetes
	kubectl delete namespace nexus --ignore-not-found

k8s-status: ## Show status of all nexus pods
	kubectl get pods,svc,hpa,pdb -n nexus

k8s-logs: ## Tail logs of a specific service (usage: make k8s-logs SVC=order-service)
	kubectl logs -n nexus -l app=$(SVC) -f --tail=100

k8s-port-forward: ## Port-forward api-gateway to localhost:8080
	kubectl port-forward -n nexus svc/api-gateway 8080:8080

k8s-rollout-status: ## Check rollout status for all deployments
	@for svc in $(ALL_SERVICES); do \
		kubectl rollout status deployment/$$svc -n nexus --timeout=120s; \
	done

## ─── Helm ────────────────────────────────────────────────────────────────────
helm-lint: ## Lint the Helm chart
	helm lint infrastructure/helm/nexus-platform/

helm-template: ## Render Helm templates (dry run)
	helm template nexus-platform infrastructure/helm/nexus-platform/ \
		--values infrastructure/helm/nexus-platform/values-staging.yaml

helm-deploy-staging: ## Deploy to staging via Helm
	@for svc in $(ALL_SERVICES); do \
		helm upgrade --install $$svc infrastructure/helm/nexus-platform/ \
			--namespace nexus --create-namespace \
			--set service.name=$$svc \
			--set image.tag=$(IMAGE_TAG) \
			--values infrastructure/helm/nexus-platform/values-staging.yaml \
			--wait --timeout=5m; \
	done

## ─── Terraform ───────────────────────────────────────────────────────────────
tf-init: ## Init Terraform
	cd infrastructure/terraform && terraform init

tf-plan-staging: ## Plan Terraform for staging
	cd infrastructure/terraform && terraform plan -var-file=environments/staging/terraform.tfvars

tf-apply-staging: ## Apply Terraform for staging (requires approval)
	cd infrastructure/terraform && terraform apply -var-file=environments/staging/terraform.tfvars

tf-plan-prod: ## Plan Terraform for production
	cd infrastructure/terraform && terraform plan -var-file=environments/production/terraform.tfvars

tf-fmt: ## Format Terraform files
	cd infrastructure/terraform && terraform fmt -recursive

tf-validate: ## Validate Terraform
	cd infrastructure/terraform && terraform validate

## ─── Database ────────────────────────────────────────────────────────────────
db-migrate: ## Run database migrations for all services
	@echo "Running migrations..."
	@cd services/order-service && go run ./cmd/migrate up
	@cd services/inventory-service && go run ./cmd/migrate up
	@cd services/payment-service && go run ./cmd/migrate up
	@echo "✓ All migrations applied"

db-seed: ## Seed databases with test data
	@cd services/inventory-service && go run ./cmd/seed

## ─── Observability ───────────────────────────────────────────────────────────
open-grafana: ## Open Grafana dashboard in browser
	@open http://localhost:3000 || xdg-open http://localhost:3000

open-jaeger: ## Open Jaeger tracing UI in browser
	@open http://localhost:16686 || xdg-open http://localhost:16686

open-kafka: ## Open Kafka UI in browser
	@open http://localhost:8090 || xdg-open http://localhost:8090

## ─── Utilities ───────────────────────────────────────────────────────────────
deps-go: ## Download and tidy Go dependencies
	@for svc in $(SERVICES); do \
		cd services/$$svc && go mod download && go mod tidy && cd ../..; \
	done

deps-ts: ## Install TypeScript dependencies
	cd services/notification-service && npm ci

clean: ## Remove build artifacts and temp files
	@for svc in $(SERVICES); do \
		rm -f /tmp/nexus-$$svc; \
	done
	@find . -name "coverage.out" -delete
	@find . -name "coverage.html" -delete

version: ## Print current git version tag
	@echo $(IMAGE_TAG)

check-tools: ## Verify all required tools are installed
	@echo "Checking required tools..."
	@which go      && go version      || echo "✗ Go not found"
	@which docker  && docker version  || echo "✗ Docker not found"
	@which kubectl && kubectl version || echo "✗ kubectl not found"
	@which helm    && helm version    || echo "✗ Helm not found"
	@which terraform && terraform version || echo "✗ Terraform not found"
	@which k6      && k6 version      || echo "  k6 not found (optional — for load tests)"
	@echo "✓ Tool check complete"
