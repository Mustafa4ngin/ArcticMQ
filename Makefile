BINARY := arcticmq
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo "0.3.0")
BUILD_TIME := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
LDFLAGS := -X main.Version=$(VERSION) -X main.BuildTime=$(BUILD_TIME) -X main.GitCommit=$(GIT_COMMIT)
GO := go
GOFLAGS := -trimpath
PACKAGES := ./...

.PHONY: all build test bench lint clean fmt vet race cover install docker help

all: fmt vet test build

build: ## Build the binary
	$(GO) build $(GOFLAGS) -ldflags "$(LDFLAGS)" -o bin/$(BINARY) ./cmd/arcticmq

build-static: ## Build static binary (CGO disabled)
	CGO_ENABLED=0 $(GO) build $(GOFLAGS) -ldflags "$(LDFLAGS) -s -w" -o bin/$(BINARY) ./cmd/arcticmq

install: ## Install the binary
	$(GO) install $(GOFLAGS) -ldflags "$(LDFLAGS)" ./cmd/arcticmq

test: ## Run all tests
	$(GO) test $(PACKAGES) -count=1

test-short: ## Run tests (skip long-running)
	$(GO) test $(PACKAGES) -short -count=1

race: ## Run tests with race detector
	$(GO) test $(PACKAGES) -race -count=1

bench: ## Run benchmarks
	$(GO) test -bench=. -benchmem -run=^$$ ./tests/ ./pkg/...

cover: ## Generate test coverage report
	$(GO) test $(PACKAGES) -coverprofile=coverage.out -covermode=atomic
	$(GO) tool cover -func=coverage.out
	@echo "HTML report: go tool cover -html=coverage.out"

fmt: ## Format all source files
	$(GO) fmt $(PACKAGES)

vet: ## Run go vet
	$(GO) vet $(PACKAGES)

lint: vet ## Run linters (alias for vet without external tools)

clean: ## Remove build artifacts
	rm -rf bin/ coverage.out

docker: ## Build Docker image
	docker build -t arcticmq:$(VERSION) -f environment/Dockerfile .

loc: ## Count lines of code
	@find . -name '*.go' ! -path './.git/*' | xargs wc -l | tail -1

count-tests: ## Count test functions
	@grep -r "func Test" --include="*.go" | wc -l

check: fmt vet test ## Full pre-commit check

release: clean build-static ## Build release binary
	@echo "Built bin/$(BINARY) ($(VERSION))"

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'