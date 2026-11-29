.PHONY: dev dev-build dev-down dev-shell dev-ports build build-local build-linux build-linux-amd64 package-deb test test-unit test-integration coverage fmt fmt-staged lint lint-staged hooks clean docs docs-serve

# Mount the shared Git metadata at its host path so Git works inside linked worktrees.
GIT_COMMON_DIR ?= $(shell cd "$$(git rev-parse --git-common-dir)" && pwd -P)
export GIT_COMMON_DIR

# Version info from git
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
ARCH    ?= amd64

LDFLAGS := -X github.com/hieutdo/policyfs/internal/cli.Version=$(VERSION) \
           -X github.com/hieutdo/policyfs/internal/cli.Commit=$(COMMIT) \
           -X github.com/hieutdo/policyfs/internal/cli.BuildDate=$(DATE)

DCD ?= docker compose -f docker-compose.dev.yaml
DCD_EXEC ?= $(DCD) exec dev
DCD_EXEC_T ?= $(DCD) exec -T dev

dev: dev-build dev-up

dev-build:
	$(DCD) build

dev-up:
	$(DCD) up -d

dev-down:
	$(DCD) down

dev-fresh:
	$(DCD) down -v
	$(MAKE) dev

dev-logs:
	$(DCD) logs

dev-shell:
	$(DCD_EXEC) bash

dev-ports:
	@printf 'Delve code: '; $(DCD) port dev 40000
	@printf 'Delve unit tests: '; $(DCD) port dev 40010
	@printf 'Delve integration tests: '; $(DCD) port dev 40020
	@printf 'MkDocs: '; $(DCD) port dev 8000

dev-watch:
	$(DCD_EXEC) /go/bin/air -c /workspace/.air.toml

dev-dlv:
	$(DCD_EXEC) bash /workspace/scripts/dlv.sh code

dev-dlv-test:
	$(DCD_EXEC) bash /workspace/scripts/dlv.sh unit

dev-dlv-test-integration:
	$(DCD_EXEC) bash /workspace/scripts/dlv.sh integration

dev-dlv-stop:
	$(DCD_EXEC) pkill -f '/go/bin/dlv' || true

test-unit:
	$(DCD_EXEC) go test -v ./...

test-integration:
	$(DCD_EXEC) go test -v -tags=integration ./tests/integration/...

coverage:
	$(DCD_EXEC_T) bash /workspace/scripts/coverage.sh

build:
	$(DCD_EXEC) go build -ldflags "$(LDFLAGS)" -o bin/pfs ./cmd/pfs

build-local:
	go build -ldflags "$(LDFLAGS)" -o bin/pfs ./cmd/pfs

build-linux-amd64:
	$(MAKE) build-linux ARCH=amd64

build-linux:
	LDFLAGS="$(LDFLAGS)" GOARCH="$(ARCH)" \
	DOCKER_DEFAULT_PLATFORM=linux/$(ARCH) \
	$(DCD) run --rm --no-deps -e LDFLAGS -e GOARCH \
		dev bash -lc 'GOOS=linux CGO_ENABLED=1 /usr/local/go/bin/go build -ldflags "$${LDFLAGS}" -o bin/pfs ./cmd/pfs'

package-deb: build-linux
	VERSION="$(VERSION)" ARCH="$(ARCH)" \
	DOCKER_DEFAULT_PLATFORM=linux/$(ARCH) \
	$(DCD) run --rm --no-deps -e VERSION -e ARCH \
		dev bash /workspace/scripts/package_deb.sh

fmt:
	$(DCD_EXEC_T) bash /workspace/scripts/fmt.sh all

fmt-staged:
	$(DCD_EXEC_T) bash /workspace/scripts/fmt.sh staged

lint:
	$(DCD_EXEC_T) bash /workspace/scripts/lint.sh all

lint-staged:
	$(DCD_EXEC_T) bash /workspace/scripts/lint.sh staged

docs:
	$(DCD_EXEC_T) bash -lc 'python3 -m venv /workspace/tmp/venv-docs && /workspace/tmp/venv-docs/bin/pip install -r docs/requirements.txt >/dev/null && PYTHON_BIN=/workspace/tmp/venv-docs/bin/python bash scripts/build_docs.sh'

docs-serve: docs
	$(DCD_EXEC) bash -lc 'python3 -m venv /workspace/tmp/venv-docs && /workspace/tmp/venv-docs/bin/pip install -r docs/requirements.txt >/dev/null && /workspace/tmp/venv-docs/bin/mkdocs serve -f mkdocs.yml -a 0.0.0.0:8000'

hooks:
	@git config core.hooksPath .githooks
	@chmod +x .githooks/pre-commit
	@chmod +x scripts/fmt.sh scripts/lint.sh scripts/coverage.sh
