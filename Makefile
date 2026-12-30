GO ?= go
COVER_MIN ?= 95
COUNT ?= 10
MODULES := . integration
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test cover check vuln bench integration

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

# The SQL store is tested in the integration module, which brings the SQLite
# and PostgreSQL drivers, so coverage of the root package merges both runs.
cover: ## Verify coverage of the root package with randomized race tests
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	$(GO) test -race -shuffle=on -count=1 -coverpkg=. -coverprofile="$$tmp/root" ./...; \
	(cd integration && $(GO) test -race -shuffle=on -count=1 -coverpkg=github.com/luminyra/tide -coverprofile="$$tmp/sql" ./...); \
	awk 'NR == 1 { print; next } FNR == 1 { next } { k = $$1 " " $$2; if (!(k in c)) o[++n] = k; c[k] += $$3 } \
		END { for (i = 1; i <= n; i++) print o[i], c[o[i]] }' "$$tmp/root" "$$tmp/sql" > "$$tmp/all"; \
	$(GO) tool cover -func="$$tmp/all" > "$$tmp/report"; \
	awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"

integration: ## Run the SQL suites against a disposable PostgreSQL 18.7 container
	./scripts/integration.sh

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)


check: fmt-check tidy vet fix cover ## Run the repository checks

bench: ## Benchmark the library
	$(GO) test -run='^$$' -bench=. -benchmem -count=$(COUNT) .
