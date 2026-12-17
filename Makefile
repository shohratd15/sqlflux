.PHONY: test race bench vet lint check-deps ci

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./...

vet:
	go vet ./...

lint:
	golangci-lint run

check-deps:
	@deps=$$(go list -m all | tail -n +2); \
	if [ -n "$$deps" ]; then \
		echo "ERROR: root go.mod must have zero external dependencies, found:"; \
		echo "$$deps"; \
		exit 1; \
	fi
	@echo "OK: zero external dependencies in root module"

ci: check-deps vet race bench
