.PHONY: all build build-client build-mocks3 test vet race fmt clean bench live

GO ?= go

all: vet test build

build:
	$(GO) build -trimpath -ldflags="-s -w" -o relay ./cmd/relay

build-client:
	$(GO) build -trimpath -ldflags="-s -w" -o onyx-client ./cmd/onyx-client

build-mocks3:
	$(GO) build -o tests/mocks3/mocks3 ./tests/mocks3

run:
	$(GO) run ./cmd/relay

test:
	$(GO) test ./...

race:
	$(GO) test -race -count=1 ./...

vet:
	$(GO) vet ./...

fmt:
	$(GO) fmt ./...

# Benchmark de perfiles contra el mock S3 (mock RTT 300 ms por defecto).
bench:
	$(GO) build -o /tmp/onyx-bench/relay ./cmd/relay
	$(GO) build -o /tmp/onyx-bench/onyx-client ./cmd/onyx-client
	$(GO) build -o /tmp/onyx-bench/mocks3 ./tests/mocks3
	python3 tests/bench.py --skip-build

# Test end-to-end contra el bucket REAL (requiere .env con el secreto).
live:
	bash tests/live_test.sh

clean:
	rm -f relay onyx-client tests/mocks3/mocks3
	$(GO) clean -testcache
