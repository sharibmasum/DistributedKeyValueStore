.PHONY: test race lint chaos bench dash clean

SEED ?= 1
CHAOS_ITERS ?= 10

test:
	go test ./...

race:
	go test -race -count=1 ./...

lint:
	go vet ./...

chaos:
	go test -race -count=1 -v ./test/chaos/... ./test/linearizability/... -seed=$(SEED)

bench:
	go run ./cmd/kvbench

dash:
	go run ./cmd/kvdash

clean:
	rm -rf bin/ artifacts/ coverage.out
