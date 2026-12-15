.PHONY: build run mock sim sim-chaos sim-load test test-race bench vet clean

build:
	CGO_ENABLED=0 go build -o lintel ./cmd/lintel
	CGO_ENABLED=0 go build -o mock-upstream ./cmd/mock-upstream
	CGO_ENABLED=0 go build -o simulator ./cmd/simulator

run:
	go run ./cmd/lintel -config config.yaml

mock:
	go run ./cmd/mock-upstream

sim:
	go run ./cmd/simulator -mode sim

sim-chaos:
	go run ./cmd/simulator -mode chaos

sim-load:
	go run ./cmd/simulator -mode load -workers 32

test:
	go test ./...

test-race:
	go test -race ./...

bench:
	go test -bench=. -benchmem -run='^$$' ./internal/ratelimit/... ./internal/circuitbreaker/... ./internal/observability/...

vet:
	go vet ./...

clean:
	rm -f lintel mock-upstream simulator coverage.out
