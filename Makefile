.PHONY: build test test-race vet clean

build:
	CGO_ENABLED=0 go build -o lintel .

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

clean:
	rm -f lintel coverage.out

