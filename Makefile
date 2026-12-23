.PHONY: build test lint vuln

build:
	go build .

test:
	go vet ./...
	go test -race -count=1 ./...

lint:
	go mod tidy -diff
	golangci-lint run ./...

vuln:
	go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
