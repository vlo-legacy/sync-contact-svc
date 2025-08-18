include .envrc

.PHONY: test
test:
	@go test -v ./...

.PHONY: run
run: 
	@go run ./cmd/api

.PHONY: build
build:
	@go build -o bin/api ./cmd/api

.PHONY: clean
clean:
	@rm -rf bin/

.PHONY: tidy
tidy:
	@go mod tidy

