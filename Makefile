# Makefile: developer targets for vdb-mysql-engine.
.PHONY: test lint

test:
	go test -race ./...

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...

