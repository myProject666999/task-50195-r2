.PHONY: fmt test race vet offline-test

fmt:
	gofmt -w *.go

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

offline-test:
	GOTOOLCHAIN=local GOPROXY=off go test -count=1 ./...
