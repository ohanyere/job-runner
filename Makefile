export GOMAXPROCS := 2
export GOFLAGS := -p=2
.PHONY: build fmt test lint bench e2e run smoke
build:
	go build -o job-runner .
fmt:
	gofmt -w *.go
test:
	go test -race -parallel=1 -count=1 -v ./...
lint:
	go vet -tags integration ./...
	golangci-lint run --build-tags integration
bench e2e:
	bash fixture.sh $@
run smoke: build
	bash fixture.sh $@
