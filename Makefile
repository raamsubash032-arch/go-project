.PHONY: build run proto test race bench cover fmt vet

build:           ## build the mq binary into bin/
	go build -o bin/mq ./cmd/mq

run: build       ## start a local server on :9092 (data in ./data)
	./bin/mq serve --addr :9092 --dir ./data

proto:           ## regenerate Go code from api/v1/broker.proto (needs protoc + plugins)
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       api/v1/broker.proto

test:            ## run unit tests
	go test ./...

race:            ## run tests with the race detector (do this daily)
	go test -race -count=1 ./...

bench:           ## run benchmarks with memory stats
	go test -run=^$$ -bench=. -benchmem ./...

cover:           ## coverage report -> coverage.html
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

fmt:
	gofmt -w .

vet:
	go vet ./...
