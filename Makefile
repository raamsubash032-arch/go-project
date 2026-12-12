.PHONY: test race bench cover fmt vet

test:            ## run unit tests
	go test ./...

race:            ## run tests with the race detector (do this daily)
	go test -race -count=1 ./...

bench:           ## run benchmarks with memory stats
	go test -run=^$$ -bench=. -benchmem ./internal/log/

cover:           ## coverage report -> coverage.html
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

fmt:
	gofmt -w .

vet:
	go vet ./...
