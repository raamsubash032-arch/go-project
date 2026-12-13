.PHONY: build run proto test race stress bench cover fmt vet

build:           ## build the mq binary into bin/
	go build -o bin/mq ./cmd/mq

run: build       ## start a local server on :9092 (data in ./data)
	./bin/mq serve --addr :9092 --dir ./data

proto:           ## regenerate Go code from the .proto files (needs protoc + plugins)
	protoc --go_out=. --go_opt=paths=source_relative \
	       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	       api/v1/broker.proto internal/cluster/raftpb/raft.proto

test:            ## run unit tests
	go test ./...

race:            ## run tests with the race detector (do this daily)
	go test -race -count=1 ./...

stress:          ## run the Raft suite 160 times across 8 parallel processes (~10 min)
	go test -c -o bin/raft.test ./internal/raft/
	cd internal/raft && for i in 1 2 3 4 5 6 7 8; do \
		../../bin/raft.test -test.count=20 > ../../bin/stress-$$i.log 2>&1 & \
	done; wait
	@if grep -l -E "FAIL|VIOLATED" bin/stress-*.log; then echo "stress: FAILURES (see logs above)"; exit 1; \
	else echo "stress: 8 x 20 runs passed"; fi

stress-cluster:  ## run the cluster suite 80 times (4 x 20, race detector) (~5 min)
	go test -race -c -o bin/cluster.test ./internal/cluster/
	for i in 1 2 3 4; do \
		./bin/cluster.test -test.count=20 > bin/cstress-$$i.log 2>&1 & \
	done; wait
	@if grep -l -E "FAIL|DATA RACE|panic" bin/cstress-*.log; then echo "stress-cluster: FAILURES (see logs above)"; exit 1; \
	else echo "stress-cluster: 4 x 20 runs passed"; fi

docker-up:       ## start a 3-broker cluster in Docker (ports 9101-9103)
	docker compose up -d --build

docker-down:     ## stop the Docker cluster and delete its data
	docker compose down -v

demo:            ## kill the leader under load and verify nothing lost or duplicated (MODE=local: no Docker)
	scripts/demo-cluster.sh

bench:           ## run benchmarks with memory stats
	go test -run=^$$ -bench=. -benchmem ./...

cover:           ## coverage report -> coverage.html
	go test -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html

fmt:
	gofmt -w .

vet:
	go vet ./...
