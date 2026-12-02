.PHONY: build test vet proto docker-up docker-down

build:
	go build -o bin/kvnode ./cmd/kvnode
	go build -o bin/kvclient ./cmd/kvclient

test:
	go test ./... -count=1 -timeout 300s

vet:
	go vet ./...

# Regenerate the gRPC stubs in api/kvpb from proto/kvstore.proto.
# Requires protoc plus the two Go plugins (installed into ./bin on demand).
proto:
	mkdir -p bin
	go build -o bin/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go
	GOBIN=$(CURDIR)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.0
	protoc -I proto \
		--plugin=protoc-gen-go=bin/protoc-gen-go \
		--plugin=protoc-gen-go-grpc=bin/protoc-gen-go-grpc \
		--go_out=. --go_opt=module=github.com/pranith27/distributed-kv-store \
		--go-grpc_out=. --go-grpc_opt=module=github.com/pranith27/distributed-kv-store \
		proto/kvstore.proto

docker-up:
	docker compose up --build

docker-down:
	docker compose down
