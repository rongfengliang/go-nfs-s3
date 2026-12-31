.PHONY: test build docker-build docker-test

build:
	go build -o bin/nfs-s3 ./cmd/nfs-s3

test:
	go test ./...

docker-build:
	docker build -t go-nfs-s3:test .

docker-test:
	docker compose up --build -d minio nfs-s3
