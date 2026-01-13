.PHONY: tidy build test docker-build

# Prevent Go from auto-upgrading toolchain
export GOTOOLCHAIN=local

tidy:
	go mod tidy

build:
	go build -o pulsestream ./cmd/pulsestream

test:
	go test ./...

test-race:
	go test -race ./...

docker-build:
	cd deployments && docker-compose build

docker-up:
	cd deployments && docker-compose up

docker-down:
	cd deployments && docker-compose down

