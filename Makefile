.PHONY: up down build test-producer test-consumer swag-producer swag-consumer

up:
	docker compose up -d

down:
	docker compose down -v

build:
	docker compose build

test-producer:
	cd gw-producer && go test ./internal/... -count=1

test-consumer:
	cd gw-consumer && go test ./internal/... -count=1

swag-producer:
	cd gw-producer && swag init -d cmd/producer,internal/producer -o docs/producer

swag-consumer:
	cd gw-consumer && swag init -d cmd/consumer -o docs/consumer

build-producer:
	cd gw-producer && go build -o producer ./cmd/producer

build-consumer:
	cd gw-consumer && go build -o consumer ./cmd/consumer
