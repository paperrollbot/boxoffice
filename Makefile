.PHONY: up down seed rush test test-race lint

up: ## Start PostgreSQL, the mock payment provider and the service
	docker compose up --build -d

down: ## Stop everything and delete the data
	docker compose down -v

seed: ## Add a demo concert with 600 seats
	docker compose exec -T postgres psql -U boxoffice -d boxoffice < scripts/seed.sql

rush: ## Simulate an on-sale: 3,000 customers, 600 seats
	go run ./cmd/rush -url http://localhost:8080 -event 1 -customers 3000 -concurrency 300

test: ## Run all tests (starts an embedded PostgreSQL; no Docker needed)
	go test -count=1 ./...

test-race: ## Run all tests with the race detector (needs cgo)
	go test -race -count=1 ./...

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...
