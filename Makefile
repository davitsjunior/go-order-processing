.DEFAULT_GOAL := help

# Banco, broker e Keycloak usados pelos comandos que executam fora do Docker; por padrão, os do Compose.
MONGO_URI ?= mongodb://localhost:27017/?directConnection=true
KAFKA_BROKERS ?= localhost:29092
KEYCLOAK_REALM ?= http://localhost:8180/realms/orders

.PHONY: help run run-dispatcher run-worker build test test-integration lint migrate-up migrate-status up down logs

help: ## Lista os comandos disponíveis
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t/'

run: ## Executa a API localmente
	MONGO_URI="$(MONGO_URI)" AUTH_ISSUER_URL="$(KEYCLOAK_REALM)" AUTH_AUDIENCE=orders-api \
		AUTH_JWKS_URL="$(KEYCLOAK_REALM)/protocol/openid-connect/certs" go run ./cmd/api

run-dispatcher: ## Executa o Dispatcher localmente
	MONGO_URI="$(MONGO_URI)" KAFKA_BROKERS="$(KAFKA_BROKERS)" go run ./cmd/dispatcher

run-worker: ## Executa o Worker localmente
	MONGO_URI="$(MONGO_URI)" KAFKA_BROKERS="$(KAFKA_BROKERS)" go run ./cmd/worker

build: ## Compila os executáveis em bin/
	go build -o bin/ ./cmd/...

test: ## Executa os testes com detector de condições de corrida
	go test -race ./...

test-integration: ## Executa todos os testes, com MongoDB e Kafka reais (requer Docker)
	go test -race -tags=integration ./...

lint: ## Executa a análise estática
	golangci-lint run

migrate-up: ## Aplica as migrations pendentes
	MONGO_URI="$(MONGO_URI)" go run ./cmd/migrate up

migrate-status: ## Mostra a situação das migrations
	MONGO_URI="$(MONGO_URI)" go run ./cmd/migrate status

up: ## Sobe o ambiente completo com Docker Compose
	docker compose up -d --build

down: ## Para o ambiente, preservando os dados
	docker compose down

logs: ## Acompanha os logs dos serviços
	docker compose logs -f
