.DEFAULT_GOAL := help

# Banco usado por run, migrate-up e migrate-status; por padrão, o do Docker Compose.
MONGO_URI ?= mongodb://localhost:27017/?directConnection=true

.PHONY: help run build test test-integration lint migrate-up migrate-status up down logs

help: ## Lista os comandos disponíveis
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t/'

run: ## Executa a API localmente
	MONGO_URI="$(MONGO_URI)" go run ./cmd/api

build: ## Compila os executáveis em bin/
	go build -o bin/ ./cmd/...

test: ## Executa os testes com detector de condições de corrida
	go test -race ./...

test-integration: ## Executa todos os testes, com um MongoDB real (requer Docker)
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
