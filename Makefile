.DEFAULT_GOAL := help

.PHONY: help run build test lint up down logs

help: ## Lista os comandos disponíveis
	@grep -E '^[a-z]+:.*##' $(MAKEFILE_LIST) | sed -E 's/:.*## /\t/'

run: ## Executa a API localmente
	go run ./cmd/api

build: ## Compila os executáveis em bin/
	go build -o bin/ ./cmd/...

test: ## Executa os testes com detector de condições de corrida
	go test -race ./...

lint: ## Executa a análise estática
	golangci-lint run

up: ## Sobe o ambiente completo com Docker Compose
	docker compose up -d --build

down: ## Para o ambiente, preservando os dados
	docker compose down

logs: ## Acompanha os logs dos serviços
	docker compose logs -f
