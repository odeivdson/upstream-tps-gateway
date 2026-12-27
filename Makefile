.PHONY: env up up-e2e up-infra down build logs test-unit test-integration test-e2e load-sim chaos-redis chaos-redis-recover clean

env: ## Cria .env a partir de .env.example caso ainda nao exista
	@test -f .env || (cp .env.example .env && echo "Created .env from .env.example — customize values before production.")

up: env ## Sobe todo o ecossistema (Keycloak, Redis, MongoDB, Fornecedor e Gateway)
	docker compose up --build -d

up-e2e: env ## Sobe o ecossistema com portas de Redis/Mongo/Fornecedor expostas em 127.0.0.1 para E2E
	docker compose -f docker-compose.yml -f docker-compose.e2e.yml up --build -d

up-infra: env ## Sobe apenas infraestrutura e fornecedor para desenvolvimento local do Gateway
	docker compose up --build -d keycloak redis mongodb fornecedor

down: ## Para e remove os containers e volumes temporarios
	docker compose down -v

build: ## Compila a solution .NET e os projetos NestJS
	dotnet build src/gateway/Gateway.slnx
	cd src/fornecedor && npm run build
	cd src/app-client && npm run build

logs: ## Acompanha os logs do gateway e do fornecedor
	docker compose logs -f gateway fornecedor

test-unit: ## Executa testes unitarios xUnit (dominio, hot path, resiliencia)
	dotnet test src/gateway/Gateway.UnitTests/Gateway.UnitTests.csproj --verbosity normal

test-integration: ## Executa testes de integracao com Testcontainers (Redis + MongoDB)
	dotnet test src/gateway/Gateway.IntegrationTests/Gateway.IntegrationTests.csproj --verbosity normal

test-e2e: ## Executa suite E2E completa (xUnit + NBomber; requer 'make up-e2e')
	dotnet test tests/e2e/Gateway.E2E.Tests/Gateway.E2E.Tests.csproj --verbosity normal

load-sim: ## Executa o simulador app-client em perfil de carga
	docker compose --profile sim up --build app-client

chaos-redis: ## Simula queda abrupta do Redis para validar circuit breaker e limitador circular local
	docker compose stop redis

chaos-redis-recover: ## Restaura o Redis para validar recuperacao HalfOpen -> Closed com cooldown
	docker compose start redis

clean: ## Limpa artefatos de build .NET
	dotnet clean src/gateway/Gateway.slnx
