PROJECT?=lakehouse-master

.PHONY: up down logs ps fetch

up: fetch
	# Bring up Lakekeeper (Postgres + Lakekeeper)
	docker compose -f lakekeeper/docker-compose/docker-compose.yaml up -d
	# Then bring up Lakehouse (MinIO, Trino, MLflow)
	docker compose -f lakehouse/docker-compose.yaml up -d --build

fetch:
	./fetch.sh

down:
	- docker compose -f lakehouse/docker-compose.yaml down 
	- docker compose -f lakekeeper/docker-compose/docker-compose.yaml down 

logs:
	@echo "=== Lakekeeper ==="
	- docker compose -f lakekeeper/docker-compose/docker-compose.yaml logs --tail=200 --no-color
	@echo "\n=== Lakehouse ==="
	- docker compose -f lakehouse/docker-compose.yaml logs --tail=200 --no-color

ps:
	@echo "=== Lakekeeper ==="
	- docker compose -f lakekeeper/docker-compose/docker-compose.yaml ps
	@echo "\n=== Lakehouse ==="
	- docker compose -f lakehouse/docker-compose.yaml ps
