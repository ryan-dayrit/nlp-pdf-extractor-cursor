COMPOSE ?= docker compose

.PHONY: up down logs build

up:
	$(COMPOSE) up --build

down:
	$(COMPOSE) down --volumes

logs:
	$(COMPOSE) logs -f

build:
	$(COMPOSE) build
