.PHONY: init-env models up test verify stop status

SHELL := /bin/bash

init-env:
	./scripts/init-env.sh

models:
	./scripts/download-models.sh

up: init-env
	mkdir -p data-gen/out
	COMPOSE_PROFILES=core,data,agents,observability docker compose up -d --build
	./scripts/wait-ready.sh

test:
	python3 tests/run_acceptance.py

verify:
	./scripts/verify.sh

stop:
	COMPOSE_PROFILES=core,data,agents,observability docker compose down

status:
	COMPOSE_PROFILES=core,data,agents,observability docker compose ps
