COMPOSE := docker compose
.DEFAULT_GOAL := help
.PHONY: help up produce run check replay-check down
help:
	@echo 'make run          — собрать и запустить поток, отправить 10 000 сообщений'
	@echo 'make check        — дождаться и сверить все атрибуты с CSV'
	@echo 'make replay-check — повторить все сообщения, дождаться обработки и проверить отсутствие дублей'
	@echo 'make down         — остановить с сохранением томов'
up:
	$(COMPOSE) up -d --build --wait postgres kafka taskmanager jobmanager
produce:
	$(COMPOSE) build producer
	$(COMPOSE) run --rm producer
run: up produce
check:
	$(COMPOSE) run --rm --entrypoint python3 producer /app/scripts/check.py
replay-check:
	$(COMPOSE) run --rm --entrypoint python3 producer /app/scripts/replay.py
down:
	$(COMPOSE) down
