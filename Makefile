# Interfaz única del proyecto. `make help` lista los objetivos.
.DEFAULT_GOAL := help
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
UV ?= uv

.PHONY: help install lock lint format typecheck test audit repo-checks ci clean

help: ## Muestra esta ayuda
	@grep -E '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

install: ## Instala dependencias exactas de uv.lock (todas las extras y el grupo dev)
	$(UV) sync --locked --all-extras

lock: ## Regenera uv.lock
	$(UV) lock

lint: ## uv.lock al día, ruff check y ruff format --check
	$(UV) lock --check
	$(UV) run ruff check .
	$(UV) run ruff format --check .

format: ## Aplica los arreglos automáticos de ruff y el formateo
	$(UV) run ruff check --fix .
	$(UV) run ruff format .

typecheck: ## mypy estricto sobre src/
	$(UV) run mypy

test: ## Tests unitarios con cobertura (mínimo 85 %)
	$(UV) run pytest --cov --cov-report=term-missing

audit: ## Auditoría de vulnerabilidades de las dependencias fijadas (pip-audit)
	$(UV) export --frozen --all-extras --all-groups --no-emit-project --format requirements-txt \
		| $(UV) run pip-audit --requirement /dev/stdin --disable-pip --progress-spinner off

repo-checks: ## Comprobaciones de ficheros del repo: actionlint con shellcheck (gitleaks corre en pre-commit)
	$(UV) tool run --from 'actionlint-py==1.7.12.25' --with 'shellcheck-py==0.11.0.1' actionlint -no-color

ci: lint typecheck test audit repo-checks ## Lo que comprueba el CI (aquí la auditoría bloquea; en el CI solo avisa)

clean: ## Borra cachés y artefactos locales
	rm -rf .pytest_cache .mypy_cache .ruff_cache .hypothesis htmlcov .coverage coverage.xml dist build
