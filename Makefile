help:
	@echo "Thanks for your interest in the Snuba SnQL SDK!"
	@echo
	@echo "make lint: Run linters and the type checker"
	@echo "make tests: Run tests"
	@echo "make check-package: Build, install, and inspect the wheel"
	@echo "make format: Sort imports and format code (destructive)"
	@echo
	@echo "Also make sure to read ./CONTRIBUTING.rst"
	@false

install-dev:
	uv sync --locked

setup-git: install-dev
	uv run --locked prek install --install-hooks

dist:
	rm -rf dist
	uv build --wheel

format:
	uv run --locked ruff check --select I001 --fix
	uv run --locked ruff format

tests:
	uv run --locked pytest

lint:
	uv run --locked ruff check
	uv run --locked ruff format --check
	uv run --locked ty check

check-package:
	uv run --locked scripts/check_package.py

check: lint tests check-package

generate-pdocs:
	uv run --locked --group docs pdoc -o docs/_html --search --logo "https://sentry-brand.storage.googleapis.com/sentry-wordmark-dark-280x84.png" snuba_sdk

.PHONY: help install-dev setup-git dist format tests lint check-package check generate-pdocs
