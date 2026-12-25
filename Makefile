.PHONY: run-app run-worker run-telegram test test-parallel test-rootless test-rootless-proxy test-postgres lint format format-check type-check dependency-audit secret-scan security check db-up db-down db-migrate db-current

UV ?= uv
LOCAL_DATABASE_DSN ?= postgresql+psycopg://vuzol:vuzol-local-only@127.0.0.1:5432/vuzol# pragma: allowlist secret
LOCAL_TEST_DATABASE_DSN ?= postgresql://vuzol:vuzol-local-only@127.0.0.1:5432/vuzol_test# pragma: allowlist secret
VUZOL_TEST_DATABASE_DSN ?= $(LOCAL_TEST_DATABASE_DSN)

run-app:
	$(UV) run vuzol-app

run-worker:
	$(UV) run vuzol-worker

run-telegram:
	$(UV) run vuzol-telegram

test:
	@if command -v vuzol-offline-test >/dev/null 2>&1; then \
		vuzol-offline-test; \
	else \
		$(UV) run pytest; \
	fi
	$(UV) run coverage report --precision=6 --fail-under=90

# Every test without coverage, split between processes: a faster local check than `test`.
test-parallel:
	$(UV) run python -m devtools.parallel_tests

test-rootless:
	@test -n "$(VUZOL_ROOTLESS_DOCKER_SOCKET)" || (echo "VUZOL_ROOTLESS_DOCKER_SOCKET is required" >&2; exit 2)
	$(UV) run pytest tests/integration/execution/test_proxy_networks.py --no-cov

test-rootless-proxy:
	@test -n "$(VUZOL_ROOTLESS_DOCKER_SOCKET)" || (echo "VUZOL_ROOTLESS_DOCKER_SOCKET is required" >&2; exit 2)
	@test -n "$(VUZOL_PROXY_IMAGE)" || (echo "VUZOL_PROXY_IMAGE is required" >&2; exit 2)
	@test -n "$(VUZOL_PROXY_RUNTIME_ROOT)" || (echo "VUZOL_PROXY_RUNTIME_ROOT is required" >&2; exit 2)
	$(UV) run pytest tests/integration/execution/test_proxy_service.py --no-cov

test-postgres:
	VUZOL_DATABASE_DSN_REFERENCE=env:VUZOL_DATABASE_DSN VUZOL_DATABASE_DSN="$(subst postgresql://,postgresql+psycopg://,$(VUZOL_TEST_DATABASE_DSN))" $(UV) run alembic upgrade head
	VUZOL_TEST_DATABASE_DSN="$(VUZOL_TEST_DATABASE_DSN)" $(UV) run pytest -m postgresql --no-cov

lint:
	$(UV) run ruff check .

format:
	$(UV) run ruff format .

format-check:
	$(UV) run ruff format --check .

type-check:
	$(UV) run mypy

dependency-audit:
	@if command -v vuzol-offline-dependency-audit >/dev/null 2>&1; then \
		vuzol-offline-dependency-audit; \
	else \
		$(UV) run pip-audit; \
	fi

secret-scan:
	@command -v gitleaks >/dev/null 2>&1 || (echo "gitleaks is required" >&2; exit 2)
	gitleaks git --no-banner --redact --log-opts="--all"
	$(UV) run detect-secrets-hook --baseline .secrets.baseline $$(git ls-files -co --exclude-standard)

security: dependency-audit secret-scan

check: lint format-check type-check test security


db-up:
	docker compose up -d --wait postgres

db-down:
	docker compose down

db-migrate:
	VUZOL_DATABASE_DSN_REFERENCE=env:VUZOL_DATABASE_DSN VUZOL_DATABASE_DSN="$(LOCAL_DATABASE_DSN)" $(UV) run alembic upgrade head

db-current:
	VUZOL_DATABASE_DSN_REFERENCE=env:VUZOL_DATABASE_DSN VUZOL_DATABASE_DSN="$(LOCAL_DATABASE_DSN)" $(UV) run alembic current
