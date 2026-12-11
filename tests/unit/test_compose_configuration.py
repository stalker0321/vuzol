from pathlib import Path


def test_interpreter_receives_scoped_openai_credential_from_compose_env() -> None:
    compose = (Path(__file__).parents[2] / "compose.yaml").read_text()
    interpreter = compose.split("  interpreter:\n", maxsplit=1)[1]
    assert "VUZOL_OPENAI_INTERPRETER_API_KEY: ${VUZOL_OPENAI_INTERPRETER_API_KEY:-}" in interpreter
    assert "VUZOL_OPENROUTER_PLANNER_API_KEY: ${VUZOL_OPENROUTER_PLANNER_API_KEY:-}" in interpreter
    assert (
        "VUZOL_OPENROUTER_INTERPRETER_API_KEY: ${VUZOL_OPENROUTER_INTERPRETER_API_KEY:-}"
        in interpreter
    )
    assert (
        "VUZOL_OPENAI_TRANSCRIPTION_API_KEY: ${VUZOL_OPENAI_TRANSCRIPTION_API_KEY:-}" in interpreter
    )
    assert 'user: "${VUZOL_RUNTIME_UID:-1000}:10001"' in interpreter
    assert "VUZOL_REGISTRY_OVERLAY_FILE: /app/config/projects.json" in interpreter
    assert ":/app/config/projects.json:ro" in interpreter
    assert ":/srv/vuzol/repositories:ro" in interpreter
    assert (
        "chmod 0770 /srv/vuzol/artifacts" in (Path(__file__).parents[2] / "Dockerfile").read_text()
    )


def test_workflow_worker_receives_database_and_registry_configuration() -> None:
    compose = (Path(__file__).parents[2] / "compose.yaml").read_text()
    worker = compose.split("  worker:\n", maxsplit=1)[1].split("  telegram-ingress:\n", maxsplit=1)[
        0
    ]
    assert "VUZOL_DATABASE_DSN_REFERENCE: env:VUZOL_DATABASE_DSN" in worker
    assert "VUZOL_DATABASE_DSN:" in worker
    assert "VUZOL_REGISTRY_FILE: /app/config/registries.toml" in worker
    assert ":/app/config/registries.toml:ro" in worker
    assert "condition: service_healthy" in worker


def test_production_compose_hardens_app_containers_and_mounts() -> None:
    compose = (Path(__file__).parents[2] / "deploy/production/compose.yaml").read_text()

    assert "/srv/vuzol/worktrees" not in compose
    for line in compose.splitlines():
        if "/srv/vuzol/repositories:" in line:
            assert line.strip().endswith(":ro"), f"repository mount must be read-only: {line}"

    app_block = compose.split("x-app: &app\n", maxsplit=1)[1].split("\nx-registry:", maxsplit=1)[0]
    assert "read_only: true" in app_block
    assert "cap_drop: [ALL]" in app_block
    assert "security_opt: [no-new-privileges:true]" in app_block
    assert "mem_limit:" in app_block
    assert "pids_limit:" in app_block
    assert "tmpfs:" in app_block

    assert "max_connections=200" in compose
    assert 'VUZOL_DATABASE__POOL_SIZE: "4"' in compose
    assert 'VUZOL_DATABASE__MAX_OVERFLOW: "4"' in compose


def test_production_compose_isolates_personal_contour_from_interpreter() -> None:
    compose = (Path(__file__).parents[2] / "deploy/production/compose.yaml").read_text()
    interpreter = compose.split("  interpreter:\n", maxsplit=1)[1].split(
        "  personal:\n", maxsplit=1
    )[0]
    personal = compose.split("  personal:\n", maxsplit=1)[1].split("  searxng:\n", maxsplit=1)[0]

    assert 'VUZOL_INBOX__ENABLED: "false"' in interpreter
    assert 'VUZOL_ASSISTANT__ENABLED: "false"' in interpreter
    assert 'VUZOL_MONITOR__ENABLED: "false"' in interpreter
    assert "/run/vuzol-google" not in interpreter
    assert "/run/vuzol-secrets/inbox" not in interpreter

    assert "command: [vuzol-personal]" in personal
    assert "/var/lib/vuzol/google:/run/vuzol-google:ro" in personal
    assert "/var/lib/vuzol/secrets/inbox:/run/vuzol-secrets/inbox:ro" in personal
    assert "jev-openrouter.key" not in personal
    assert "jev-runtime.env" not in personal


def test_production_compose_chat_default_is_not_codex_a() -> None:
    compose = (Path(__file__).parents[2] / "deploy/production/compose.yaml").read_text()

    assert "VUZOL_CHAT__PROFILE_ID: codex-a" not in compose
    assert "VUZOL_CHAT__PROFILE_ID: pi-opencode-go-c-muse" in compose
