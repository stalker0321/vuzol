"""Unit tests for overlay project toggle and assistant project lifecycle actions."""

from __future__ import annotations

import tomllib

import pytest

from vuzol.assistant.schemas import ProjectAction, Turn
from vuzol.projects.setup import set_project_enabled_in_toml


def test_set_project_enabled_in_toml_toggles_only_target_project() -> None:
    sample = """
[[projects]]
id = "keep-me"
enabled = true

[[topics]]
chat_id = -1001
message_thread_id = 10
kind = "project"
project_id = "keep-me"
accepts_new_tasks = true
enabled = true

[[projects]]
id = "dexter-linux"
enabled = true

[projects.network]
enabled = true

[[topics]]
chat_id = -1001
message_thread_id = 20
kind = "project"
project_id = "dexter-linux"
accepts_new_tasks = true
enabled = true
"""
    disabled = set_project_enabled_in_toml(sample, "dexter-linux", enabled=False)
    doc = tomllib.loads(disabled)
    by_proj = {p["id"]: p for p in doc["projects"]}
    by_topic = {t["project_id"]: t for t in doc["topics"]}
    assert by_proj["keep-me"]["enabled"] is True
    assert by_topic["keep-me"]["enabled"] is True
    assert by_proj["dexter-linux"]["enabled"] is False
    # Nested [projects.network].enabled must remain untouched!
    assert by_proj["dexter-linux"]["network"]["enabled"] is True
    assert by_topic["dexter-linux"]["enabled"] is False
    assert by_topic["dexter-linux"]["accepts_new_tasks"] is False

    reenabled = set_project_enabled_in_toml(disabled, "dexter-linux", enabled=True)
    doc2 = tomllib.loads(reenabled)
    assert {p["id"]: p for p in doc2["projects"]}["dexter-linux"]["enabled"] is True
    assert {t["project_id"]: t for t in doc2["topics"]}["dexter-linux"]["accepts_new_tasks"] is True


def test_set_project_enabled_in_toml_missing_raises() -> None:
    with pytest.raises(ValueError, match="not found"):
        set_project_enabled_in_toml("[[projects]]\nid = 'a'\nenabled = true\n", "b", enabled=False)


def test_turn_project_action_schema() -> None:
    turn = Turn(
        reply="Предлагаю удалить топик Dexter.",
        project_actions=[
            ProjectAction(project_id="dexter-linux", action="delete", label="Удалить Dexter")
        ],
    )
    assert turn.project_actions[0].action == "delete"
