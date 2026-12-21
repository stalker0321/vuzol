"""Global (all enabled projects) role assignment."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.projects.executor_preference import ExecutorPreferenceError
from vuzol.projects.model_matrix import set_global_assignment

from .test_model_matrix import assignment, bundle, configured


def _registries(profile, projects):
    registries = bundle(profile)
    registries.projects.items.return_value = tuple(
        SimpleNamespace(id=pid, enabled=enabled) for pid, enabled in projects
    )
    return registries


def _rows(monkeypatch, ids):
    rows = {
        pid: SimpleNamespace(model_assignments={}, revision=1, updated_by_user_id=None, mode="auto")
        for pid in ids
    }
    monkeypatch.setattr(
        "vuzol.projects.model_matrix.ensure_preference_row",
        AsyncMock(side_effect=lambda _session, pid: rows[pid]),
    )
    return rows


@pytest.mark.anyio
async def test_updates_enabled_projects_and_skips_egress_blocked(monkeypatch):
    profile = configured()
    rows = _rows(monkeypatch, ["a", "b", "blocked", "off"])
    real = __import__("vuzol.projects.model_matrix", fromlist=["x"]).eligible_profiles
    monkeypatch.setattr(
        "vuzol.projects.model_matrix.eligible_profiles",
        lambda reg, slot, *, project_id=None: (
            () if project_id == "blocked" else real(reg, slot, project_id=None)
        ),
    )
    registries = _registries(profile, [("a", True), ("b", True), ("blocked", True), ("off", False)])
    result = await set_global_assignment(
        MagicMock(flush=AsyncMock()),
        slot="lead",
        profile_id=profile.id,
        user_id=7,
        registries=registries,
    )
    assert result == (2, 1)
    expected = {"lead": assignment(profile).model_dump(mode="json")}
    assert rows["a"].model_assignments == expected == rows["b"].model_assignments
    assert rows["blocked"].model_assignments == {} and rows["off"].model_assignments == {}


@pytest.mark.anyio
async def test_none_clears_everywhere_and_resets_executor(monkeypatch):
    profile = configured()
    rows = _rows(monkeypatch, ["a", "b"])
    for row in rows.values():
        row.model_assignments = {"executor": assignment(profile).model_dump(mode="json")}
        row.mode = "pinned"
    registries = _registries(profile, [("a", True), ("b", True)])
    result = await set_global_assignment(
        MagicMock(flush=AsyncMock()),
        slot="executor",
        profile_id=None,
        user_id=7,
        registries=registries,
    )
    assert result == (2, 0)
    assert all(r.model_assignments == {} and r.mode == "auto" for r in rows.values())


@pytest.mark.anyio
async def test_invalid_slot_and_ineligible_everywhere_raise(monkeypatch):
    profile = configured()
    _rows(monkeypatch, ["a"])
    registries = _registries(profile, [("a", True)])
    session = MagicMock(flush=AsyncMock())
    with pytest.raises(ExecutorPreferenceError, match="unknown"):
        await set_global_assignment(
            session, slot="nope", profile_id=None, user_id=1, registries=registries
        )
    with pytest.raises(ExecutorPreferenceError, match="unavailable"):
        await set_global_assignment(
            session, slot="lead", profile_id="missing", user_id=1, registries=registries
        )
