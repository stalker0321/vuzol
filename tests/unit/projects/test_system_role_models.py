"""Owner-chosen models of the assistant, the inbox and the news monitor."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import BaseModel

from vuzol.config.models import Capability, ProviderRole
from vuzol.config.revision import assignment_revision, content_revision
from vuzol.inbox.model import Image, ModelChain
from vuzol.model_calls.system_role import SystemRoleModel
from vuzol.projects.executor_preference import ExecutorPreferenceError
from vuzol.projects.system_role_models import (
    SYSTEM_ROLE_LABELS,
    default_system_role_profile,
    eligible_system_role_profiles,
    get_system_role_overrides,
    resolve_system_role_profile,
    set_system_role_override,
)
from vuzol.storage.models import SystemRoleModelOverride

from .test_model_matrix import bundle, configured


class FakeSession:
    """One table keyed by role, enough for the helpers' reads and writes."""

    def __init__(self) -> None:
        self.rows: dict[str, SystemRoleModelOverride] = {}
        self.flush = AsyncMock()

    async def __aenter__(self) -> "FakeSession":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def get(self, _model: object, key: str, **_kwargs: object) -> Any:
        return self.rows.get(key)

    async def scalars(self, _query: object) -> list[SystemRoleModelOverride]:
        return list(self.rows.values())

    async def delete(self, row: SystemRoleModelOverride) -> None:
        del self.rows[row.role_key]

    def add(self, row: SystemRoleModelOverride) -> None:
        self.rows[row.role_key] = row


def api(profile_id: str = "api-chat", **changes: object):
    profile = configured("openai-compatible", profile_id=profile_id).model_copy(
        update={
            "credential_reference": "env:CHAT_KEY",
            "roles": frozenset({ProviderRole.SUMMARIZER}),
            **changes,
        }
    )
    return profile


def cli(profile_id: str = "cli-chat", **changes: object):
    return configured("codex", profile_id=profile_id).model_copy(
        update={"capabilities": frozenset({Capability.REPOSITORY_READ}), **changes}
    )


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("assistant", {"api-chat", "cli-chat"}),
        ("monitor", {"api-chat", "cli-chat"}),
        # Photos reach only an API model.
        ("inbox", {"api-chat"}),
    ],
)
def test_eligible_profiles_are_the_ones_the_workers_can_call(role, expected) -> None:
    profiles = (
        api(),
        cli(),
        api("disabled", enabled=False),
        api("no-key", credential_reference=None),
        api("speech", roles=frozenset({ProviderRole.TRANSCRIBER})),
        cli("reviewer-only", roles=frozenset({ProviderRole.REVIEWER})),
        cli("no-sandbox", sandbox_required=False),
        cli("foreign", provider="unknown"),
    )
    found = eligible_system_role_profiles(bundle(*profiles), role)
    assert {profile.id for profile in found} == expected


def test_unknown_role_has_no_profiles_and_no_default() -> None:
    with pytest.raises(ExecutorPreferenceError):
        eligible_system_role_profiles(bundle(api()), "lead")
    with pytest.raises(ExecutorPreferenceError):
        default_system_role_profile(Mock(), "lead")


def test_defaults_come_from_each_role_setting() -> None:
    settings: Any = SimpleNamespace(
        assistant=SimpleNamespace(profile_id="a"),
        inbox=SimpleNamespace(profile_id=None),
        monitor=SimpleNamespace(profile_ids=("m", "spare")),
    )
    assert [default_system_role_profile(settings, role) for role in SYSTEM_ROLE_LABELS] == [
        "a",
        None,
        "m",
    ]
    settings.monitor.profile_ids = ()
    assert default_system_role_profile(settings, "monitor") is None


@pytest.mark.anyio
async def test_override_is_saved_replaced_and_reset() -> None:
    session: Any = FakeSession()
    first, second = api(), cli()
    registries = bundle(first, second)

    async def choose(profile_id: str | None) -> None:
        await set_system_role_override(
            session,
            role_key="assistant",
            profile_id=profile_id,
            user_id=42,
            registries=registries,
        )

    await choose(first.id)
    await choose(second.id)
    row = (await get_system_role_overrides(session))["assistant"]
    assert (row.profile_id, row.model, row.updated_by) == (second.id, second.model, 42)
    assert row.content_revision == assignment_revision(second)

    await choose(None)
    await choose(None)  # Resetting a default role is not an error.
    assert await get_system_role_overrides(session) == {}


@pytest.mark.anyio
@pytest.mark.parametrize(("role", "profile_id"), [("inbox", "cli-chat"), ("assistant", "gone")])
async def test_ineligible_choice_is_refused(role, profile_id) -> None:
    session: Any = FakeSession()
    with pytest.raises(ExecutorPreferenceError, match="unavailable"):
        await set_system_role_override(
            session,
            role_key=role,
            profile_id=profile_id,
            user_id=1,
            registries=bundle(api(), cli()),
        )
    with pytest.raises(ExecutorPreferenceError, match="unknown"):
        await set_system_role_override(
            session, role_key="lead", profile_id=None, user_id=1, registries=bundle(api())
        )
    assert session.rows == {}


def saved(profile, role: str = "assistant", revision: str | None = None) -> SystemRoleModelOverride:
    return SystemRoleModelOverride(
        role_key=role,
        profile_id=profile.id,
        model=profile.model,
        content_revision=revision or assignment_revision(profile),
    )


@pytest.mark.anyio
@pytest.mark.parametrize("role", SYSTEM_ROLE_LABELS)
async def test_resolution_uses_the_choice_only_while_it_is_valid(role) -> None:
    session: Any = FakeSession()
    chosen = api()

    async def resolve(*profiles: Any) -> str:
        return await resolve_system_role_profile(
            session, role, default_profile_id="default", registries=bundle(*profiles)
        )

    assert await resolve(chosen) == "default"
    session.add(saved(chosen, role))
    assert await resolve(chosen) == chosen.id
    # Routing order is not part of the choice; the model is.
    assert await resolve(chosen.model_copy(update={"routing_priority": 1})) == chosen.id
    assert await resolve(chosen.model_copy(update={"model": "other"})) == "default"
    assert await resolve(chosen.model_copy(update={"enabled": False})) == "default"
    assert await resolve(chosen.model_copy(update={"credential_reference": None})) == "default"
    assert await resolve() == "default"
    session.add(saved(chosen, role, content_revision(chosen)))
    assert await resolve(chosen) == chosen.id


class Reply(BaseModel):
    text: str


def chain(name: str) -> ModelChain:
    model = Mock(model=name)
    model.ask = AsyncMock(return_value=Reply(text=name))
    return ModelChain((model,))


@pytest.mark.anyio
async def test_running_worker_follows_the_choice_on_its_next_call() -> None:
    session: Any = FakeSession()
    chosen = api()
    build = Mock(side_effect=chain)
    model = SystemRoleModel(
        Mock(return_value=session),
        bundle(chosen),
        role_key="assistant",
        default_profile_id="default",
        build=build,
    )

    async def answer() -> str:
        reply = await model.ask(Reply, system="s", user="u", images=(Image(b"x"),))
        return reply.text

    assert await answer() == "default"
    session.add(saved(chosen))
    assert [await answer(), await answer()] == [chosen.id, chosen.id]
    session.rows.clear()
    assert await answer() == "default"
    # Each profile is built once, not on every call.
    assert [call.args[0] for call in build.call_args_list] == ["default", chosen.id]


@pytest.mark.anyio
async def test_choice_this_process_cannot_build_falls_back_to_the_default(caplog) -> None:
    session: Any = FakeSession()
    chosen = api()
    session.add(saved(chosen))

    def build(profile_id: str) -> ModelChain:
        if profile_id == chosen.id:
            raise ValueError("missing environment secret: CHAT_KEY")
        return chain(profile_id)

    model = SystemRoleModel(
        Mock(return_value=session),
        bundle(chosen),
        role_key="assistant",
        default_profile_id="default",
        build=build,
    )
    assert (await model.ask(Reply, system="s", user="u")).text == "default"
    assert "CHAT_KEY" not in caplog.text

    with pytest.raises(ValueError, match="missing"):
        SystemRoleModel(
            Mock(),
            bundle(chosen),
            role_key="assistant",
            default_profile_id=chosen.id,
            build=build,
        )
