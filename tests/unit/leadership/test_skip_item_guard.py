"""Skipping with nothing to skip must not turn into a question for the owner."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from vuzol.leadership.actor import ActorKind
from vuzol.leadership.service import _skip_item
from vuzol.storage.types import WorkPackageStatus


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _context(package):
    goal = SimpleNamespace(
        id=uuid.uuid4(),
        current_package_id=None if package is None else uuid.uuid4(),
        constraints={},
        scope_revision=1,
    )
    if package is not None and package.managed_goal_id is None:
        package.managed_goal_id = goal.id
    session = AsyncMock()
    session.get.return_value = package
    # An agent turn with no owner message behind it.
    return SimpleNamespace(
        goal=goal, session=session, claim=None, actor=SimpleNamespace(kind=ActorKind.AGENT)
    )


def _package(**changes):
    values = {
        "managed_goal_id": None,
        "status": WorkPackageStatus.PAUSED,
        "cursor_ordinal": 1,
        "running_revision_id": uuid.uuid4(),
        **changes,
    }
    return SimpleNamespace(**values)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "package,reason",
    [
        (None, "no_active_package"),
        (_package(managed_goal_id=uuid.uuid4()), "no_active_package"),
        (_package(status=WorkPackageStatus.COMPLETED), "no_skippable_item"),
        (_package(status=WorkPackageStatus.DRAFT, cursor_ordinal=None), "no_skippable_item"),
        (_package(running_revision_id=None), "no_skippable_item"),
    ],
)
async def test_nothing_to_skip_is_not_an_owner_request(package, reason):
    result = await _skip_item(_context(package))
    assert (result.status.value, result.reason) == ("denied", reason)


@pytest.mark.anyio
async def test_a_skippable_item_still_needs_the_owner():
    result = await _skip_item(_context(_package()))
    assert (result.status.value, result.reason) == ("denied", "owner_request_required")
