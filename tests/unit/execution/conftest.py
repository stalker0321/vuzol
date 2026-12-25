"""Shared fixtures: POSIX ACL host prerequisites and a short sandbox drain."""

import asyncio
from pathlib import Path

import pytest

from vuzol.execution import sandbox


class _ShortDrain:
    """The asyncio module as sandbox.py sees it, with a shorter drain deadline."""

    def __getattr__(self, name: str) -> object:
        return getattr(asyncio, name)

    @staticmethod
    def timeout(delay: float) -> asyncio.Timeout:
        assert delay == 2, "sandbox.py uses asyncio.timeout only for the launcher drain"
        return asyncio.timeout(0.2)


@pytest.fixture
def short_drain(monkeypatch: pytest.MonkeyPatch) -> None:
    """For a launcher that outlives its stopped container: reach the forced kill sooner."""
    monkeypatch.setattr(sandbox, "asyncio", _ShortDrain())


@pytest.fixture
def mapped_acl_ids() -> None:
    # A single-UID user namespace cannot put the test's named users in an ACL.
    # Hosted CI has the normal full UID/GID maps and executes these checks.
    for kind in ("uid", "gid"):
        ranges = [
            (int(start), int(length))
            for start, _outside, length in (
                line.split() for line in Path(f"/proc/self/{kind}_map").read_text().splitlines()
            )
        ]
        if any(
            not any(start <= identity < start + length for start, length in ranges)
            for identity in (0, 60_001, 60_002, 60_003)
        ):
            pytest.skip(f"POSIX ACL tests require mapped {kind}s 0 and 60001-60003")
