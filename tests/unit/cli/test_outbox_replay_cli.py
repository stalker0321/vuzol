"""Arguments of vuzol-outbox-replay."""

import uuid

import pytest

from vuzol.cli.outbox_replay import _age, _parse_args
from vuzol.ops.outbox_replay import AmbiguousResolution

ITEM = str(uuid.uuid4())


def test_dead_letter_replay_stays_the_default() -> None:
    args = _parse_args(["--item-id", ITEM, "--apply"])
    assert args.apply and args.item_id == [ITEM]
    assert not args.list_ambiguous
    assert args.resolve_ambiguous is None and args.resolution is None


def test_resolving_is_a_dry_run_unless_applied() -> None:
    args = _parse_args(["--resolve-ambiguous", ITEM, "--as", "dead_letter"])
    assert args.resolve_ambiguous == uuid.UUID(ITEM)
    assert args.resolution is AmbiguousResolution.DEAD_LETTER
    assert args.apply is False


@pytest.mark.parametrize(
    "argv",
    [
        ["--resolve-ambiguous", ITEM],
        ["--as", "delivered"],
        ["--resolve-ambiguous", ITEM, "--as", "pending"],
        ["--resolve-ambiguous", "not-a-uuid", "--as", "delivered"],
        ["--resolve-ambiguous", ITEM, "--as", "delivered", "--item-id", ITEM],
        ["--resolve-ambiguous", ITEM, "--as", "delivered", "--destination", "telegram"],
        ["--list-ambiguous", "--resolve-ambiguous", ITEM, "--as", "delivered"],
        ["--list-ambiguous", "--apply"],
    ],
)
def test_unclear_requests_are_refused(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as refused:
        _parse_args(argv)
    assert refused.value.code == 2


def test_age_is_short() -> None:
    assert [_age(s) for s in (59, 3_700, 90_000)] == ["0h0m", "1h1m", "1d1h"]
