"""Static invariants of the image that copies files in and out of node volumes."""

import re
from pathlib import Path

DOCKERFILE = Path(__file__).parents[2] / "Dockerfile.volume-helper"


def test_volume_helper_is_pinned_and_holds_only_the_copy_tools() -> None:
    lines = DOCKERFILE.read_text().splitlines()
    (base,) = [line for line in lines if line.startswith("FROM ")]
    assert re.fullmatch(r"FROM debian:bookworm-slim@sha256:[0-9a-f]{64}", base)
    assert any("--no-install-recommends acl tar" in line for line in lines)
    assert not any(line.startswith(("COPY", "ADD")) for line in lines)
