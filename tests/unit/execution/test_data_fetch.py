"""Unit tests for safe host-side data fetching and Telegram override projection."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx
import pytest

from vuzol.execution.data_fetch import fetch_project_data
from vuzol.telegram.work_package_projections import _format_item_override_line


def _download_client(
    body: bytes, *, content_type: str = "application/octet-stream", status: int = 200
) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code=status,
            content=body,
            headers={"content-type": content_type},
            request=request,
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.anyio
async def test_fetch_project_data_writes_file_and_metadata(tmp_path: Path) -> None:
    payload = b"PK\x03\x04sample-inpx-bytes"
    async with _download_client(payload) as client:
        res = await fetch_project_data(
            data_root=tmp_path,
            project_id="vuzol",
            url="https://example.org/files/flibusta.inpx",
            max_bytes=1024,
            trust_tier="neutral_web",
            client=client,
            validate_dns=False,
        )
    assert res["status"] == "downloaded"
    assert res["filename"] == "flibusta.inpx"
    assert res["path_in_sandbox"] == "/data/inputs/flibusta.inpx"
    assert res["size_bytes"] == len(payload)
    assert res["sha256"] == hashlib.sha256(payload).hexdigest()

    saved = tmp_path / "vuzol" / "inputs" / "flibusta.inpx"
    assert saved.read_bytes() == payload
    meta = json.loads((tmp_path / "vuzol" / "inputs" / "flibusta.inpx.meta.json").read_text())
    assert meta["sha256"] == res["sha256"]
    assert meta["trust_tier"] == "neutral_web"


@pytest.mark.anyio
async def test_fetch_project_data_rejects_html_cap_and_bad_targets(tmp_path: Path) -> None:
    # 1. Cloudflare HTML returned for .inpx filename
    async with _download_client(b"<html>captcha</html>", content_type="text/html") as html_client:
        with pytest.raises(ValueError, match="unexpected HTML response"):
            await fetch_project_data(
                data_root=tmp_path,
                project_id="vuzol",
                url="https://example.org/flibusta.inpx",
                client=html_client,
                validate_dns=False,
            )

    # 2. Exceeds max_bytes
    async with _download_client(b"x" * 2048) as big_client:
        with pytest.raises(ValueError, match="max_bytes"):
            await fetch_project_data(
                data_root=tmp_path,
                project_id="vuzol",
                url="https://example.org/archive.zip",
                max_bytes=512,
                client=big_client,
                validate_dns=False,
            )

    # 3. Private / non-HTTPS / traversal filenames rejected before HTTP
    with pytest.raises(ValueError, match="prohibited"):
        await fetch_project_data(
            data_root=tmp_path,
            project_id="vuzol",
            url="https://localhost/secret.zip",
            validate_dns=True,
        )
    with pytest.raises(ValueError, match="DNS hostname"):
        await fetch_project_data(
            data_root=tmp_path,
            project_id="vuzol",
            url="https://127.0.0.1/secret.zip",
            validate_dns=True,
        )
    with pytest.raises(ValueError, match="invalid target filename"):
        await fetch_project_data(
            data_root=tmp_path,
            project_id="vuzol",
            url="https://example.org/a.zip",
            filename="../../etc/passwd",
            validate_dns=False,
        )


def test_telegram_plan_card_renders_step_overrides() -> None:
    assert _format_item_override_line({}) is None
    rendered = _format_item_override_line(
        {
            "ordinal": 1,
            "worker_profile": "agy-a-neon",
            "target_node": "local",
            "batch_profile": "pi-opencode-go-a",
            "batch_max_concurrency": 32,
        }
    )
    assert rendered is not None
    assert "Запуск:" in rendered
    assert "agy-a-neon" in rendered
    assert "local" in rendered
    assert "batch: pi-opencode-go-a (x32)" in rendered
