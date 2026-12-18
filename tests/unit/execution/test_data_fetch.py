"""Unit tests for safe host-side data fetching and Telegram override projection."""

from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path

import httpx
import pytest

from vuzol.execution.data_fetch import fetch_project_data, summarize_project_inputs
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


def _inputs(tmp_path: Path) -> Path:
    inputs = tmp_path / "proj" / "inputs"
    inputs.mkdir(parents=True)
    return inputs


def test_summarize_inputs_missing_dir(tmp_path: Path) -> None:
    assert summarize_project_inputs(tmp_path, "nope") == []


def test_summarize_inputs_inpx_shows_schema(tmp_path: Path) -> None:
    inputs = _inputs(tmp_path)
    with zipfile.ZipFile(inputs / "lib.inpx", "w") as archive:
        archive.writestr("structure.info", "AUTHOR;GENRE;TITLE;SERIES")
        archive.writestr("version.info", "20240101")
        archive.writestr("a.inp", "Ivanov:;sf;Book;;\nPetrov:;sf;Other;;\nthird\n")
        archive.writestr("b.inp", "x")
    (inputs / "lib.inpx.meta.json").write_text(json.dumps({"source_url": "https://x.org/lib.inpx"}))
    [entry] = summarize_project_inputs(tmp_path, "proj")
    assert entry["sandbox_path"] == "/data/inputs/lib.inpx"
    assert entry["source_url"] == "https://x.org/lib.inpx"
    summary = entry["summary"]
    assert "4 entries" in summary
    assert ".inp=2" in summary
    assert "AUTHOR;GENRE;TITLE;SERIES" in summary
    assert "Ivanov:;sf;Book" in summary
    assert "third" not in summary


def test_summarize_inputs_csv_and_jsonl_skip_sidecars(tmp_path: Path) -> None:
    inputs = _inputs(tmp_path)
    (inputs / "a.csv").write_text("\n".join(f"col{i},v" for i in range(50)))
    (inputs / "b.jsonl").write_text('{"k": 1}\n{"k": 2}\n{"k": 3}\n')
    (inputs / "c.json").write_text('{"alpha": 1, "beta": 2}')
    (inputs / "a.csv.meta.json").write_text("not json")
    entries = summarize_project_inputs(tmp_path, "proj")
    assert [e["name"] for e in entries] == ["a.csv", "b.jsonl", "c.json"]
    assert "col4" in entries[0]["summary"] and "col5" not in entries[0]["summary"]
    assert len(entries[0]["summary"]) <= 400
    assert entries[1]["summary"] == '{"k": 1} | {"k": 2}'
    assert entries[2]["summary"] == "object keys: alpha, beta"
    assert "source_url" not in entries[0]
    assert len(summarize_project_inputs(tmp_path, "proj", max_files=2)) == 2


def test_summarize_inputs_corrupt_zip_does_not_raise(tmp_path: Path) -> None:
    inputs = _inputs(tmp_path)
    (inputs / "bad.zip").write_bytes(b"PK\x03\x04garbage")
    (inputs / "bad.json").write_text("{broken")
    entries = summarize_project_inputs(tmp_path, "proj")
    assert [e["name"] for e in entries] == ["bad.json", "bad.zip"]
    assert all(e["summary"] for e in entries)
