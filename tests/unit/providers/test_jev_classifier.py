"""Unit tests for the Jev classifier (override authorization and fetch assessment)."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr

from vuzol.config.settings import ExecutionNode
from vuzol.execution.data_fetch import evaluate_fetch_nodes
from vuzol.providers.jev_classifier import (
    FetchSourceAssessment,
    classify_fetch_source,
    classify_override_authorization,
)


def _mock_client(answers: dict[str, object], status_code: int = 200) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer sk-jev-test"
        return httpx.Response(status_code=status_code, json={"answers": answers})

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


@pytest.mark.anyio
async def test_override_authorization_uses_defaults_jev_and_fallback() -> None:
    # 1. execution_defaults short-circuits without HTTP call
    auth_defaults = await classify_override_authorization(
        "do normal work",
        execution_defaults={
            "worker_profile": "agy-a-neon",
            "target_node": "gcp",
            "batch_profile": "pi-opencode-go-a",
        },
        jev_credential=SecretStr("sk-jev-test"),
    )
    assert auth_defaults.allow_worker is True
    assert auth_defaults.allow_node is True
    assert auth_defaults.allow_batch is True
    assert auth_defaults.source == "execution_defaults"

    # 2. Jev explicit answers (abstain / no fail closed)
    client = _mock_client(
        {
            "allow_worker_override": {"choice": "yes"},
            "allow_node_override": {"choice": "no"},
            "allow_batch_override": {"choice": "abstain"},
        }
    )
    async with client:
        auth_jev = await classify_override_authorization(
            "напиши это неоном",
            jev_credential=SecretStr("sk-jev-test"),
            client=client,
        )
    assert auth_jev.allow_worker is True
    assert auth_jev.allow_node is False
    assert auth_jev.allow_batch is False
    assert auth_jev.source == "jev"

    # 3. Keyword fallback when no Jev credential
    auth_kw = await classify_override_authorization(
        "разбей опусом и прогони батч-режимом на нл тачке",
        jev_credential=None,
    )
    assert auth_kw.allow_worker is True
    assert auth_kw.allow_node is True
    assert auth_kw.allow_batch is True
    assert auth_kw.source == "keyword_fallback"

    auth_plain = await classify_override_authorization(
        "почини пагинацию на главной",
        jev_credential=None,
    )
    assert auth_plain.allow_worker is False
    assert auth_plain.allow_node is False
    assert auth_plain.allow_batch is False


@pytest.mark.anyio
async def test_fetch_source_classification_and_node_policy() -> None:
    # 1. Well-known trusted host needs no Jev HTTP call
    gh = await classify_fetch_source("https://github.com/org/repo/releases/download/v1/data.zip")
    assert gh.trust_tier == "trusted_public"
    assert gh.geo_sensitivity == "none"
    assert gh.source == "trusted_allowlist"

    # 2. Without credential fails closed to abstain
    no_cred = await classify_fetch_source("https://flibusta.is/sql/flibusta.inpx")
    assert no_cred.trust_tier == "abstain"
    assert no_cred.geo_sensitivity == "abstain"

    # 3. Jev classifies shadow/RU source and node policy evaluates GCP & UA/home nodes
    client = _mock_client(
        {
            "trust_tier": "risky_or_restricted",
            "geo_sensitivity": "ru_origin",
        }
    )
    async with client:
        flibusta = await classify_fetch_source(
            "https://flibusta.is/sql/flibusta.inpx",
            "Flibusta book catalog index",
            jev_credential=SecretStr("sk-jev-test"),
            client=client,
        )
    assert flibusta.trust_tier == "risky_or_restricted"
    assert flibusta.geo_sensitivity == "ru_origin"

    nodes = (
        ExecutionNode(
            id="gcp",
            docker_socket=Path("/run/user/994/vuzol-node-gcp.sock"),
            fetch_policy="trusted_only",
            geo_region="eu",
        ),
        ExecutionNode(
            id="ukr-vps",
            docker_socket=Path("/run/user/994/vuzol-node-ua.sock"),
            fetch_policy="home",
            geo_region="ua",
        ),
        ExecutionNode(
            id="msi-workstation",
            docker_socket=Path("/run/user/994/vuzol-node-msi.sock"),
            fetch_policy="home",
            geo_region="eu",
        ),
    )
    verdict = evaluate_fetch_nodes(flibusta, nodes)
    assert verdict["requires_confirmation"] is True
    assert [n["id"] for n in verdict["recommended_nodes"]] == ["msi-workstation"]
    blocked_ids = {n["id"]: n["reason"] for n in verdict["blocked_nodes"]}
    assert "gcp" in blocked_ids
    assert "trusted_only" in blocked_ids["gcp"]
    assert "ukr-vps" in blocked_ids
    assert "RU" in blocked_ids["ukr-vps"]
    assert "local" in blocked_ids

    # Trusted public source works on all nodes
    verdict_ok = evaluate_fetch_nodes(
        FetchSourceAssessment(trust_tier="trusted_public", geo_sensitivity="none", source="test"),
        nodes,
    )
    assert verdict_ok["requires_confirmation"] is False
    assert len(verdict_ok["recommended_nodes"]) == 4
    assert verdict_ok["blocked_nodes"] == []
