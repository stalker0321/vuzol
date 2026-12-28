"""Named egress profiles and the server-side limits of external compute."""

from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from vuzol.config.egress_profiles import EGRESS_PROFILES, EgressProfileError, egress_profile
from vuzol.config.settings import ComputeSettings

BASE: dict[str, Any] = {
    "hf_namespace": "me-org",
    "hf_bucket": "me-org/results",
    "hf_token_reference": "file:hf-jobs",
}


def test_profiles_are_exact_public_names_without_a_wildcard() -> None:
    assert {"huggingface-read", "pypi-read"} <= EGRESS_PROFILES.keys()
    required = {
        "huggingface.co",
        "hf.co",
        "cdn-lfs.huggingface.co",
        "cdn-lfs-us-1.huggingface.co",
    }
    assert required <= set(egress_profile("huggingface-read").hosts)
    assert egress_profile("pypi-read").hosts == ("pypi.org", "files.pythonhosted.org")
    for profile in EGRESS_PROFILES.values():
        assert profile.hosts
        for host in profile.hosts:
            assert "*" not in host and "." in host and host == host.lower()


@pytest.mark.parametrize("name", ["", "any", "*", "open-internet", "huggingface.co", "PYPI-READ"])
def test_unknown_profile_is_refused(name: str) -> None:
    with pytest.raises(EgressProfileError):
        egress_profile(name)


@pytest.mark.parametrize(
    ("url", "allowed"),
    [
        ("https://huggingface.co/a/b", True),
        ("https://HuggingFace.co:443/a", True),
        ("http://huggingface.co/a", False),
        ("https://huggingface.co:8443/a", False),
        ("https://huggingface.co.evil.example/a", False),
        ("https://evil.huggingface.co/a", False),
        ("https://huggingface.co@evil.example/a", False),
        ("https://user:pw@huggingface.co/a", False),  # pragma: allowlist secret
        ("https://pypi.org/simple", False),
        ("https://169.254.169.254/latest", False),
        ("https://huggingface.co:bad/", False),
    ],
)
def test_only_https_on_an_exact_host_is_allowed(url: str, allowed: bool) -> None:
    assert egress_profile("huggingface-read").allows(url) is allowed


def test_compute_limits_are_closed_by_default() -> None:
    settings = ComputeSettings(**BASE)
    assert settings.accept_unenforced_egress is False
    assert settings.secrets == {} and settings.max_spend_usd == Decimal(20)


@pytest.mark.parametrize(
    "changes",
    [
        # The token that starts jobs could start more of them from inside one.
        {"secrets": {"hf_token": "file:hf-jobs"}},
        {"secrets": {"HF_TOKEN": "file:x"}},
        {"secrets": {"hf_token": "hf_plainvalue"}},
        {"hf_token_reference": "hf_plainvalue"},
        {"hf_namespace": "../x"},
        {"hf_bucket": "no-slash"},
        {"max_spend_usd": 0},
        {"unknown": 1},
    ],
)
def test_unsafe_compute_settings_are_refused(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ComputeSettings(**{**BASE, **changes})
