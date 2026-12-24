"""Named sets of hosts an external job may be approved for. There is no "any host" profile.

A profile is exact host names over HTTPS: no wildcards, ports, addresses or plain HTTP. The
owner approves one by name for one run, with its hosts shown on the card.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlsplit


class EgressProfileError(ValueError):
    """The requested profile does not exist."""


@dataclass(frozen=True, slots=True)
class EgressProfile:
    name: str
    hosts: tuple[str, ...]

    def allows(self, url: str) -> bool:
        """An HTTPS URL without credentials on one of the exact hosts."""
        try:
            parts = urlsplit(url)
            port = parts.port
        except ValueError:
            return False
        return (
            parts.scheme == "https"
            and parts.username is None
            and parts.password is None
            and port in {None, 443}
            and parts.hostname in self.hosts
        )


_HUGGINGFACE = (
    "huggingface.co",
    "hf.co",
    "cdn-lfs.huggingface.co",
    "cdn-lfs-us-1.huggingface.co",
    # Where the Hub redirects downloads of large files today.
    "cdn-lfs-us-1.hf.co",
    "us.aws.cdn.hf.co",
    "us.gcp.cdn.hf.co",
    "cas-bridge.xethub.hf.co",
    "cas-server.xethub.hf.co",
    "transfer.xethub.hf.co",
)
_PYPI = ("pypi.org", "files.pythonhosted.org")

EGRESS_PROFILES: dict[str, EgressProfile] = {
    profile.name: profile
    for profile in (
        EgressProfile("huggingface-read", _HUGGINGFACE),
        EgressProfile("pypi-read", _PYPI),
        # Training scripts usually install packages and load a model in one run.
        EgressProfile("huggingface-pypi-read", _HUGGINGFACE + _PYPI),
    )
}


def egress_profile(name: str) -> EgressProfile:
    profile = EGRESS_PROFILES.get(name)
    if profile is None:
        raise EgressProfileError(f"unknown egress profile: {name[:60]}")
    return profile
