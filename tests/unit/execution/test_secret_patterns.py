"""One list of secret formats, checked in both places that use it."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from devtools.sync_secret_patterns import RUNNER, SOURCE, split

from vuzol.execution.artifacts import ArtifactSecretError, ArtifactStore
from vuzol.execution.secret_patterns import SECRET_PATTERNS, redact_text

Redact = Callable[[str], str]

# Put together here, so that secret scanners do not take the samples for real ones.
BEGIN = "-----BEGIN OPENSSH " + "PRIVATE KEY-----"
END = "-----END OPENSSH " + "PRIVATE KEY-----"
BODY = "\n".join(["b3BlbnNzaC1rZXktdjEAAAAA" + "Qk1" * 15] * 3)
JWT = ".".join(
    ("eyJ" + "hbGciOiJIUzI1NiJ9", "eyJ" + "zdWIiOiIxMjM0NTYifQ", "dBjftJeZ4CVP" * 3)
)  # pragma: allowlist secret
WIREGUARD = "yAnz5TF+lXXJte14tji3zlMNq+hd2rYUIgJBgB3fBm" + "k="  # pragma: allowlist secret
TELEGRAM = "123456789:" + "AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw1"  # pragma: allowlist secret

# text -> what must not survive in it
SAMPLES = {
    "bearer": ("Authorization: Bearer " + "q7" * 12, "q7q7"),
    "bearer_json": ('{"Authorization": "Bearer ' + "q7" * 12 + '"}', "q7q7"),
    "jwt": (f"session {JWT} end", "dBjftJeZ4CVP"),
    "jwt_after_escape": (f"line\\n{JWT}", "dBjftJeZ4CVP"),
    "aws": ("id AKIA" + "Q7RT" * 4, "Q7RT"),
    "google": ("key AIza" + "Sy_4x-7" * 5, "Sy_4x-7"),
    "hugging_face": ("using hf_" + "aB3d" * 9, "aB3d"),
    "openai": ("using sk-" + "proj-aB3d" * 4, "aB3d"),
    "openai_after_escape": ("line\\nsk-" + "aB3d" * 8, "aB3d"),
    "github": ("using ghp_" + "aB3d" * 9, "aB3d"),
    "gitlab": ("using glpat-" + "aB3d" * 5, "aB3d"),
    "slack": ("using xoxb-" + "1234567890-aB3d" * 2, "aB3d"),
    "telegram": (f"bot {TELEGRAM}", "AAHdq"),
    "telegram_url": (f"https://api.telegram.org/bot{TELEGRAM}/getMe", "AAHdq"),
    "wireguard": (f"stray {WIREGUARD}", "yAnz5TF"),
    "wireguard_conf": (f"PrivateKey = {WIREGUARD}", "yAnz5TF"),
    "wireguard_tight": (f"PresharedKey={WIREGUARD}", "yAnz5TF"),
    "option": ("deploy --token hunterhunter --verbose", "hunter"),
    "option_equals": ("deploy --api-key=hunterhunter", "hunter"),
    "option_argv": ('["deploy", "--registry-token", "hunterhunter"]', "hunter"),
    "credentials": ("credentials: admin:hunter2", "hunter2"),
    "password": ("DB_PASSWORD=hunter2hunter2", "hunter2"),
    "url": ("https://user:hunter2@host/", "hunter2"),  # pragma: allowlist secret
    "url_slash": ("postgresql://user:hun/ter2@host/db", "ter2"),  # pragma: allowlist secret
    "url_at": ("postgresql://user:hun@ter/2x@host/db", "ter/2x"),  # pragma: allowlist secret
    "key": (f"{BEGIN}\n{BODY}\n{END}", "b3Blb"),
    "key_without_end": (f"{BEGIN}\n{BODY}", "b3Blb"),
    "key_without_begin": (f"{BODY}\n{END}", "b3Blb"),
    "key_without_begin_after_text": (f"last lines:\n{BODY}\n{END}", "b3Blb"),
    "key_in_field": (f"private_key: {BEGIN}\n{BODY}\n{END}", "b3Blb"),
    "key_padded": (f"{BEGIN}\n{'A' * 20_000}\n{BODY}\n{END}", "b3Blb"),
    "key_padded_without_end": (f"{BEGIN}\n{'A' * 20_000}\n{BODY}", "b3Blb"),
}

# What the server operations and the workers print every day.
ORDINARY = f"""\
Filesystem      Size  Used Avail Use% Mounted on
/dev/sda1        38G   30G  5.7G  85% /
/opt/vuzol/releases/811e170d8cb9f0a1b2c3d4e5f60718293a4b5c6d
vuzol sha256:{"9e97b769" * 8} 658MB
registry.local:5000/vuzol-sandbox@sha256:{"9e97b769" * 8}
docker://registry.local:5000/vuzol/sandbox@sha256:{"9e97b769" * 8}
https://registry.npmjs.org:443/@scope/package@1.2.3
https://github.com/openai/codex.git
"integrity": "sha512-{"Ab3+" * 21}Zw=="
"integrity": "sha256-{"Ab3+" * 10}Ab0="
golang.org/x/net v0.1.0 h1:{"Ab3+" * 10}Ab0=
vuzol-disk-pressure-cleanup-weekly.service loaded active running
settings.hf_token_reference and settings.hf_namespace
1735300000:{"9e97b769" * 5}
max_tokens: 4096, "input_tokens": 12345678
gcp: Docker 29.3.0 up 3 days, 0 restarts
"""

HOSTILE = {
    "blank_lines": "\n",
    "spaces": " ",
    "begin": BEGIN + "\n",
    "begin_inline": BEGIN,
    "end": END + "\n",
    "body": BODY + "\n",
    "body_crlf": BODY.replace("\n", "\r\n") + "\r\n",
    "body_after_text": "x.\nAAAA\n",
    "jwt_start": "eyJ",
    "jwt_part": "eyJaaaaaaaa.",
    "url_start": "://",
    "url_user": "://a:",
    "url_colons": "://" + ":" * 300,
    "option": "--token",
    "option_parts": "--a-a-a-a-",
    "dashes": "-",
    "label": "token=",
    "label_spaces": "token    ",
    "label_call": "token=a1aaaaaaaaaa(",
    "bearer": "authorization : bearer ",
    "digits": "1",
    "letters": "a",
    "escapes": "\\n",
}


@pytest.fixture(params=["artifacts", "ops_runner"])
def redact(request: pytest.FixtureRequest, tmp_path: Path) -> Redact:
    if request.param == "artifacts":
        store = ArtifactStore(tmp_path / "artifacts", max_bytes=1000, retention_days=1)
        return lambda text: store.redact(text.encode())[0].decode()

    # The runner's own script, as the shell passes it to Python.
    function = RUNNER.read_text().partition("\nrender() {\n")[2]
    render = function.partition("<<'PY'\n")[2].partition("\nPY\n")[0]

    def run(text: str) -> str:
        (tmp_path / "raw").write_bytes(text.encode())
        subprocess.run(
            ["python3", "-I", "-", str(tmp_path)], input=render, text=True, timeout=60, check=True
        )
        return (tmp_path / "plain").read_text()

    return run


@pytest.mark.parametrize("name", SAMPLES)
def test_every_secret_format_is_hidden(redact: Redact, name: str) -> None:
    text, secret = SAMPLES[name]
    assert secret in text
    assert secret not in redact(f"before.\n{text}\nafter.\n")
    assert secret not in redact(text)


def test_ordinary_output_is_left_alone(redact: Redact) -> None:
    assert redact(ORDINARY).strip() == ORDINARY.strip()


@pytest.mark.parametrize("name", HOSTILE)
def test_hostile_input_takes_linear_time(redact: Redact, name: str) -> None:
    unit = HOSTILE[name]
    text = unit * (65_536 // len(unit))
    started = time.perf_counter()
    redact(text)
    assert time.perf_counter() - started < 1.0


def test_ops_runner_carries_the_same_patterns() -> None:
    _before, expected, _after = split(SOURCE.read_text())
    before, embedded, after = split(RUNNER.read_text())
    assert embedded == expected, "run: python -m devtools.sync_secret_patterns"
    assert "\nrender() {\n" in before and "for pattern in SECRET_PATTERNS:" in after
    # The block needs nothing else from the module, and defines what the module exports.
    scope: dict[str, object] = {}
    exec(embedded, scope)  # noqa: S102
    assert scope["SECRET_PATTERNS"] == SECRET_PATTERNS


def test_redacted_json_stays_valid() -> None:
    document = {
        "credentials": "admin:hunter2",  # pragma: allowlist secret
        "log": f'api_key: "{"aB3d" * 3}"\nAuthorization: Bearer {"q7" * 12}\n',
        "dsn": "postgresql://user:hun/ter2@host/db",  # pragma: allowlist secret
        "argv": ["deploy", "--token", "hunterhunter"],
        "status": "ok",
    }
    redacted = redact_text(json.dumps(json.dumps(document)))
    parsed = json.loads(json.loads(redacted))
    assert parsed["status"] == "ok" and parsed["argv"][:2] == ["deploy", "--token"]
    assert not [word for word in ("hunter", "ter2", "aB3d", "q7q7") if word in redacted]


CODE = f"""\
+password = os.environ["DB_PASSWORD"]
+token: str = Field(default=None)
+secret = sha256(value).hexdigest()
+api_key = settings.api_keys[0]
+token_reference: env:HF_TOKEN_2
+    "integrity": "sha512-{"Ab3+" * 21}Zw=="
"""


def test_ordinary_code_is_neither_rejected_nor_changed(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "artifacts", max_bytes=1000, retention_days=1)
    store.reject_secrets(CODE.encode())
    assert store.redact(CODE.encode()) == (CODE.encode(), None)


@pytest.mark.parametrize("name", ["aws", "github", "openai", "bearer", "key", "key_without_end"])
def test_unmistakable_secrets_still_reject_a_diff(tmp_path: Path, name: str) -> None:
    store = ArtifactStore(tmp_path / "artifacts", max_bytes=1000, retention_days=1)
    with pytest.raises(ArtifactSecretError):
        store.reject_secrets(SAMPLES[name][0].encode())


@pytest.mark.parametrize("name", ["option", "password", "google", "wireguard"])
def test_what_only_resembles_a_secret_does_not_reject_a_diff(tmp_path: Path, name: str) -> None:
    store = ArtifactStore(tmp_path / "artifacts", max_bytes=1000, retention_days=1)
    store.reject_secrets(SAMPLES[name][0].encode())
