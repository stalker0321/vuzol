"""File-based queue of one pending production deploy.

While ``pending.json`` exists the executor starts no new coding sandboxes, and the
host deploy runner installs the commit once the running ones have finished.
"""

import os
import re
import tempfile
from pathlib import Path

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

DEFAULT_QUEUE_DIR = Path("/var/lib/vuzol/deploy")
QUEUE_DIR_ENV = "VUZOL_DEPLOY_QUEUE_DIR"
PENDING_FILE = "pending.json"

# A full SHA or a plain ref name: no leading dash, no "..", no revision operators.
_GIT_REF = re.compile(r"(?![-./])(?!.*\.\.)(?!.*//)[A-Za-z0-9._/-]{1,200}(?<![./])")


class DeployRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    commit_sha: str
    requested_by_user_id: int
    requested_at: str
    chat_id: int | None = None
    thread_id: int | None = None
    source: str = "telegram"

    @field_validator("commit_sha")
    @classmethod
    def _valid_ref(cls, value: str) -> str:
        if _GIT_REF.fullmatch(value) is None:
            raise ValueError("invalid git ref")
        return value


def deploy_queue_dir(queue_dir: Path | None = None) -> Path:
    if queue_dir is not None:
        return queue_dir
    override = os.environ.get(QUEUE_DIR_ENV)
    return Path(override) if override else DEFAULT_QUEUE_DIR


def is_deploy_draining(queue_dir: Path | None = None) -> bool:
    return (deploy_queue_dir(queue_dir) / PENDING_FILE).exists()


def read_pending_deploy(queue_dir: Path | None = None) -> DeployRequest | None:
    """Return the queued request, or ``None`` when it is missing or malformed."""

    try:
        content = (deploy_queue_dir(queue_dir) / PENDING_FILE).read_bytes()
        return DeployRequest.model_validate_json(content)
    except (FileNotFoundError, ValidationError):
        return None


def enqueue_deploy(req: DeployRequest, queue_dir: Path | None = None) -> Path:
    directory = deploy_queue_dir(queue_dir)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / PENDING_FILE
    descriptor, temporary = tempfile.mkstemp(dir=directory, prefix=".pending-", suffix=".tmp")
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            # mkstemp creates 0600; the executor user must be able to read the request.
            os.fchmod(handle.fileno(), 0o644)
            handle.write(req.model_dump_json())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return target


def clear_pending_deploy(queue_dir: Path | None = None) -> bool:
    path = deploy_queue_dir(queue_dir) / PENDING_FILE
    existed = path.exists()
    path.unlink(missing_ok=True)
    return existed
