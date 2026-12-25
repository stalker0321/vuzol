"""Each console entrypoint must load without pytest's pre-imported modules."""

import os
import subprocess
import sys
import tomllib
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ENTRYPOINTS = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["scripts"]


Result = subprocess.CompletedProcess[str]


def _fresh_process(target: str) -> Result:
    return subprocess.run(
        [
            sys.executable,
            "-c",
            "import importlib, sys; "
            "module, _, name = sys.argv[1].partition(':'); "
            "loaded = importlib.import_module(module); "
            "assert not name or callable(getattr(loaded, name))",
            target,
        ],
        cwd=ROOT,
        env={
            **os.environ,
            "PYTHONPATH": str(ROOT / "src"),
            "PYTHONDONTWRITEBYTECODE": "1",
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


@pytest.fixture(scope="module")
def imports(request: pytest.FixtureRequest) -> Iterator[dict[str, Future[Result]]]:
    """Each selected target in its own interpreter, a few interpreters at a time."""
    targets = [
        str(item.callspec.params["target"])
        for item in request.session.items
        if isinstance(item, pytest.Function) and item.path == request.path
    ]
    pool = ThreadPoolExecutor(max_workers=min(4, os.cpu_count() or 1))
    try:
        yield {target: pool.submit(_fresh_process, target) for target in targets}
    finally:
        pool.shutdown(cancel_futures=True)


@pytest.mark.parametrize("target", ENTRYPOINTS.values(), ids=ENTRYPOINTS.keys())
def test_entrypoint_imports_in_a_fresh_process(
    target: str, imports: dict[str, Future[Result]]
) -> None:
    assert ":" in target
    result = imports[target].result()
    assert result.returncode == 0, result.stderr


# Backlog 2026-10-24: importing a leadership module first hit the cycle
# leadership.persistence -> storage -> providers -> discussion.service.
@pytest.mark.parametrize("target", ["vuzol.leadership.persistence", "vuzol.discussion.service"])
def test_module_imports_first_in_a_fresh_process(
    target: str, imports: dict[str, Future[Result]]
) -> None:
    result = imports[target].result()
    assert result.returncode == 0, result.stderr
