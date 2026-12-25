"""Run the test suite in parallel pytest processes, using only locked dependencies.

    python -m devtools.parallel_tests [-n PROCESSES] [PATH ...] [-- PYTEST_ARGUMENT ...]

Test files are split between the processes. Integration tests reset their database and
disconnect its other users before every test, so each process gets its own copy of
VUZOL_TEST_DATABASE_DSN; the copies are dropped at the end. Coverage is not measured.
"""

from __future__ import annotations

import argparse
import contextlib
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

ROOT = Path(__file__).resolve().parents[1]
DSN_VARIABLE = "VUZOL_TEST_DATABASE_DSN"
# An integration test takes about this many times longer than a unit test.
INTEGRATION_WEIGHT = 20
NO_TESTS_COLLECTED = 5


def split(paths: list[Path], processes: int) -> list[list[Path]]:
    """Give each file, heaviest first, to the least loaded process."""
    files = {
        file
        for path in paths
        for file in ([path] if path.is_file() else sorted(path.rglob("test_*.py")))
    }

    def weight(file: Path) -> int:
        tests = len(re.findall(r"^(?:async )?def test_", file.read_text(), re.MULTILINE))
        return tests * (INTEGRATION_WEIGHT if "integration" in file.parts else 1)

    shards: list[list[Path]] = [[] for _ in range(processes)]
    loads = [0] * processes
    for load, file in sorted(((weight(file), file) for file in files), reverse=True):
        lightest = loads.index(min(loads))
        shards[lightest].append(file)
        loads[lightest] += load
    return [sorted(shard) for shard in shards if shard]


@contextlib.contextmanager
def databases(dsn: str | None, count: int) -> Iterator[list[str | None]]:
    """A copy of the migrated test database for each process."""
    if dsn is None:
        yield [None] * count
        return
    source = str(conninfo_to_dict(dsn)["dbname"])
    names = [f"{source}_{os.getpid()}_{index}" for index in range(count)]
    base, _, query = dsn.partition("?")
    prefix = base.rpartition("/")[0]
    created: list[str] = []
    with psycopg.connect(dsn, dbname="postgres", autocommit=True) as admin:
        try:
            for name in names:
                admin.execute(
                    sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                        sql.Identifier(name), sql.Identifier(source)
                    )
                )
                created.append(name)
            yield [f"{prefix}/{name}" + (f"?{query}" if query else "") for name in names]
        finally:
            for name in created:
                admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


def run(shards: list[list[Path]], dsns: list[str | None], arguments: list[str]) -> int:
    with tempfile.TemporaryDirectory(prefix="vuzol-tests-") as directory:
        logs = [Path(directory) / f"{index}.log" for index in range(len(shards))]
        running: list[subprocess.Popen[bytes]] = []
        try:
            for shard, dsn, log in zip(shards, dsns, logs, strict=True):
                environment = dict(os.environ)
                if dsn is not None:
                    environment[DSN_VARIABLE] = dsn
                command = [sys.executable, "-m", "pytest", "--no-cov", "-q"]
                command += ["-p", "no:cacheprovider", *arguments, *map(str, shard)]
                with log.open("wb") as output:
                    running.append(
                        subprocess.Popen(  # noqa: S603
                            command, cwd=ROOT, env=environment, stdout=output, stderr=output
                        )
                    )
            codes = [process.wait() for process in running]
        finally:
            for process in running:
                if process.poll() is None:
                    process.terminate()
                    process.wait()
        for index, (code, log) in enumerate(zip(codes, logs, strict=True)):
            output_text = log.read_text(errors="replace").rstrip()
            failed = code not in {0, NO_TESTS_COLLECTED}
            shown = output_text if failed or arguments else output_text.rpartition("\n")[2]
            print(f"[{index + 1}/{len(codes)}] {shown}")
    if all(code == NO_TESTS_COLLECTED for code in codes):
        return NO_TESTS_COLLECTED
    return next((code for code in codes if code not in {0, NO_TESTS_COLLECTED}), 0)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-n", "--processes", type=int, default=os.cpu_count() or 1)
    parser.add_argument("paths", nargs="*", type=Path, default=[ROOT / "tests"])
    own, extra = sys.argv[1:], []
    if "--" in own:
        separator = own.index("--")
        own, extra = own[:separator], own[separator + 1 :]
    options = parser.parse_args(own)
    paths = [path.resolve() for path in options.paths]
    if missing := [str(path) for path in paths if not path.exists()]:
        parser.error(f"no such path: {', '.join(missing)}")
    shards = split(paths, max(1, options.processes))
    if not shards:
        parser.error("no test files found")
    # Unwind on termination too, so the processes stop and the database copies are dropped.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(128 + signal.SIGTERM))
    started = time.monotonic()
    with databases(os.getenv(DSN_VARIABLE), len(shards)) as dsns:
        code = run(shards, dsns, extra)
    print(f"{len(shards)} processes, {time.monotonic() - started:.1f}s")
    raise SystemExit(code)


if __name__ == "__main__":
    main()
