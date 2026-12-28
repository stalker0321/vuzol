"""Copy the shared secret patterns into the host's ops runner, which cannot import them."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src/vuzol/execution/secret_patterns.py"
RUNNER = ROOT / "deploy/production/vuzol-ops-runner.sh"
BEGIN = "# BEGIN SHARED SECRET PATTERNS\n"
END = "# END SHARED SECRET PATTERNS\n"


def split(text: str) -> tuple[str, str, str]:
    """What precedes the shared block, the block, and what follows it."""
    if text.count(BEGIN) != 1 or text.count(END) != 1:
        raise ValueError("expected exactly one shared secret pattern block")
    before, rest = text.split(BEGIN)
    block, after = rest.split(END)
    return before, block, after


def main() -> None:
    _before, block, _after = split(SOURCE.read_text(encoding="utf-8"))
    before, _old, after = split(RUNNER.read_text(encoding="utf-8"))
    RUNNER.write_text(f"{before}{BEGIN}{block}{END}{after}", encoding="utf-8")


if __name__ == "__main__":
    main()
