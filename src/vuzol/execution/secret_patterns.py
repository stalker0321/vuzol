"""The one list of secret formats hidden from stored and sent text.

``deploy/production/vuzol-ops-runner.sh`` runs on the host without this package, so it carries
a copy of the block between the markers. After a change here run
``python -m devtools.sync_secret_patterns``; a test compares the two.

Every pattern must stay linear on hostile input: a repeat is either bounded, or the text it
scans cannot be scanned again from a later start. A group named ``label`` stays readable.
"""

import re

# BEGIN SHARED SECRET PATTERNS
# Unmistakable formats: a diff that contains one is rejected, not only redacted.
REJECTED_SECRET_PATTERNS = (
    r"AKIA[0-9A-Z]{16}",
    r"(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})",
    # Not inside a word ("disk-..."), but right after an escape such as \n or %3D.
    r"(?:(?<![A-Za-z0-9])|(?<=\\[nrt])|(?<=%[0-9A-Fa-f]{2}))sk-[A-Za-z0-9_-]{20,}",
    r"(?P<label>(?i:authorization\s*:\s*bearer\s+))[A-Za-z0-9._~+/-]{20,}",
    # The body never runs into the next BEGIN. A key without END, or padded beyond 16 KB,
    # is hidden for 16 KB and then for as long as the text still looks like a key.
    (
        r"-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"(?:(?:(?!-----BEGIN )[\s\S]){0,16384}?-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"|(?:(?!-----BEGIN )[\s\S]){0,16384}[A-Za-z0-9+/=\\\s]*"
        r"(?:-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----)?)"
    ),
)
# Hidden wherever they appear, but no reason to refuse a diff: public web keys, test
# fixtures and checksums can look the same.
SECRET_PATTERNS = (
    *REJECTED_SECRET_PATTERNS,
    # The rest of a key whose BEGIN was cut off. It starts only at the first line of a body.
    (
        r"(?:\A|(?<=[^A-Za-z0-9+/=\r\n]\n))(?:[A-Za-z0-9+/=]+[\r\n]{1,2})+"
        r"-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----"
    ),
    r"AIza[A-Za-z0-9_-]{35}",
    r"hf_[A-Za-z0-9]{30,}",
    r"(?:glpat-|tskey-|xox[a-z]-)[A-Za-z0-9_-]{16,}",
    # JWT
    (
        r"(?:(?<![A-Za-z0-9_-])|(?<=\\[nrt]))"
        r"eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"
    ),
    # Telegram bot token, also as /bot<token>/ in a URL; longer runs are hashes.
    r"(?<![0-9])[0-9]{6,12}:[A-Za-z0-9_-]{35}(?![A-Za-z0-9_-])",
    # WireGuard key: 32 bytes in base64. Not sha256-... and h1:... checksums of lock files.
    (
        r"(?:(?<![A-Za-z0-9+/-])|(?<=\\[nrt]))(?<!h1:)"
        r"[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=(?![A-Za-z0-9+/=])"
    ),
    (
        r"(?P<label>(?i:authorization\\{0,3}[\"']?[ \t]*[:=][ \t]*\\{0,3}[\"']?"
        r"(?:bearer|basic|token)[ \t]+))[A-Za-z0-9._~+/=-]{8,}"
    ),
    # --token VALUE, --api-key=VALUE, "--token", "VALUE"
    (
        r"(?P<label>(?<![A-Za-z0-9-])--(?:[a-z0-9]{1,30}-){0,4}"
        r"(?:token|password|passwd|secret|(?:api|access|private)-?key|credentials?)"
        r"(?:=|[ \t]{1,8}|\\{0,3}[\"'],[ \t]?\\{0,3}[\"'])[\"']?)(?![-$<{(\[]|id=)[^\s\"'\\,]{4,}"
    ),
    # A named value, if it looks random (letters and digits): code and JSON stay intact.
    (
        r"(?P<label>(?i:(?:private|pre-?shared|secret|api|access)[ _-]?key|password|passwd"
        r"|secret|token|credentials?)\\{0,3}[\"']?[ \t]*[:=][ \t]*\\{0,3}[\"']?)"
        r"(?!(?:env|file):|/(?:etc|home|opt|root|run|srv|tmp|usr|var)/)"
        r"(?=[!#%&*+./:=?@^_~A-Za-z-]{0,80}[0-9])(?=[!#%&*+./:=?@^_~0-9-]{0,80}[A-Za-z])"
        r"[!#%&*+./:=?@^_~A-Za-z0-9-]{8,}(?![A-Za-z0-9_(\[])"
    ),
    # Password in a URL, which may itself contain / or @. host:port/path@x is not one.
    (
        r"(?P<label>://[!#-.0-9;-~]{0,256}:)(?![0-9]{1,5}/)"
        r"(?:(?!://)[!#-~]){1,1024}(?=@)"
    ),
)
# END SHARED SECRET PATTERNS


def hide_secrets[T: (str, bytes)](pattern: re.Pattern[T], text: T, hidden: T) -> tuple[T, int]:
    """Replace every match, keeping its ``label``; returns the text and how many there were."""

    def replacement(match: re.Match[T]) -> T:
        label = match.groupdict().get("label")
        return hidden if label is None else label + hidden

    return pattern.subn(replacement, text)


def redact_text(text: str) -> str:
    for pattern in SECRET_PATTERNS:
        text, _count = hide_secrets(re.compile(pattern), text, "[REDACTED]")
    return text
