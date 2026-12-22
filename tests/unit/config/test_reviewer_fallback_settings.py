"""Reviewer fallbacks use the nested environment JSON settings boundary."""

from vuzol.config.settings import Settings


def test_reviewer_fallbacks_default_to_none() -> None:
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert settings.execution.reviewer_fallback_profile_ids == ()


def test_reviewer_fallbacks_parse_nested_env_json(monkeypatch) -> None:
    monkeypatch.setenv(
        "VUZOL_EXECUTION__REVIEWER_FALLBACK_PROFILE_IDS", '["agy-a-helium","pi-opencode-go-a"]'
    )
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    assert settings.execution.reviewer_fallback_profile_ids == (
        "agy-a-helium",
        "pi-opencode-go-a",
    )
