"""Official CLI profiles keep the existing isolated serialized-account contract."""

import pytest
from tests.unit.providers.test_pi_adapter import profile

from vuzol.config.models import AccountConfig, ProviderProfileConfig, supported_profile
from vuzol.config.revision import content_revision
from vuzol.config.settings import ResearchModelChoice
from vuzol.projects.model_matrix import ModelAssignment


@pytest.mark.parametrize("provider", ["claude", "agy"])
def test_cli_oauth_account_and_profile_registration(provider):
    account = AccountConfig.model_validate(
        {
            "id": provider,
            "service": provider,
            "provider": provider,
            "launch_mode": "cli",
            "auth_method": "cli_oauth",
            "auth_owner": "serialized_cli",
            "runtime_identity": provider,
            "state_directory": f"/var/lib/vuzol/{provider}",
        }
    )
    configured = ProviderProfileConfig.model_validate(
        {
            **profile().model_dump(),
            "provider": provider,
            "model_reasoning_effort": "none" if provider == "agy" else "max",
        }
    )
    assert supported_profile(configured)
    assert account.concurrency_limit == 1
    assignment = ModelAssignment(
        profile_id=configured.id,
        model=configured.model,
        reasoning_effort=configured.model_reasoning_effort,
        content_revision=content_revision(configured),
    )
    assert assignment.reasoning_effort == configured.model_reasoning_effort
    choice = ResearchModelChoice(
        profile_id=configured.id, reasoning_effort=configured.model_reasoning_effort
    )
    assert choice.reasoning_effort == configured.model_reasoning_effort
