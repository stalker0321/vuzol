"""What the real executor handler records about /data/outputs and about a worker that gave up."""

import asyncio
import subprocess

import pytest
from sqlalchemy import select

from ._test_routing_helpers import (
    AdapterRegistry,
    FakeAdapter,
    LocalGit,
    NormalizedUsage,
    ProjectConfig,
    ProviderErrorCategory,
    ProviderFailure,
    ProviderResult,
    ProviderResultStatus,
    ProviderStepHandler,
    RoutedWorkflowWorker,
    Run,
    ScopedSecretResolver,
    Step,
    StepStatus,
    Task,
    TaskStatus,
    WorktreeService,
    bundle,
    executor_provider_handlers,
    profile,
    seed_provider_step,
    storage,
    synchronize_profiles,
)

pytestmark = pytest.mark.postgresql


class _Access:
    async def revoke(self) -> None: ...


@pytest.mark.parametrize("case", ["delivered", "retried", "blocked"])
def test_executor_step_records_outputs_and_blockers(postgres_dsn, tmp_path, monkeypatch, case):
    repository = tmp_path / "repository"
    repository.mkdir()
    (repository / "tracked.txt").write_text("base\n")
    for command in (
        ("git", "init", "-q", "-b", "main"),
        ("git", "add", "tracked.txt"),
        (
            "git",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "user.name=Test",
            "commit",
            "-qm",
            "b",
        ),
    ):
        subprocess.run(command, cwd=repository, check=True)
    outputs = tmp_path / "data" / "project" / "outputs"
    outputs.mkdir(parents=True)
    (outputs / "earlier.csv").write_text("1\n")

    class Adapter(FakeAdapter):
        calls = 0

        async def execute(self, request, profile, cancellation):
            self.calls += 1
            if self.calls == 1:
                (outputs / "cases.csv").write_text("a\nb\n")
                if case == "retried":
                    raise ProviderFailure(
                        ProviderErrorCategory.TIMEOUT,
                        retryable=True,
                        request_sent=True,
                        safe_summary="timed out",
                        usage=NormalizedUsage(input_tokens=5, output_tokens=2, duration_ms=10),
                    )
            final = "VUZOL_BLOCKED: source is not mounted" if case == "blocked" else "Built it."
            return ProviderResult(
                status=ProviderResultStatus.SUCCEEDED,
                text=f"Report.\n{final}",
                usage=NormalizedUsage(input_tokens=5, output_tokens=2, duration_ms=10),
                finish_reason="stop",
                adapter_version="fake.v1",
            )

    async def scenario():
        engine, factory = storage(postgres_dsn)
        configured = profile(
            "cli",
            launch_mode="cli",
            sandbox_required=True,
            runtime_identity="test-cli",
            state_directory=tmp_path / "provider-state",
        )
        settings, registries = bundle(tmp_path, configured)
        task_id, run_id, step_id = await seed_provider_step(factory, step_type="execute_code")
        worktrees = WorktreeService(tmp_path / "worktrees", LocalGit(), retention_days=3)
        project = ProjectConfig(
            id="project",
            display_name="Project",
            repository_path=repository,
            default_branch="main",
            allowed_capabilities=frozenset(),
            sandbox_profile="default",
        )
        async with factory.begin() as session:
            await synchronize_profiles(
                session, registries.profiles.items(), configuration_revision="a" * 64
            )
            await worktrees.prepare(
                session, task_id=task_id, run_id=run_id, project=project, owner="provider-worker"
            )
        handler = ProviderStepHandler(
            factory,
            registries,
            AdapterRegistry(
                registries.profiles,
                ScopedSecretResolver(access_policy={}, secret_file_root=tmp_path, environment={}),
                adapters={"cli": Adapter()},
            ),
            worktrees=worktrees,
            worktree_access=object(),
            data_root=tmp_path / "data",
        )

        async def grant(request):
            return _Access()

        monkeypatch.setattr(handler, "_grant_worktree_access", grant)
        worker = RoutedWorkflowWorker(
            settings,
            factory,
            registries=registries,
            owner="provider-worker",
            handlers=executor_provider_handlers(handler),
        )
        assert await worker.process_one()
        if case == "retried":
            from datetime import UTC, datetime, timedelta

            from vuzol.storage.models import ProfileHealthObservation

            async with factory.begin() as session:
                step = await session.get(Step, step_id)
                assert step.status is StepStatus.QUEUED, step.failure_summary
                assert step.payload["outputs_receipt"]["changed"] is True
                past = datetime.now(UTC) - timedelta(seconds=1)
                step.available_at = past
                observation = await session.scalar(select(ProfileHealthObservation))
                observation.unhealthy_until = past
            assert await worker.process_one()

        async with factory() as session:
            step = await session.get(Step, step_id)
            task = await session.get(Task, task_id)
            run = await session.get(Run, run_id)
            if case == "blocked":
                assert step.status is StepStatus.BLOCKED
                assert step.failure_category == run.failure_category == "executor_blocked"
                assert step.failure_summary == "source is not mounted"
                assert task.status is TaskStatus.BLOCKED
            else:
                assert step.status is StepStatus.COMPLETED, step.failure_summary
                receipt = step.result["outputs_receipt"]
                assert (receipt["changed"], receipt["added"]) == (True, 1)
                changes = {entry["path"]: entry["change"] for entry in receipt["files"]}
                assert changes == {"cases.csv": "added", "earlier.csv": "unchanged"}
        await engine.dispose()

    asyncio.run(scenario())
