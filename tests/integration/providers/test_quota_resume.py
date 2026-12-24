"""A quota refusal holds a task until the quota is back and never locks the profile out."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select, update

from vuzol.providers.domain import QuotaState
from vuzol.storage.models import TransactionalOutbox

from ._test_routing_helpers import (
    AdapterRegistry,
    FailingAdapter,
    FakeAdapter,
    ProfileHealthObservation,
    ProviderErrorCategory,
    ProviderFailure,
    ProviderStepHandler,
    RoutedWorkflowWorker,
    RoutingDecision,
    Run,
    RunStatus,
    ScopedSecretResolver,
    Step,
    StepStatus,
    Task,
    TaskStatus,
    bundle,
    effective_health,
    profile,
    provider_handlers,
    record_failure_observation,
    record_success_observation,
    seed_provider_step,
    storage,
    synchronize_profiles,
)

pytestmark = pytest.mark.postgresql
REVISION = "a" * 64


def _refusal(retry_at=None, retry_after=None):
    return ProviderFailure(
        ProviderErrorCategory.QUOTA_EXHAUSTED,
        retryable=True,
        request_sent=True,
        safe_summary="usage limit reached",
        retry_at=retry_at,
        retry_after_seconds=retry_after,
    )


async def _due(factory, step_id):
    """The wait is over: the step is due and the exclusion has ended."""
    past = datetime.now(UTC) - timedelta(seconds=1)
    async with factory.begin() as session:
        (await session.get(Step, step_id)).available_at = past
        await session.execute(
            update(ProfileHealthObservation)
            .where(ProfileHealthObservation.unhealthy_until.is_not(None))
            .values(unhealthy_until=past)
        )


@pytest.mark.parametrize("reset_known", [True, False])
def test_task_waits_for_the_quota_and_resumes_by_itself(postgres_dsn, tmp_path, reset_known):
    async def scenario():
        engine, factory = storage(postgres_dsn)
        settings, registries = bundle(tmp_path, profile("api"))
        task_id, run_id, step_id = await seed_provider_step(factory)
        async with factory.begin() as session:
            await synchronize_profiles(
                session, registries.profiles.items(), configuration_revision=REVISION
            )
            (await session.get(Task, task_id)).source_thread_id = 7
            # Longer than the recovery deadline: waiting must not use it up.
            (await session.get(Run, run_id)).started_at = datetime.now(UTC) - timedelta(hours=9)
        started = datetime.now(UTC)
        reset = started + timedelta(hours=5) if reset_known else None

        def worker(adapter):
            adapters = AdapterRegistry(
                registries.profiles,
                ScopedSecretResolver(access_policy={}, secret_file_root=tmp_path, environment={}),
                adapters={"api": adapter},
            )
            return RoutedWorkflowWorker(
                settings,
                factory,
                registries=registries,
                owner="provider-worker",
                handlers=provider_handlers(ProviderStepHandler(factory, registries, adapters)),
            )

        # More refusals than the ordinary attempt and backpressure limits allow.
        for refused in range(1, 8):
            assert await worker(FailingAdapter(_refusal(reset))).process_one()
            async with factory.begin() as session:
                step = await session.get(Step, step_id)
                assert step.status is StepStatus.QUEUED, step.failure_summary
                assert step.payload["quota_waits"]["count"] == refused
                step.available_at = datetime.now(UTC) - timedelta(seconds=1)
            # Routing sees the exclusion: no call, no decision, the step waits for the reset.
            assert not await worker(FailingAdapter(_refusal(reset))).process_one()
            async with factory() as session:
                step = await session.get(Step, step_id)
                task = await session.get(Task, task_id)
                assert (step.failure_category, step.status, step.attempt_count, refused) == (
                    "quota_exhausted",
                    StepStatus.QUEUED,
                    0,
                    refused,
                ), step.failure_summary
                assert task.status is TaskStatus.EXECUTING
                expected = timedelta(hours=5) if reset_known else timedelta(minutes=30)
                if refused == 1:
                    waited = step.available_at - started
                    assert expected <= waited <= expected + timedelta(minutes=3)
                decisions = await session.scalar(select(func.count()).select_from(RoutingDecision))
                assert decisions == refused
            await _due(factory, step_id)

        assert await worker(FakeAdapter()).process_one()
        async with factory() as session:
            step = await session.get(Step, step_id)
            run = await session.get(Run, run_id)
            assert step.status is StepStatus.COMPLETED
            assert "quota_wait_until" not in step.payload
            assert run.status is RunStatus.COMPLETED
            assert "recovery_epoch_started_at" in run.selected_route
            notices = list(
                await session.scalars(
                    select(TransactionalOutbox.payload).where(
                        TransactionalOutbox.idempotency_key.like("task:quota-wait:%")
                    )
                )
            )
            assert notices and all("Продолжу сам" in str(item) for item in notices)
        await engine.dispose()

    asyncio.run(scenario())


def test_quota_exclusion_always_ends(postgres_dsn, tmp_path):
    async def scenario():
        engine, factory = storage(postgres_dsn)
        configured = profile("codex-a-sol")
        _settings, registries = bundle(tmp_path, configured)

        async def refuse(failure):
            async with factory.begin() as session:
                await record_failure_observation(
                    session, configured, configuration_revision=REVISION, failure=failure
                )

        async def health(at=None):
            async with factory() as session:
                return await effective_health(
                    session, configured, configuration_revision=REVISION, now=at
                )

        async def expire():
            async with factory.begin() as session:
                await session.execute(
                    update(ProfileHealthObservation).values(
                        unhealthy_until=datetime.now(UTC) - timedelta(seconds=1)
                    )
                )

        async with factory.begin() as session:
            await synchronize_profiles(
                session, registries.profiles.items(), configuration_revision=REVISION
            )
        now = datetime.now(UTC)
        minute = timedelta(minutes=1)
        for failure, wait in (
            (_refusal(now + timedelta(hours=2)), timedelta(hours=2)),
            (_refusal(retry_after=600), timedelta(minutes=10)),
        ):
            await refuse(failure)
            state = await health()
            assert (state.healthy, state.quota_state) == (False, QuotaState.EXHAUSTED)
            assert abs(state.unhealthy_until - now - wait) <= 2 * minute
            back = await health(now + wait + 3 * minute)
            assert (back.healthy, back.quota_state) == (True, QuotaState.UNKNOWN)

        # Without a reset time each new refusal waits longer, up to four hours. A parallel
        # refusal inside one cooldown does not.
        for hours in (0.5, 1, 2, 4, 4):
            for _ in range(2):
                await refuse(_refusal())
                left = (await health()).unhealthy_until - datetime.now(UTC)
                assert abs(left - timedelta(hours=hours)) <= minute
            await expire()

        async with factory.begin() as session:
            await record_success_observation(session, configured, configuration_revision=REVISION)
        await refuse(_refusal())
        left = (await health()).unhealthy_until - datetime.now(UTC)
        assert abs(left - timedelta(minutes=30)) <= minute

        # Rows written before exclusions had an end.
        async with factory.begin() as session:
            await session.execute(
                update(ProfileHealthObservation).values(
                    unhealthy_until=None, observed_at=now - timedelta(minutes=10)
                )
            )
        assert (await health(now)).healthy is False
        assert (await health(now + timedelta(minutes=25))).healthy is True
        await engine.dispose()

    asyncio.run(scenario())
