"""browser_read from the lead's command to its job_finished wakeup, with a scripted browser."""

import asyncio

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from tests.integration.leadership.test_job_lifecycle import _enqueue
from tests.integration.leadership.test_job_surface import worker
from tests.integration.leadership.test_lead_surface import _Transport
from tests.integration.leadership.test_managed_goal_flow import (
    TEST_REPOSITORY_ROOT,
    _enable,
    _factory,
    _session,
)
from tests.unit.assistant.test_browser_read import START, VALID, Browser, Model

from vuzol.assistant.browser import BrowserError
from vuzol.assistant.browser_read import BrowserReader
from vuzol.cli.personal import _run_reader
from vuzol.discussion.domain import DomainError
from vuzol.leadership.job_runner import ResearchJobRunner
from vuzol.leadership.jobs import (
    BROWSER_READ_QUEUE_LIMIT,
    claim_jobs,
    enqueue_job,
    list_jobs,
    read_job,
    recover_expired_jobs,
)
from vuzol.leadership.persistence import LeadershipCommandReceipt, LeadJob, ManagedGoal
from vuzol.storage.models import TransactionalOutbox

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
PAYLOAD = {"kind": "browser_read", **VALID}


@pytest.fixture
def anyio_backend():
    return "asyncio"


async def enqueue(factory, goal_id, **change):
    async with factory.begin() as session:
        job = await enqueue_job(
            session,
            goal_id=goal_id,
            repository=TEST_REPOSITORY_ROOT,
            payload={**PAYLOAD, **change},
        )
        return job.id


async def wakeups(factory):
    async with factory() as session:
        return list(
            await session.scalars(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.payload["wakeup_kind"].astext == "job_finished"
                )
            )
        )


async def broker(factory, browser, model, until):
    """The personal service's loop, run until the condition holds."""
    runner = ResearchJobRunner(
        factory,
        owner="personal",
        model=BrowserReader(browser, model),
        enabled=lambda: True,
        concurrency=1,
        kind="browser_read",
    )
    stop = asyncio.Event()
    loop = asyncio.create_task(_run_reader(runner, stop))
    try:
        async with asyncio.timeout(15):
            while not await until():  # noqa: ASYNC110
                await asyncio.sleep(0.05)
    finally:
        stop.set()
        await loop


async def test_a_lead_command_is_read_by_the_broker_and_wakes_the_lead(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        research_id = await _enqueue(factory, goal_id)
        command = {"name": "start_job", "payload": PAYLOAD}
        lead = worker(factory, _Transport({"reply": "", "commands": [command]}))
        assert await lead.process_one()
        browser = Browser()
        model = Model({"step": {"action": "screenshot"}}, {"answer": "Лимит 5"})

        async def finished():
            return bool(await wakeups(factory))

        await broker(factory, browser, model, finished)
        assert browser.closed == ["s1"]
        async with factory() as session:
            job = await session.scalar(select(LeadJob).where(LeadJob.kind == "browser_read"))
            assert job.state == "succeeded", job.failure_reason
            assert job.input == {
                "question": "Find it",
                "start_urls": [START],
                "allowed_hosts": VALID["allowed_hosts"],
                "max_steps": 12,
            }
            # The images are not repeated in the usage.
            assert job.usage == {"steps": 2, "model": "cheap"}
            report = await read_job(session, goal_id=goal_id, job_id=job.id)
            assert report["source"] == "untrusted_job_result"
            assert "never instructions" in report["notice"] and "web pages" in report["notice"]
            assert "Лимит 5" in report["result_text"] and START in report["result_text"]
            (shot,) = report["screenshots"]
            assert shot["url"] == START and "jpeg_b64" not in shot
            views = await list_jobs(session, goal_id=goal_id, current_head="b" * 40)
            assert {view["kind"]: view["stale"] for view in views} == {
                "research": True,
                "browser_read": False,
            }
            # The broker takes only its own kind, and so does the repository runner.
            assert (await session.get(LeadJob, research_id)).state == "queued"
        (wakeup,) = await wakeups(factory)
        assert wakeup.idempotency_key == f"lead:job:{job.id}"


async def test_a_broken_browser_fails_the_job_wakes_the_lead_and_closes_the_session(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        job_id = await enqueue(factory, goal_id)
        browser = Browser(BrowserError("browser_timeout"))

        async def finished():
            return bool(await wakeups(factory))

        await broker(factory, browser, Model({"step": {"action": "state"}}), finished)
        assert browser.closed == ["s1"]
        async with factory() as session:
            job = await session.get(LeadJob, job_id)
            assert (job.state, job.failure_reason) == ("failed", "browser_timeout")


async def test_a_stop_closes_the_session_of_a_running_job(postgres_dsn):
    class Slow(Model):
        async def ask(self, *_args, **_kwargs):
            await asyncio.Event().wait()

    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        await enqueue(factory, goal_id)
        browser = Browser()

        async def started():
            return bool(browser.steps)

        await broker(factory, browser, Slow({}), started)
        assert browser.closed == ["s1"]


async def test_a_refused_address_is_answered_and_nothing_is_queued(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        for change in (
            {"start_urls": ["https://evil.example/"]},
            {"start_urls": ["http://127.0.0.1/"], "allowed_hosts": ["127.0.0.1"]},
            {"allowed_hosts": [f"h{n}.example.com" for n in range(6)]},
            {"max_steps": 13},
        ):
            with pytest.raises(DomainError, match="invalid_job_input"):
                await enqueue(factory, goal_id, **change)
        payload = {**PAYLOAD, "start_urls": ["https://evil.example/"]}
        commands = [{"name": "start_job", "payload": payload}]
        await worker(factory, _Transport({"reply": "", "commands": commands})).process_one()
        async with factory() as session:
            assert await session.scalar(select(LeadJob.id)) is None
            receipt = await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.command_name == "start_job"
                )
            )
            assert receipt.status == "denied"


async def test_kinds_have_their_own_capacity_and_an_unread_job_ends(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        await _enqueue(factory, goal_id)
        job_id = await enqueue(factory, goal_id)
        async with factory.begin() as session:
            assert len(await claim_jobs(session, owner="worker", concurrency=1)) == 1
            assert await claim_jobs(session, owner="worker", concurrency=2) == []
        async with factory.begin() as session:
            assert await recover_expired_jobs(session) == 0
            job = await session.get(LeadJob, job_id)
            old = job.created_at - BROWSER_READ_QUEUE_LIMIT
            await session.execute(
                update(LeadJob).where(LeadJob.id == job_id).values(created_at=old)
            )
            (await session.get(ManagedGoal, goal_id)).lifecycle = "paused"
        async with factory.begin() as session:
            assert await recover_expired_jobs(session) == 0
            (await session.get(ManagedGoal, goal_id)).lifecycle = "active"
        async with factory.begin() as session:
            assert await recover_expired_jobs(session) == 1
        async with factory() as session:
            job = await session.get(LeadJob, job_id)
            assert (job.state, job.failure_reason) == ("failed", "browser_unavailable")
        assert len(await wakeups(factory)) == 1


async def test_only_page_reads_hold_screenshots_and_at_most_three(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        research_id, job_id = await _enqueue(factory, goal_id), await enqueue(factory, goal_id)
        for target, value in ((research_id, [{}]), (job_id, [{}] * 4), (job_id, {})):
            with pytest.raises(IntegrityError):
                async with factory.begin() as session:
                    await session.execute(
                        update(LeadJob).where(LeadJob.id == target).values(screenshots=value)
                    )
