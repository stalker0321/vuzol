"""The part of the Hugging Face Hub that ``HuggingFaceJobsAdapter`` talks to, in memory."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx
from pydantic import SecretStr

from vuzol.execution.compute_targets import HF_HARDWARE, HuggingFaceJobsAdapter

CONTROL_TOKEN = "hf_" + "C" * 30
JOB_TOKEN = "hf_" + "J" * 30
JOB_ID = "687fb701029421ae5549d998"
CDN = "us.aws.cdn.hf.co"


class FakeHub:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.jobs: dict[str, dict[str, Any]] = {}
        self.files: dict[str, bytes] = {}
        self.log: list[str] = []
        self.price_factor = 1.0
        # path fragment -> response instead of the normal one
        self.fail: dict[str, httpx.Response | Exception] = {}
        self.lose_submit_answer = False
        self.cancel_works = True
        self.cdn = CDN

    def adapter(self, **changes: Any) -> HuggingFaceJobsAdapter:
        return HuggingFaceJobsAdapter(
            **{
                "namespace": "me-org",
                "bucket": "me-org/results",
                "token": lambda: SecretStr(CONTROL_TOKEN),
                "max_artifact_bytes": 10_000,
                "transport": httpx.MockTransport(self.handle),
                **changes,
            }
        )

    @property
    def submits(self) -> list[dict[str, Any]]:
        return [
            json.loads(r.content)
            for r in self.requests
            if r.method == "POST" and r.url.path == "/api/jobs/me-org"
        ]

    def set(self, stage: str, *, running_minutes: float = 0, message: str | None = None) -> None:
        job = self.jobs[JOB_ID]
        job["status"] = {"stage": stage, "message": message}
        job["durations"] = {"runningSecs": int(running_minutes * 60)}
        if stage != "SCHEDULING":
            now = datetime.now(UTC)
            job["startedAt"] = (now - timedelta(minutes=running_minutes)).isoformat()
            job["finishedAt"] = None if stage == "RUNNING" else now.isoformat()

    def deliver(self, **files: bytes) -> None:
        """Files as the job wrote them below /data/outputs; ``__`` stands for a dot."""
        folder = self.jobs[JOB_ID]["volumes"][0]["path"]
        for name, body in files.items():
            self.files[f"{folder}/{name.replace('__', '.')}"] = body

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        for fragment, answer in self.fail.items():
            if fragment in path:
                if isinstance(answer, Exception):
                    raise answer
                return answer
        if request.url.host == self.cdn:
            assert "authorization" not in request.headers, "the token went to a storage host"
            return httpx.Response(200, content=self.files[path.removeprefix("/signed/")])
        assert request.url.host == "huggingface.co"
        assert request.headers["authorization"] == f"Bearer {CONTROL_TOKEN}"
        if path == "/api/jobs/hardware":
            return httpx.Response(200, json=self._hardware())
        if path == "/api/jobs/me-org":
            return self._submit(request) if request.method == "POST" else self._list(request)
        if path.startswith("/api/jobs/me-org/"):
            return self._job(*path.removeprefix("/api/jobs/me-org/").split("/"))
        raw = unquote(request.url.raw_path.decode().split("?")[0])
        if raw.startswith("/api/buckets/me-org/results/tree/"):
            folder = raw.removeprefix("/api/buckets/me-org/results/tree/")
            return httpx.Response(
                200,
                json=[
                    {"type": "file", "path": name, "size": len(body), "xetHash": "x"}
                    for name, body in self.files.items()
                    if name.startswith(folder + "/")
                ],
            )
        if raw.startswith("/buckets/me-org/results/resolve/"):
            name = raw.removeprefix("/buckets/me-org/results/resolve/")
            return httpx.Response(302, headers={"location": f"https://{self.cdn}/signed/{name}"})
        raise AssertionError(f"unexpected request {request.method} {path}")

    def _hardware(self) -> list[dict[str, Any]]:
        return [
            {
                "name": item.name,
                "unitCostMicroUSD": round(item.micro_usd_per_minute * self.price_factor),
                "unitLabel": "minute",
            }
            for item in HF_HARDWARE.values()
        ]

    def _submit(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert JOB_ID not in self.jobs, "a second billed job"
        self.jobs[JOB_ID] = {
            "id": JOB_ID,
            "labels": body["labels"],
            "volumes": body["volumes"],
            "status": {"stage": "SCHEDULING", "message": None},
            "startedAt": None,
        }
        if self.lose_submit_answer:
            self.lose_submit_answer = False
            raise httpx.ReadTimeout("timed out")
        return httpx.Response(200, json=self.jobs[JOB_ID])

    def _list(self, request: httpx.Request) -> httpx.Response:
        wanted = request.url.params["label"].split("=")[1]
        assert len(request.url.params.get_list("stage")) == 6
        return httpx.Response(
            200, json=[j for j in self.jobs.values() if j["labels"]["vuzol_run"] == wanted]
        )

    def _job(self, job_id: str, action: str = "") -> httpx.Response:
        job = self.jobs.get(job_id)
        if job is None:
            return httpx.Response(404, json={"error": "Job not found"})
        if action == "logs":
            events = [{"data": line, "timestamp": "2026-12-24T10:00:00Z"} for line in self.log]
            text = "".join(f"data: {json.dumps(event)}\n\n" for event in events)
            return httpx.Response(200, text=": keep-alive\n\n" + text)
        if action == "cancel":
            if job["status"]["stage"] not in {"SCHEDULING", "RUNNING"}:
                return httpx.Response(400, json={"error": "Job already ended"})
            if self.cancel_works:
                job["status"] = {"stage": "CANCELED", "message": None}
                job["finishedAt"] = datetime.now(UTC).isoformat()
        return httpx.Response(200, json=job)


def published(outputs: Path) -> dict[str, bytes]:
    return {
        path.relative_to(outputs).as_posix(): path.read_bytes()
        for path in sorted(outputs.rglob("*"))
        if path.is_file()
    }
