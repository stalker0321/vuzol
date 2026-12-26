"""One OpenAI-compatible chat call that may carry images and must return JSON."""

from __future__ import annotations

import base64
import json
import re
import time
import uuid
from collections.abc import Awaitable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, TypeVar
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, SecretStr, ValidationError

M = TypeVar("M", bound=BaseModel)

_FENCE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.DOTALL)


_SESSION_NAMESPACE = uuid.UUID("c2a6d1b4-0f3e-4e0c-8b57-94d7e1a35f60")


def stable_session_id(purpose: str, profile_id: str) -> str:
    """The routing id shared by all calls of one purpose on one profile."""
    return str(uuid.uuid5(_SESSION_NAMESPACE, f"{purpose}:{profile_id}"))


class UsageHook(Protocol):
    def __call__(
        self, *, model: str, usage: dict[str, Any], duration_ms: int
    ) -> Awaitable[None]: ...


class InboxModelError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Image:
    content: bytes
    mime: str = "image/jpeg"

    def data_url(self) -> str:
        return f"data:{self.mime};base64,{base64.b64encode(self.content).decode()}"


class InboxModel:
    def __init__(
        self,
        *,
        base_url: str,
        credential: SecretStr,
        model: str,
        timeout_seconds: float = 120,
        output_tokens: int = 4_000,
        headers: dict[str, str] | None = None,
        client: httpx.AsyncClient | None = None,
        on_usage: UsageHook | None = None,
        session_id: str | None = None,
    ) -> None:
        self._headers = dict(headers or {})
        self._base_url = base_url.rstrip("/")
        self._credential = credential
        self.model = model
        self._timeout = timeout_seconds
        self._output_tokens = output_tokens
        self._client = client
        self._on_usage = on_usage
        self._session_id = session_id

    async def ask(
        self,
        output: type[M],
        *,
        system: str,
        user: str,
        images: tuple[Image, ...] = (),
    ) -> M:
        """Return the model's JSON as ``output``; one repair turn on a bad shape."""
        content: Any = user
        if images:
            content = [{"type": "text", "text": user}] + [
                {"type": "image_url", "image_url": {"url": image.data_url()}} for image in images
            ]
        messages: list[dict[str, Any]] = [
            {
                "role": "system",
                "content": system
                + "\n\nReturn only one JSON object matching this JSON schema:\n"
                + json.dumps(output.model_json_schema(), ensure_ascii=False),
            },
            {"role": "user", "content": content},
        ]
        reply = await self._complete(messages)
        try:
            return output.model_validate_json(_unfenced(reply))
        except ValidationError as error:
            messages += [
                {"role": "assistant", "content": reply},
                {
                    "role": "user",
                    "content": "That JSON does not match the schema: "
                    + str(error)[:1500]
                    + "\nReturn the corrected JSON object only.",
                },
            ]
            try:
                return output.model_validate_json(_unfenced(await self._complete(messages)))
            except ValidationError as again:
                raise InboxModelError("invalid_model_output") from again

    async def _complete(self, messages: list[dict[str, Any]]) -> str:
        payload = {
            "model": self.model,
            "messages": messages,
            "response_format": {"type": "json_object"},
            "max_tokens": self._output_tokens,
        }
        headers = {
            **self._headers,
            "Authorization": f"Bearer {self._credential.get_secret_value()}",
        }
        if urlsplit(self._base_url).hostname == "opencode.ai":
            # OpenCode Go refuses requests without a per-conversation routing id; requests
            # reach the same prompt cache only when they share it.
            headers["x-opencode-session"] = self._session_id or str(uuid.uuid4())
            headers["x-opencode-client"] = "vuzol"
        started = time.monotonic()
        try:
            if self._client is not None:
                response = await self._client.post(
                    f"{self._base_url}/chat/completions",
                    json=payload,
                    headers=headers,
                    timeout=self._timeout,
                )
            else:
                async with httpx.AsyncClient() as client:
                    response = await client.post(
                        f"{self._base_url}/chat/completions",
                        json=payload,
                        headers=headers,
                        timeout=self._timeout,
                    )
            response.raise_for_status()
            body = response.json()
            text = body["choices"][0]["message"]["content"]
        except httpx.HTTPStatusError as error:
            raise InboxModelError(f"http_{error.response.status_code}") from error
        except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError) as error:
            raise InboxModelError(type(error).__name__) from error
        usage = body.get("usage") if isinstance(body, dict) else None
        if self._on_usage is not None and isinstance(usage, dict):
            await self._on_usage(
                model=str(body.get("model") or self.model),
                usage=usage,
                duration_ms=int((time.monotonic() - started) * 1000),
            )
        if not isinstance(text, str) or not text.strip():
            raise InboxModelError("empty_model_output")
        return text


class ChatModel(Protocol):
    model: str

    async def ask(
        self, output: type[M], *, system: str, user: str, images: tuple[Image, ...] = ()
    ) -> M: ...


class ModelChain:
    """The same model on several accounts: on a provider failure, try the next one."""

    def __init__(self, models: Sequence[ChatModel]) -> None:
        if not models:
            raise ValueError("inbox needs at least one model")
        self._models = tuple(models)
        self.model = self._models[0].model

    async def ask(
        self,
        output: type[M],
        *,
        system: str,
        user: str,
        images: tuple[Image, ...] = (),
    ) -> M:
        failure: InboxModelError | None = None
        for model in self._models:
            try:
                return await model.ask(output, system=system, user=user, images=images)
            except InboxModelError as error:
                # A bad answer is the model's, not the account's: another account won't help.
                if str(error) == "invalid_model_output":
                    raise
                failure = error
        assert failure is not None
        raise failure


def _unfenced(text: str) -> str:
    match = _FENCE.match(text)
    return match.group(1) if match else text
