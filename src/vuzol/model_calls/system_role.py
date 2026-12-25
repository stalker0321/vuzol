"""The model of a personal worker, following the owner's ``/model`` choice without a restart."""

from __future__ import annotations

from collections.abc import Callable

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import ConfigurationBundle
from vuzol.inbox.model import Image, M, ModelChain
from vuzol.observability import get_logger
from vuzol.projects.system_role_models import resolve_system_role_profile


class SystemRoleModel(ModelChain):
    """The configured chain, replaced by the chosen profile's chain while a choice is valid."""

    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        registries: ConfigurationBundle,
        *,
        role_key: str,
        default_profile_id: str,
        build: Callable[[str], ModelChain],
    ) -> None:
        # Built now, so a missing key of the default still fails at startup.
        default = build(default_profile_id)
        super().__init__((default,))
        self._factory = factory
        self._registries = registries
        self._role_key = role_key
        self._default_profile_id = default_profile_id
        self._build = build
        self._chains = {default_profile_id: default}

    async def current(self) -> ModelChain:
        """The chain for the profile the role uses right now."""
        async with self._factory() as session:
            profile_id = await resolve_system_role_profile(
                session,
                self._role_key,
                default_profile_id=self._default_profile_id,
                registries=self._registries,
            )
        chain = self._chains.get(profile_id)
        if chain is None:
            try:
                chain = self._build(profile_id)
            except (LookupError, ValueError) as error:  # incl. a key this process cannot read
                get_logger(__name__).warning(
                    "chosen profile unavailable; using the default",
                    extra={
                        "event": "system_role.profile_unavailable",
                        "role": self._role_key,
                        "profile_id": profile_id,
                        "error": type(error).__name__,
                    },
                )
                return self._chains[self._default_profile_id]
            self._chains[profile_id] = chain
        return chain

    async def ask(
        self,
        output: type[M],
        *,
        system: str,
        user: str,
        images: tuple[Image, ...] = (),
    ) -> M:
        chain = await self.current()
        return await chain.ask(output, system=system, user=user, images=images)
