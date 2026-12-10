"""Provider-neutral persistence errors."""


class StorageError(RuntimeError):
    pass


class EntityNotFound(StorageError):
    pass


class IllegalTransition(StorageError):
    pass


class LeaseLost(StorageError):
    pass


class DomainError(RuntimeError):
    """Stable, fail-closed domain rejection suitable for application mapping."""

    def __init__(self, code: str, message: str | None = None) -> None:
        self.code = code
        super().__init__(message or code)
