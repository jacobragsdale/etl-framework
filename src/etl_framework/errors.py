"""Structured failure classes and unified CLI exit codes shared via `fi_job_contract`.

Pure: job code (such as `check`) may raise `NotReady` or `InvalidData` without importing any I/O."""

from fi_job_contract.exit_codes import EXIT_CODE_TO_OUTCOME, EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH, EXIT_PARTIAL_REJECTED, EXIT_UNAVAILABLE, EXIT_USAGE

EXIT_CODE_MAP: dict[str, str] = {str(code): outcome for code, outcome in EXIT_CODE_TO_OUTCOME.items()}


class EtlError(Exception):
    """Base for framework failures that carry an explicit scheduler exit code."""

    exit_code: int = EXIT_ERROR
    failure_kind: str = "error"


class NotReady(EtlError):  # noqa: N818 -- named for what a scheduler does about it, matching trellis
    """Upstream data is not ready yet: an input was empty with `empty='fail'`, or a readiness check says the feed has
    not landed. Deferring/rescheduling and running again may succeed without paging."""

    exit_code: int = EXIT_NOT_READY
    failure_kind: str = "not_ready"


class Unavailable(EtlError):  # noqa: N818 -- see NotReady
    """A transient database, HTTP, or network failure before any write. Auto-retries with backoff."""

    exit_code: int = EXIT_UNAVAILABLE
    failure_kind: str = "unavailable"


class InvalidData(EtlError, ValueError):  # noqa: N818 -- see NotReady
    """Upstream data failed schema conformance or domain validation. Fail fast and do not retry."""

    exit_code: int = EXIT_INVALID_DATA
    failure_kind: str = "invalid_data"

    def __init__(self, message: str, *, reasons: tuple[str, ...] = (), failing_keys: tuple[dict[str, object], ...] = ()) -> None:
        super().__init__(message)
        self.reasons = reasons
        self.failing_keys = failing_keys


class CheckFailed(InvalidData):
    """An output, destination, or job `check` returned reasons not to publish. Fail fast and do not retry."""

    exit_code: int = EXIT_INVALID_DATA
    failure_kind: str = "check_failed"


class PartialPublishError(EtlError):
    """One or more output sinks failed after an earlier write had already started. Fail fast and run `etl resume`."""

    exit_code: int = EXIT_PARTIAL_PUBLISH
    failure_kind: str = "partial_publish"


__all__ = [
    "EXIT_CODE_MAP",
    "EXIT_ERROR",
    "EXIT_INVALID_DATA",
    "EXIT_NOT_READY",
    "EXIT_OK",
    "EXIT_PARTIAL_PUBLISH",
    "EXIT_PARTIAL_REJECTED",
    "EXIT_UNAVAILABLE",
    "EXIT_USAGE",
    "CheckFailed",
    "EtlError",
    "InvalidData",
    "NotReady",
    "PartialPublishError",
    "Unavailable",
]
