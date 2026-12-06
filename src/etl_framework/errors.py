"""Structured failure classes and CLI exit codes, so Airflow 3 and other schedulers can distinguish upstream data that
has not landed yet (defer without paging), transient infrastructure outages (auto-retry when retry_safe), and data or
check failures (fail fast, save snapshot, do not retry).

Pure: job code (such as `check`) may raise `NotReady` or `InvalidData` without importing any I/O."""

EXIT_OK = 0
"""Run succeeded (checked, or published with every ledger recorded)."""
EXIT_ERROR = 1
"""Unexpected code, configuration, or runtime error, or partial publish: fail fast."""
EXIT_NOT_READY = 2
"""Upstream data has not landed yet (`empty='fail'` or readiness check): defer/reschedule cleanly."""
EXIT_UNAVAILABLE = 3
"""Transient database, HTTP, or network outage: auto-retry with backoff when `retry_safe=True`."""
EXIT_INVALID_DATA = 4
"""Bad upstream data, schema mismatch, or output check failed: fail fast, save snapshot, do not retry."""

EXIT_CODE_MAP: dict[str, str] = {
    str(EXIT_OK): "success",
    str(EXIT_ERROR): "error",
    str(EXIT_NOT_READY): "not_ready_defer",
    str(EXIT_UNAVAILABLE): "unavailable_retry",
    str(EXIT_INVALID_DATA): "invalid_data_fail_fast",
}


class EtlError(Exception):
    """Base for framework failures that carry an explicit scheduler exit code."""

    exit_code: int = EXIT_ERROR
    failure_kind: str = "error"


class NotReady(EtlError):  # noqa: N818 -- named for what Airflow does about it, matching trellis
    """Upstream data is not ready yet: an input was empty with `empty='fail'`, or a readiness check says the feed has
    not landed. Deferring and running again may succeed without paging."""

    exit_code: int = EXIT_NOT_READY
    failure_kind: str = "not_ready"


class Unavailable(EtlError):  # noqa: N818 -- see NotReady
    """A transient database, HTTP, or network failure. Airflow auto-retries with backoff when `retry_safe=True`."""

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
