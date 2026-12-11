"""A run's scope: the span of time it is for, half-open, in UTC. A daily run is one UTC day, whose date is its
`as_of_date`. A job that has no notion of time runs without one.

A query binds the scope by name: `interval_start` and `interval_end` always (naive UTC datetimes, since Oracle reserves
`START`), and `as_of_date` (a `date`) when the interval is one whole UTC day. Paths, URLs and bodies format the same
names, as `prices/{as_of_date}.csv`."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import override

from fi_core.data import Bind

AS_OF_DATE = "as_of_date"
INTERVAL_START = "interval_start"
INTERVAL_END = "interval_end"
SCOPE_BINDS = (AS_OF_DATE, INTERVAL_START, INTERVAL_END)


@dataclass(frozen=True)
class Interval:
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            msg = f"an interval's ends are instants: give {self.start} and {self.end} a zone"
            raise ValueError(msg)
        object.__setattr__(self, "start", self.start.astimezone(UTC))
        object.__setattr__(self, "end", self.end.astimezone(UTC))
        if self.start >= self.end:
            msg = f"an interval starts before it ends: {self}"
            raise ValueError(msg)

    @classmethod
    def parse(cls, text: str) -> Interval:
        """`START..END`, each a date (its midnight UTC) or an ISO datetime with an offset, as `2026-11-05..2026-11-06`;
        or one date alone, `2026-11-05`, for that day."""
        start, separator, end = text.partition("..")
        if not separator:
            try:
                return cls.day(date.fromisoformat(text.strip()))
            except ValueError:
                msg = f"an interval is START..END, as 2026-11-05..2026-11-06, or one date, not {text!r}"
                raise ValueError(msg) from None
        return cls(_instant(start), _instant(end))

    @classmethod
    def day(cls, day: date) -> Interval:
        """One UTC day, `[day 00:00Z, day+1 00:00Z)`: what `--as-of DAY` runs for."""
        start = datetime.combine(day, time(), UTC)
        return cls(start, start + timedelta(days=1))

    @property
    def as_of_date(self) -> date | None:
        """The day, when the interval is one whole UTC day; None otherwise."""
        if self.start.time() == time() and self.end - self.start == timedelta(days=1):
            return self.start.date()
        return None

    def binds(self) -> dict[str, Bind]:
        """The scope a query, a path or a body may name: `interval_start` and `interval_end`, naive UTC, which every
        driver binds without a zone conversion of its own, and `as_of_date` for a one-day interval."""
        found: dict[str, Bind] = {INTERVAL_START: self.start.replace(tzinfo=None), INTERVAL_END: self.end.replace(tzinfo=None)}
        if (day := self.as_of_date) is not None:
            found[AS_OF_DATE] = day
        return found

    @property
    def partition(self) -> str:
        """How a scheduler names the run: its date, or `START..END`."""
        day = self.as_of_date
        return day.isoformat() if day is not None else str(self)

    @override
    def __str__(self) -> str:
        return f"{_text(self.start)}..{_text(self.end)}"


def _instant(text: str) -> datetime:
    text = text.strip()
    try:
        return datetime.combine(date.fromisoformat(text), time(), UTC)
    except ValueError:
        pass
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        msg = f"{text!r} has no offset: write it as {text}Z for UTC, or with its offset"
        raise ValueError(msg)
    return moment


def _text(moment: datetime) -> str:
    return moment.date().isoformat() if moment.time() == time() else moment.isoformat().replace("+00:00", "Z")
