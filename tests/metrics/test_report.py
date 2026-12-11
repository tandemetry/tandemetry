from datetime import date

import pytest
from pydantic import ValidationError

from tandemetry.metrics.report import WeekRange

THURSDAY = date(2026, 12, 10)
MONDAY = date(2026, 12, 7)


def test_defaults_to_the_last_weeks_up_to_today() -> None:
    weeks = WeekRange.of(None, None, THURSDAY, 12)
    assert (weeks.start, weeks.end) == (date(2026, 9, 21), MONDAY)


def test_snaps_both_ends_to_their_monday() -> None:
    weeks = WeekRange.of(date(2026, 11, 4), date(2026, 11, 22), THURSDAY, 12)
    assert (weeks.start, weeks.end) == (date(2026, 11, 2), date(2026, 11, 16))


def test_one_week_from_two_days_of_it() -> None:
    weeks = WeekRange.of(date(2026, 12, 9), date(2026, 12, 8), THURSDAY, 12)
    assert (weeks.start, weeks.end) == (MONDAY, MONDAY)


def test_a_start_after_the_end_is_rejected() -> None:
    with pytest.raises(ValidationError, match="from is after to"):
        WeekRange.of(date(2026, 12, 14), None, THURSDAY, 12)


def test_serialises_as_from_and_to() -> None:
    assert WeekRange(start=MONDAY, end=MONDAY).model_dump(mode="json", by_alias=True) == {
        "from": "2026-12-07",
        "to": "2026-12-07",
    }
