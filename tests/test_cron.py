"""The times of Quartz cron expressions. The expected times come from the Quartz documentation."""

from datetime import datetime, timezone

import pytest

from minilake.cron import Cron, next_times

pytestmark = pytest.mark.smoke


def times(expression: str, zone: str = "UTC", after: str = "2026-12-20T02:00:00", count: int = 2) -> list[str]:
    start = datetime.fromisoformat(after).replace(tzinfo=timezone.utc)
    return [found.strftime("%Y-%m-%d %H:%M:%S") for found in next_times(expression, zone, start, count)]


@pytest.mark.parametrize(
    "expression, expected",
    [
        ("* * * * * ?", ["2026-12-20 02:00:01", "2026-12-20 02:00:02"]),
        ("0 0/15 * * * ?", ["2026-12-20 02:15:00", "2026-12-20 02:30:00"]),
        ("0 0/0 3 * * ?", ["2026-12-20 03:00:00", "2026-12-21 03:00:00"]),
        ("0 30 22-2 * * ?", ["2026-12-20 02:30:00", "2026-12-20 22:30:00"]),
        ("0 0 9 ? * MON-FRI", ["2026-12-21 09:00:00", "2026-12-22 09:00:00"]),
        ("0 0 9 ? * fri-mon", ["2026-12-20 09:00:00", "2026-12-21 09:00:00"]),
        ("0 0 9 ? * 6L", ["2026-12-25 09:00:00", "2027-01-29 09:00:00"]),
        ("0 0 9 ? * 6#3", ["2027-01-15 09:00:00", "2027-02-19 09:00:00"]),
        ("0 0 0 1,15 JAN ?", ["2027-01-01 00:00:00", "2027-01-15 00:00:00"]),
        ("0 0 0 L * ?", ["2026-12-31 00:00:00", "2027-01-31 00:00:00"]),
        ("0 0 0 L-3 * ?", ["2026-12-28 00:00:00", "2027-01-28 00:00:00"]),
        ("0 0 0 LW * ?", ["2026-12-31 00:00:00", "2027-01-29 00:00:00"]),
        ("0 0 0 1W 5 ?", ["2027-05-03 00:00:00", "2028-05-01 00:00:00"]),
        ("0 0 0 29 2 ?", ["2028-02-29 00:00:00", "2032-02-29 00:00:00"]),
        ("0 0 0 1 1 ? 2020", []),
    ],
)
def test_next_times(expression, expected):
    assert times(expression) == expected


def test_time_zone_and_change_of_the_clocks():
    assert times("0 0 9 * * ?", "Australia/Melbourne", count=1) == ["2026-12-20 22:00:00"]
    # New York has no 02:30 on 8 March 2026, and two times 01:30 on 1 November 2026.
    assert times("0 30 2 * * ?", "America/New_York", "2026-03-07T12:00:00", 1) == ["2026-03-09 06:30:00"]
    assert times("0 30 1 * * ?", "America/New_York", "2026-10-31T12:00:00") == [
        "2026-11-01 05:30:00",
        "2026-11-02 06:30:00",
    ]
    # A job of each hour runs in both of the repeated hours.
    assert times("0 0 * * * ?", "America/New_York", "2026-11-01T04:30:00") == [
        "2026-11-01 05:00:00",
        "2026-11-01 06:00:00",
    ]


@pytest.mark.parametrize(
    "expression, zone, reason",
    [
        ("0 9 * * ?", "UTC", "6 or 7 fields"),
        ("0 0 9 * * *", "UTC", "must be '\\?'"),
        ("0 0 9 ? * ?", "UTC", "must be '\\?'"),
        ("0 0 25 * * ?", "UTC", "'25' is not a value for the hour"),
        ("0 0 9 ? * MOON", "UTC", "'MOON' is not a value"),
        ("0 0/x 9 * * ?", "UTC", "not a number"),
        ("0 0 9 * * ?", "Mars/Base", "not a time zone"),
    ],
)
def test_wrong_expressions(expression, zone, reason):
    with pytest.raises(ValueError, match=reason):
        Cron(expression, zone)
