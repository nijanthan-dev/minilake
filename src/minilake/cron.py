"""When a Quartz cron expression fires, as Databricks schedules use it.

    seconds minutes hours day-of-month month day-of-week [year]

Weekdays are 1 (Sunday) to 7 (Saturday). One of the two day fields must be `?`.
"""

import calendar
import re
from datetime import date, datetime, time, timedelta, timezone
from typing import Callable, List, Optional, Set
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_MONTHS = {name: i for i, name in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split(), 1)}
_WEEKDAYS = {name: i for i, name in enumerate("SUN MON TUE WED THU FRI SAT".split(), 1)}
_LAST_YEAR = 2099
# The longest wait for a date that exists: 29 February, around a year such as 2100 that has none.
_SEARCH_DAYS = 366 * 9


def _values(text: str, name: str, low: int, high: int, names: Optional[dict] = None) -> Set[int]:
    """The numbers that a field such as `0/15`, `MON-FRI` or `1,5` stands for."""

    def number(value: str) -> int:
        found = (names or {}).get(value)
        if found is None:
            if not re.fullmatch(r"[0-9]+", value) or not low <= int(value) <= high:
                raise ValueError(f"'{value}' is not a value for the {name}, which are {low} to {high}")
            found = int(value)
        return found

    found: Set[int] = set()
    for part in text.split(","):
        span, slash, step_text = part.partition("/")
        if slash and not re.fullmatch(r"[0-9]+", step_text):
            raise ValueError(f"'{part}' has a step that is not a number")
        step = int(step_text or 1)
        if span == "*" or (slash and not span):
            start, end = low, high
        elif "-" in span:
            start, end = (number(value) for value in span.split("-", 1))
        else:
            start = number(span)
            end = high if slash and step else start  # `0/0` is only 0
        if end < start:  # a range over the end, such as FRI-MON or 22-2
            end += high - low + 1
        found |= {(value - low) % (high - low + 1) + low for value in range(start, end + 1, step or 1)}
    return found


def _weekday(day: date) -> int:
    return day.isoweekday() % 7 + 1


def _last_of_month(day: date) -> int:
    return calendar.monthrange(day.year, day.month)[1]


def _near_weekday(year: int, month: int, wanted: int) -> int:
    """The day from Monday to Friday that is nearest to a day, in the same month."""
    last = calendar.monthrange(year, month)[1]
    wanted = min(wanted, last)
    weekday = date(year, month, wanted).isoweekday()
    if weekday == 6:
        return wanted - 1 if wanted > 1 else wanted + 2
    if weekday == 7:
        return wanted + 1 if wanted < last else wanted - 2
    return wanted


def _day_of_month_rule(text: str) -> Callable[[date], bool]:
    if text == "LW":
        return lambda day: day.day == _near_weekday(day.year, day.month, 31)
    if match := re.fullmatch(r"L(?:-([0-9]{1,2}))?", text):
        before = int(match[1] or 0)
        return lambda day: day.day == _last_of_month(day) - before
    if match := re.fullmatch(r"([0-9]{1,2})W", text):
        (wanted,) = _values(match[1], "day of the month", 1, 31)
        return lambda day: wanted <= _last_of_month(day) and day.day == _near_weekday(day.year, day.month, wanted)
    days = _values(text, "day of the month", 1, 31)
    return lambda day: day.day in days


def _day_of_week_rule(text: str) -> Callable[[date], bool]:
    if text == "L":
        text = "7"
    if match := re.fullmatch(r"(\w+)L", text):
        (last_wanted,) = _values(match[1], "day of the week", 1, 7, _WEEKDAYS)
        return lambda day: _weekday(day) == last_wanted and day.day + 7 > _last_of_month(day)
    if match := re.fullmatch(r"(\w+)#([1-5])", text):
        (nth_wanted,), nth = _values(match[1], "day of the week", 1, 7, _WEEKDAYS), int(match[2])
        return lambda day: _weekday(day) == nth_wanted and (day.day - 1) // 7 + 1 == nth
    days = _values(text, "day of the week", 1, 7, _WEEKDAYS)
    return lambda day: _weekday(day) in days


class Cron:
    """A Quartz expression in a time zone. Raises ValueError for one that Databricks refuses."""

    def __init__(self, expression: str, timezone_id: str):
        fields = expression.upper().split()
        if len(fields) not in (6, 7):
            raise ValueError(
                "a Quartz cron expression has 6 or 7 fields: seconds minutes hours day month weekday [year]"
            )
        seconds, minutes, hours, day, month, weekday, year = [*fields, "*"][:7]
        if (day == "?") == (weekday == "?"):
            raise ValueError("exactly one of the day of the month and the day of the week must be '?'")
        self._seconds = sorted(_values(seconds, "second", 0, 59))
        self._minutes = sorted(_values(minutes, "minute", 0, 59))
        self._hours = sorted(_values(hours, "hour", 0, 23))
        self._months = _values(month, "month", 1, 12, _MONTHS)
        self._years = _values(year, "year", 1970, _LAST_YEAR)
        self._is_day = _day_of_week_rule(weekday) if day == "?" else _day_of_month_rule(day)
        try:
            self._zone = ZoneInfo(timezone_id)
        except (ZoneInfoNotFoundError, ValueError, OSError) as e:
            raise ValueError(f"'{timezone_id}' is not a time zone") from e

    def next_after(self, moment: datetime) -> Optional[datetime]:
        """The first time after `moment`, in UTC. None if there is none."""
        start = moment.astimezone(self._zone).date()
        for offset in range(_SEARCH_DAYS):
            day = start + timedelta(days=offset)
            if day.year > _LAST_YEAR:
                return None
            if day.year in self._years and day.month in self._months and self._is_day(day):
                for hour in self._hours:
                    if found := self._in_hour(day, hour, moment):
                        return found
        return None

    def _in_hour(self, day: date, hour: int, moment: datetime) -> Optional[datetime]:
        # The hour that a change of the clocks repeats counts twice only for a job of each hour.
        for fold in (0, 1) if len(self._hours) == 24 else (0,):
            if self._utc(day, hour, 59, 59, fold) <= moment:
                continue
            for minute in self._minutes:
                if self._utc(day, hour, minute, 59, fold) <= moment:
                    continue
                for second in self._seconds:
                    found = self._utc(day, hour, minute, second, fold)
                    # A time that a change of the clocks leaves out does not exist.
                    exists = found.astimezone(self._zone).replace(tzinfo=None) == datetime.combine(
                        day, time(hour, minute, second)
                    )
                    if found > moment and exists:
                        return found
        return None

    def _utc(self, day: date, hour: int, minute: int, second: int, fold: int) -> datetime:
        local = datetime.combine(day, time(hour, minute, second, tzinfo=self._zone, fold=fold))
        return local.astimezone(timezone.utc)


def next_times(expression: str, timezone_id: str, after: datetime, count: int) -> List[datetime]:
    """The next times of an expression, for the web UI and the tests."""
    cron, found = Cron(expression, timezone_id), []
    while len(found) < count and (after := cron.next_after(after)):  # type: ignore[assignment]
        found.append(after)
    return found
