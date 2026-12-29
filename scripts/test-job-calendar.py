"""Compare the SDK calendar to Python zoneinfo on this machine, offline."""

from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from itertools import pairwise
from pathlib import Path
from random import Random
import subprocess
from zoneinfo import ZoneInfo, available_timezones

ROOT = Path(__file__).resolve().parents[1]
DB = Path("/usr/share/zoneinfo")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
RNG = Random(8536)
ZONES = ["America/Toronto", "Europe/Paris", "Australia/Lord_Howe",
         "Africa/Casablanca", "Pacific/Apia", "Asia/Kathmandu", "UTC"]


@lru_cache(None)
def zone(name):
    with (DB / name).open("rb") as file:
        return ZoneInfo.from_file(file, name)


def ms(instant):
    return (instant - EPOCH) // timedelta(milliseconds=1)


def reference(name, at, cron, fields, forward):
    minutes, hours, days, months, weekdays = fields
    tz = zone(name)
    folds = (0, 1) if cron.split()[1] == "*" else (0,)
    # Start on the adjoining day as well, for a repeated date or hour.
    step = timedelta(days=1 if forward else -1)
    day = at.astimezone(tz).date() - step
    times = [(h, m) for h in hours for m in minutes]
    for _ in range(366 * 10):
        if day.month in months and (
            day.day in days or day.isoweekday() % 7 in weekdays
        ):
            # Compare UTC instants. Local minutes can run backwards.
            matches = set()
            for h, m in times:
                wall = datetime(day.year, day.month, day.day, h, m)
                for fold in folds:
                    utc = wall.replace(tzinfo=tz, fold=fold).astimezone(timezone.utc)
                    if (utc > at) != forward:
                        continue
                    if utc.astimezone(tz).replace(tzinfo=None) == wall:
                        matches.add(utc)
            if matches:
                return ms(min(matches) if forward else max(matches))
        day += step
    raise AssertionError((name, at, fields))


def field(start, stop):
    a, b = sorted(RNG.sample(range(start, stop), 2))
    step = RNG.randint(1, 6)
    return RNG.choice([
        (str(a), [a]),
        (f"{a},{b}", [a, b]),
        (f"{a}-{b}/{step}", range(a, b + 1, step)),
        (f"*/{step}", range(start, stop, step)),
    ])


def schedules(names):
    # Moments in or beside a gap, second copy of an hour, or skipped date.
    # Check both directions, including a boundary exactly on the first copy.
    for name, stamp, h, m in [
        ("America/Toronto", "2024-03-10T06:59:59", 2, 30),
        ("America/Toronto", "2024-11-03T05:30:00", 1, 30),
        ("America/Toronto", "2024-11-03T06:10:00", 1, 30),
        ("Europe/Paris", "2024-03-31T00:59:59", 2, 30),
        ("Europe/Paris", "2024-10-27T01:15:00", 2, 30),
        ("Australia/Lord_Howe", "2024-04-06T15:00:00", 1, 45),
        ("Australia/Lord_Howe", "2024-10-05T15:29:59", 2, 15),
        ("Africa/Casablanca", "2024-03-10T02:10:00", 2, 30),
        ("Africa/Casablanca", "2024-04-14T01:59:59", 2, 30),
        ("Pacific/Apia", "2011-12-30T09:59:59", 12, 0),
        ("America/Toronto", "8024-11-03T06:10:00", 1, 30),
    ]:
        at = datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc)
        yield name, at, f"{m} {h} * * *", ([m], [h], range(1, 32), range(1, 13), [])
        for hour, hours in [("*", range(24)), ("*/1", range(24)),
                            ("0-23", range(24)), ("1,2", [1, 2])]:
            yield name, at, f"*/5 {hour} * * *", (
                range(0, 60, 5), hours, range(1, 32), range(1, 13), []
            )
        yield name, at, f"{m} * * * SUN", ([m], range(24), [], range(1, 13), [0])
    for year in [2000, 2100, 2400, 8000]:
        yield "UTC", datetime(year, 3, 1, tzinfo=timezone.utc), "0 0 29 FEB *", (
            [0], [0], [29], [2], []
        )
    # Check one future date in every zone, including unusual footers.
    for name in names:
        yield name, datetime(2450, 6, 4, tzinfo=timezone.utc), "0 0 * * *", (
            [0], [0], range(1, 32), range(1, 13), []
        )
    for _ in range(5000):
        name = RNG.choice(ZONES)
        year = RNG.choice([RNG.randrange(1880, 2040), RNG.randrange(2040, 9000)])
        at = datetime(year, 1, 1, tzinfo=timezone.utc) + timedelta(
            days=RNG.randrange(365), minutes=RNG.randrange(1440),
            milliseconds=RNG.choice([0, 1, 59999, RNG.randrange(60000)]))
        minute, hour, month = field(0, 60), field(0, 24), field(1, 13)
        day, week = field(1, 32), field(0, 7)
        kind = RNG.randrange(3)
        if kind == 0:
            day = ("*", [])
        elif kind == 1:
            week = ("*", [])
        if not week[1] and not any(
            d <= (date(2000 + m // 12, m % 12 + 1, 1) - timedelta(days=1)).day
            for d in day[1] for m in month[1]
        ):
            day = ("29", [29])
        text, fields = zip(minute, hour, day, month, week)
        yield name, at, " ".join(text), fields


def hourly_cases(names, year):
    hour = timedelta(hours=1)
    half = hour / 2
    start = datetime(year, 1, 1, tzinfo=timezone.utc)
    end = start.replace(year=year + 1)
    changes = 0
    long_gaps = []
    for name in names:
        tz = zone(name)
        at = start
        previous = (at - hour).astimezone(tz).utcoffset()
        while at < end:
            offset = at.astimezone(tz).utcoffset()
            if offset != previous:
                changes += 1
                limit = hour + half if abs(offset - previous) == half else hour
                # Walk real minutes through the change. Keep local minute zero.
                window = (at + timedelta(minutes=m) for m in range(-180, 181))
                runs = [t for t in window if t.astimezone(tz).minute == 0]
                for left, right in pairwise(runs):
                    gap = right - left
                    if not timedelta() < gap <= limit:
                        raise AssertionError((name, left, right, gap))
                    if gap > hour:
                        minutes = gap // timedelta(minutes=1)
                        long_gaps.append(f"{name} on {left.astimezone(tz).date()} ({minutes} min)")
                    for boundary in (left, right - timedelta(milliseconds=1)):
                        yield name, boundary, "0 * * * *", (ms(right), ms(left))
            previous = offset
            at += hour
    print(f"{year}: {changes} offset changes across {len(names)} zone names.")
    print("Gaps above 60 minutes:", ", ".join(long_gaps) or "none")


def main():
    names = sorted(name for name in available_timezones() if (DB / name).is_file())
    cases = [
        (name, at, cron, tuple(reference(name, at, cron, fields, f) for f in (True, False)))
        for name, at, cron, fields in schedules(names)
    ]
    cases.extend(hourly_cases(names, 2024))
    lines = "".join(f"{DB / name} {ms(at)} {cron}\n" for name, at, cron, _ in cases)
    result = subprocess.run(
        ["cargo", "run", "--offline", "--locked", "-p", "wasmkeep-sdk",
         "--features", "jobs", "--example", "job_calendar"],
        cwd=ROOT, text=True, input=lines, stdout=subprocess.PIPE, check=True,
    )
    for case, answer in zip(cases, result.stdout.splitlines(), strict=True):
        name, at, cron, expected = case
        actual = tuple(map(int, answer.split()))
        if actual != expected:
            raise AssertionError((name, at, cron, expected, actual))
    print(f"{len(cases)} cases, {2 * len(cases)} zoneinfo comparisons, "
          f"{zone.cache_info().currsize} zones")


if __name__ == "__main__":
    main()
