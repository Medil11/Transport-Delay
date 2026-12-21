"""Turn raw snapshots into one clean row per stop a vehicle really reached, with its delay.

Run `python delays.py` to build every day with new data, or `python delays.py 2026-12-19` to force one day.
"""
import csv
import io
import logging
import lzma
import os
import sys
import tempfile
import zipfile
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
from google.transit import gtfs_realtime_pb2

from collector import CITIES, RAW

CLEAN = Path(__file__).parent / "data" / "clean" / "stop_delays"
TIMETABLE_FILES = ["calendar", "calendar_dates", "routes", "stop_times", "stops", "trips"]
CANCELED = gtfs_realtime_pb2.TripDescriptor.CANCELED

log = logging.getLogger("delays")


def midnight(day, zone):
    """Start of a GTFS service day: noon minus 12 hours, which differs from 00:00 when the clocks change."""
    return int(datetime.combine(day, time(12), zone).timestamp()) - 12 * 3600


def seconds(clock):
    hours, minutes, secs = map(int, clock.split(":"))
    return hours * 3600 + minutes * 60 + secs


def pick_timetable(city, day):
    """The newest timetable published by that day, or the oldest one we have."""
    versions = sorted((RAW / f"city={city}" / "feed=timetable").glob("date=*/*.zip"), key=lambda path: path.name)
    if not versions:
        raise FileNotFoundError(f"no timetable collected for {city}")
    return ([path for path in versions if path.name[:8] <= f"{day:%Y%m%d}"] or versions[:1])[-1]


def find_snapshots(city, day, start):
    """Trip updates from the 36 hours after the service day starts, which covers trips running past midnight."""
    first, last = (f"{datetime.fromtimestamp(start + h * 3600, timezone.utc):%Y%m%dT%H%M%SZ}" for h in (0, 36))
    folder = RAW / f"city={city}" / "feed=trip_updates"
    paths = [path for n in range(-1, 3) for path in (folder / f"date={day + timedelta(n)}").glob("*.pb.xz")]
    return sorted((path for path in paths if first <= path.name[:16] <= last), key=lambda path: path.name)


def parse(data):
    return gtfs_realtime_pb2.FeedMessage.FromString(lzma.decompress(data))


def last_updates(messages, day):
    """The last update seen for each trip. HSL keeps passed stops in it, so it holds the whole trip."""
    trips = {}
    for message in messages:
        for entity in message.entity:
            trip = entity.trip_update.trip
            if trip.start_date == f"{day:%Y%m%d}":
                key = (trip.route_id, trip.direction_id, trip.start_time)
                trips[key] = entity.trip_update.SerializeToString()  # a reference would keep the whole message in memory
    return {key: gtfs_realtime_pb2.TripUpdate.FromString(data) for key, data in trips.items()}


def observed(event):
    """Time of an event that really happened, or None for a prediction."""
    # shortcut: uncertainty 0 marks real events at HSL, check each new city's own rule before adding it
    return event.time if event.HasField("uncertainty") and event.uncertainty == 0 and event.time else None


def write_observed(path, updates, start):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["route_id", "direction_id", "start", "stop_id", "visit", "visits", "arrival", "departure"])
        for (route, direction, clock), update in updates.items():
            if update.trip.schedule_relationship == CANCELED:
                continue
            visits, visit = Counter(stop.stop_id for stop in update.stop_time_update), Counter()
            for stop in update.stop_time_update:
                visit[stop.stop_id] += 1
                writer.writerow([route, direction, start + seconds(clock), stop.stop_id, visit[stop.stop_id],
                                 visits[stop.stop_id], observed(stop.arrival), observed(stop.departure)])


# Trips are matched on their real start time, so 25:10 on Friday and 01:10 on Saturday are the same trip.
# A loop trip can visit a stop twice: visits pair up in order, and only if both sides have the same number.
PLANNED = """
CREATE TEMP TABLE planned AS
WITH stop AS (
    SELECT trip_id, route_id, direction_id::INT AS direction_id, midnight, stop_id, stop_sequence::INT AS stop_sequence,
           midnight + secs(arrival_time) AS arrival, midnight + secs(departure_time) AS departure
    FROM stop_times JOIN trips USING (trip_id) JOIN active USING (service_id)
)
SELECT *,
       min(stop_sequence) OVER trip AS first_sequence,
       max(stop_sequence) OVER trip AS last_sequence,
       first_value(departure) OVER (trip ORDER BY stop_sequence) AS start,
       row_number() OVER (PARTITION BY trip_id, midnight, stop_id ORDER BY stop_sequence) AS visit,
       count(*) OVER (PARTITION BY trip_id, midnight, stop_id) AS visits
FROM stop WINDOW trip AS (PARTITION BY trip_id, midnight)
"""
MATCHED = """
CREATE OR REPLACE TEMP TABLE matched AS
SELECT route_id, direction_id, start, any_value(trip_id) AS trip_id
FROM (SELECT DISTINCT route_id, direction_id, start, trip_id, midnight FROM planned)
SEMI JOIN seen USING (route_id, direction_id, start)
GROUP BY ALL HAVING count(*) = 1
"""
DELAYS = """
WITH event AS (
    SELECT p.*,
           -- vehicles wait at the first stop, so only leaving it can be late
           CASE WHEN stop_sequence = first_sequence THEN p.departure ELSE p.arrival END AS planned,
           CASE WHEN stop_sequence = first_sequence THEN s.departure ELSE s.arrival END AS actual,
           -- arriving early is harmless if the vehicle waits, and nobody boards at the last stop
           CASE WHEN stop_sequence < last_sequence THEN s.departure - p.departure END AS departure_delay
    FROM planned p
    JOIN matched USING (route_id, direction_id, start, trip_id)
    JOIN seen s USING (route_id, direction_id, start, stop_id, visit, visits)
)
SELECT route_id, route_short_name AS line, direction_id, trip_id, to_timestamp(start) AS trip_start,
       stop_sequence, stop_id, stop_name,
       to_timestamp(planned) AS planned_at, to_timestamp(actual) AS actual_at, (actual - planned)::INT AS delay_seconds,
       departure_delay::INT AS departure_delay_seconds
FROM event LEFT JOIN routes USING (route_id) LEFT JOIN stops USING (stop_id)
WHERE actual IS NOT NULL
ORDER BY route_id, direction_id, trip_start, stop_sequence
"""


def load_active_services(con, days):
    """Which services run on each (day, midnight)."""
    con.execute("CREATE TEMP TABLE active (service_id VARCHAR, midnight BIGINT)")
    for day, start in days:
        con.execute(f"""
            INSERT INTO active
            SELECT service_id, $start::BIGINT FROM (
                SELECT service_id FROM calendar
                WHERE {day:%A} = '1' AND $day BETWEEN start_date AND end_date
                EXCEPT SELECT service_id FROM calendar_dates WHERE date = $day AND exception_type = '2'
                UNION SELECT service_id FROM calendar_dates WHERE date = $day AND exception_type = '1'
            )""", {"day": f"{day:%Y%m%d}", "start": start})


def read_zone(timetable):
    with zipfile.ZipFile(timetable) as archive, archive.open("agency.txt") as file:
        return ZoneInfo(next(csv.DictReader(io.TextIOWrapper(file, "utf-8-sig")))["agency_timezone"])


def load_timetable(timetable, day):
    """A database with every trip planned for one service day, ready for write_delays."""
    zone = read_zone(timetable)
    con = duckdb.connect()
    with zipfile.ZipFile(timetable) as archive, tempfile.TemporaryDirectory() as folder:
        for name in TIMETABLE_FILES:
            table = con.read_csv(archive.extract(f"{name}.txt", folder), header=True, delimiter=",", quotechar='"',
                                 escapechar='"', all_varchar=True)
            # stop_times is over 1 GB and only read once, the others are still needed when the files are gone
            table.create_view(name) if name == "stop_times" else table.create(name)
        con.execute("""CREATE MACRO secs(clock) AS split_part(clock, ':', 1)::INT * 3600
                       + split_part(clock, ':', 2)::INT * 60 + split_part(clock, ':', 3)::INT""")
        yesterday = day - timedelta(1)
        load_active_services(con, [(day, midnight(day, zone)), (yesterday, midnight(yesterday, zone))])
        con.execute(PLANNED)
    return con


def write_delays(con, updates, start, path):
    """Write one row per stop reached in these updates. Returns how many trips matched the timetable."""
    with tempfile.TemporaryDirectory() as folder:
        seen = Path(folder) / "seen.csv"
        write_observed(seen, updates, start)
        con.execute("DROP TABLE IF EXISTS seen")
        con.read_csv(str(seen), header=True, delimiter=",", dtype={
            "route_id": "VARCHAR", "direction_id": "INT", "start": "BIGINT", "stop_id": "VARCHAR",
            "visit": "BIGINT", "visits": "BIGINT", "arrival": "BIGINT", "departure": "BIGINT"}).create("seen")
    con.execute(MATCHED)
    con.sql(DELAYS).write_parquet(str(path))
    return con.execute("SELECT count(*) FROM matched").fetchone()[0]


def write_canceled(con, keys, start, path):
    con.execute("CREATE TABLE canceled (route_id VARCHAR, direction_id INT, start BIGINT)")
    if keys:
        con.executemany("INSERT INTO canceled VALUES (?, ?, ?)",
                        [(route, direction, start + seconds(clock)) for route, direction, clock in keys])
    path.parent.mkdir(parents=True, exist_ok=True)
    con.sql("""SELECT route_id, route_short_name AS line, direction_id, to_timestamp(start) AS trip_start
               FROM canceled LEFT JOIN routes USING (route_id) ORDER BY ALL""").write_parquet(str(path))


def build(city, day, force=False):
    """Rebuild one day from raw. Returns its path, or None if there is nothing new."""
    timetable = pick_timetable(city, day)
    start = midnight(day, read_zone(timetable))
    snapshots = find_snapshots(city, day, start)
    path = CLEAN / f"city={city}" / f"date={day}" / "delays.parquet"
    if not snapshots or not force and path.exists() and path.stat().st_mtime > max(
            snapshot.stat().st_mtime for snapshot in snapshots):
        return None
    updates = last_updates((parse(snapshot.read_bytes()) for snapshot in snapshots), day)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    canceled = [key for key, update in updates.items() if update.trip.schedule_relationship == CANCELED]
    with load_timetable(timetable, day) as con:
        write_canceled(con, canceled, start, CLEAN.parent / "canceled_trips" / f"city={city}" / f"date={day}" / "trips.parquet")
        matched = write_delays(con, updates, start, partial)
        rows = con.execute("SELECT count(*) FROM read_parquet(?)", [str(partial)]).fetchone()[0]
    os.replace(partial, path)
    log.info("%s %s: %d stops reached, %d of %d trips matched, %d canceled, from %d snapshots",
             city, day, rows, matched, len(updates) - len(canceled), len(canceled), len(snapshots))
    return path


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    forced = [date.fromisoformat(arg) for arg in sys.argv[1:]]
    for city in CITIES:
        folders = (RAW / f"city={city}" / "feed=trip_updates").glob("date=*")
        for day in forced or sorted(date.fromisoformat(folder.name[5:]) for folder in folders):
            if not build(city, day, force=bool(forced)):
                log.info("%s %s: nothing new", city, day)


if __name__ == "__main__":
    main()
