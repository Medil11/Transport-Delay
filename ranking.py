"""Rank the lines by how often they are on time, and measure each hour of the week.

Run `python ranking.py` after `python delays.py`.
"""
import logging
from datetime import date
from pathlib import Path

import duckdb

import delays

RESULTS = Path(__file__).parent / "data" / "results"
EARLY_SECONDS, LATE_SECONDS = 60, 180  # our own definition of on time, not an official one
MIN_TRIPS = 30  # fewer trips say more about luck than about the line

log = logging.getLogger("ranking")

# Early means leaving too soon, because that is what makes people miss it. Late means arriving too late.
STOPS = """
CREATE VIEW stops AS
SELECT *, delay_seconds > $late AS late,
       delay_seconds <= $late AND coalesce(departure_delay_seconds < -$early, false) AS early
FROM read_parquet($path)
"""
SHARES = """count(*) AS stops, avg((NOT early AND NOT late)::INT) AS on_time, avg(early::INT) AS early,
       avg(late::INT) AS late, median(delay_seconds) AS median_delay_seconds"""
LINES = f"""
WITH line AS (SELECT line, count(DISTINCT (trip_id, trip_start)) AS trips, {SHARES} FROM stops GROUP BY line),
     canceled AS (SELECT line, count(*) AS canceled FROM read_parquet($canceled) GROUP BY line)
SELECT rank() OVER (ORDER BY on_time DESC) AS rank, line.*, coalesce(canceled, 0) AS canceled
FROM line LEFT JOIN canceled USING (line)
WHERE trips >= $min_trips
ORDER BY rank, line
"""
HOURS = f"""
SELECT isodow(planned_at AT TIME ZONE $zone) AS weekday, hour(planned_at AT TIME ZONE $zone) AS hour, {SHARES}
FROM stops GROUP BY ALL ORDER BY ALL
"""


def rank(city):
    """Write lines.parquet and hours.parquet (weekday 1 is Monday), and return the ranked lines."""
    zone = delays.read_zone(delays.pick_timetable(city, date.today())).key
    folder = RESULTS / f"city={city}"
    folder.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        path = str(delays.CLEAN / f"city={city}" / "*" / "delays.parquet")
        con.execute(STOPS.replace("$path", f"'{path}'").replace("$late", str(LATE_SECONDS))
                    .replace("$early", str(EARLY_SECONDS)))  # a view cannot hold parameters
        canceled = str(delays.CLEAN.parent / "canceled_trips" / f"city={city}" / "*" / "trips.parquet")
        con.sql(LINES, params={"canceled": canceled, "min_trips": MIN_TRIPS}).write_parquet(str(folder / "lines.parquet"))
        con.sql(HOURS, params={"zone": zone}).write_parquet(str(folder / "hours.parquet"))
        lines = con.execute("""SELECT rank, line, trips, on_time, early, late, median_delay_seconds, canceled
                               FROM read_parquet(?)""", [str(folder / "lines.parquet")]).fetchall()
        total, days, on_time = con.execute("""SELECT count(DISTINCT line), count(DISTINCT date),
                                              avg((NOT early AND NOT late)::INT) FROM stops""").fetchone()
    log.info("%s: %.1f%% of stops on time over %d days, %d lines ranked, %d left out with under %d trips",
             city, on_time * 100, days, len(lines), total - len(lines), MIN_TRIPS)
    return lines


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for city in delays.CITIES:
        lines = rank(city)
        print("rank  line   trips  on time  early   late  median  canceled")
        for number, line, trips, on_time, early, late, median, canceled in lines[:10] + lines[10:][-10:]:
            print(f"{number:4}  {line:5} {trips:6}  {on_time:7.1%} {early:6.1%} {late:6.1%} {median:6.0f}s {canceled:9}")


if __name__ == "__main__":
    main()
