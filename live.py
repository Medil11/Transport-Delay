"""Keep the current delay of every running vehicle up to date, from the snapshots in Kafka.

Run `python live.py` next to the collector, until Ctrl+C.
"""
import logging
import os
import tempfile
import time
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import duckdb
from confluent_kafka import Consumer

import delays

LIVE = Path(__file__).parent / "data" / "live" / "running"
load_timetable = lru_cache(maxsize=4)(delays.load_timetable)  # slow to load, so kept until its day is over

log = logging.getLogger("live")


def update(city, data):
    """Replace the city's table: one row per running trip, at the last stop it reached."""
    message = delays.parse(data)
    taken = message.header.timestamp
    days = {entity.trip_update.trip.start_date for entity in message.entity
            if entity.trip_update.trip.schedule_relationship != delays.CANCELED}
    path = LIVE / f"city={city}" / "delays.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    with tempfile.TemporaryDirectory() as folder:
        # with no trips at all, any day gives the empty table
        for name in days or {f"{datetime.fromtimestamp(taken, timezone.utc):%Y%m%d}"}:
            day = datetime.strptime(name, "%Y%m%d").date()
            timetable = delays.pick_timetable(city, day)
            running = {key: trip for key, trip in delays.last_updates([message], day).items()
                       if trip.stop_time_update and not delays.observed(trip.stop_time_update[-1].arrival)}
            start = delays.midnight(day, delays.read_zone(timetable))
            delays.write_delays(load_timetable(timetable, day), running, start, Path(folder) / f"{name}.parquet")
        with duckdb.connect() as con:
            con.read_parquet(f"{folder}/*.parquet").query("stop", f"""
                SELECT to_timestamp({taken}) AS snapshot_at, * FROM stop
                QUALIFY row_number() OVER (PARTITION BY trip_id, trip_start ORDER BY stop_sequence DESC) = 1
                ORDER BY delay_seconds DESC""").write_parquet(str(partial))
            trips, median = con.execute("SELECT count(*), median(delay_seconds) FROM read_parquet(?)",
                                        [str(partial)]).fetchone()
    os.replace(partial, path)
    log.info("%s: %d vehicles running, median delay %s s, snapshot is %d s old",
             city, trips, median, time.time() - taken)


def step(consumer):
    """Handle what is waiting. A snapshot holds the full state, so only each city's newest one matters."""
    newest = {}
    for message in consumer.consume(500, timeout=1):
        if message.error():
            log.error("kafka: %s", message.error())
        else:
            newest[message.key().decode()] = message.value()
    for city, data in newest.items():
        try:
            update(city, data)
        except OSError as error:  # no timetable yet, or Windows blocks replacing a file that is being read
            log.error("%s: snapshot skipped, the next one replaces it: %r", city, error)
    if newest:
        consumer.commit()  # after the write, so a crash repeats a snapshot instead of losing it


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    consumer = Consumer({"bootstrap.servers": os.environ.get("KAFKA_SERVERS", "localhost:9092"),
                         "broker.address.family": "v4",  # same reason as in collector.py
                         "group.id": "live-delays", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["transit.trip_updates"])
    try:
        while True:
            step(consumer)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
