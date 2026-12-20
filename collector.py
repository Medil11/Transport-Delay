"""Save raw live transit feeds, and the timetable needed to turn them into delays.

Run `python collector.py` to collect until Ctrl+C, or add `--once` for a single round.
Set KAFKA_SERVERS (for example localhost:9092) to also publish each new snapshot to Kafka.
"""
import logging
import lzma
import os
import sys
import time
import zipfile
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import requests
from confluent_kafka import KafkaException, Producer
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

RAW = Path(__file__).parent / "data" / "raw"
POLL_SECONDS = 30
TIMETABLE_CHECK_SECONDS = 3600
TIMEOUT = 20

CITIES = {
    "helsinki": {
        "live": {
            "vehicle_positions": "https://realtime.hsl.fi/realtime/vehicle-positions/v2/hsl",
            "trip_updates": "https://realtime.hsl.fi/realtime/trip-updates/v2/hsl",
        },
        "timetable": "https://infopalvelut.storage.hsldev.com/gtfs/hsl.zip",
    },
}

log = logging.getLogger("collector")


def target(city, feed, when, suffix):
    """Path named after the publisher's UTC timestamp, so saving the same snapshot twice is a no-op."""
    return RAW / f"city={city}" / f"feed={feed}" / f"date={when:%Y-%m-%d}" / f"{when:%Y%m%dT%H%M%SZ}{suffix}"


def report_delivery(error, message):
    if error:
        log.error("kafka did not receive %s: %s", message.topic(), error)


def publish(producer, city, feed, data):
    """Queue one snapshot for Kafka. The raw file is already saved, so a failure is only logged."""
    # shortcut: one message per snapshot, split it per trip when one consumer per city is too slow
    try:
        producer.produce(f"transit.{feed}", key=city, value=data, on_delivery=report_delivery)
    except (BufferError, KafkaException) as error:
        log.error("kafka did not accept transit.%s: %r", feed, error)
    producer.poll(0)  # runs report_delivery for earlier snapshots


def save_live(session, city, feed, url, producer=None):
    """Store one snapshot. Returns its path, or None if we already have it."""
    response = session.get(url, timeout=TIMEOUT)
    response.raise_for_status()
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(response.content)  # an error page served as 200 fails here
    if not message.header.timestamp:
        raise ValueError("feed has no timestamp")
    path = target(city, feed, datetime.fromtimestamp(message.header.timestamp, timezone.utc), ".pb.xz")
    if path.exists():
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(path.name + ".partial")
    data = lzma.compress(response.content)
    partial.write_bytes(data)
    os.replace(partial, path)  # readers never see a half-written file
    if producer:
        publish(producer, city, feed, data)
    return path


def save_timetable(session, city, url):
    """Store the timetable if it changed. Returns its path, or None if we already have it."""
    with session.get(url, timeout=TIMEOUT, stream=True) as response:
        response.raise_for_status()
        path = target(city, "timetable", parsedate_to_datetime(response.headers["Last-Modified"]), ".zip")
        if path.exists():
            return None  # only the headers were read
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".partial")
        with partial.open("wb") as file:
            for chunk in response.iter_content(1 << 20):
                file.write(chunk)
    with zipfile.ZipFile(partial) as archive:
        if archive.testzip() or "stop_times.txt" not in archive.namelist():
            raise ValueError("timetable is corrupt or incomplete")
    os.replace(partial, path)
    return path


def attempt(save, session, city, *args):
    """Run one download. A failure is logged and never stops the other feeds. Returns True on success."""
    try:
        path = save(session, city, *args)
    except (OSError, DecodeError, ValueError, KeyError, zipfile.BadZipFile) as error:
        log.error("%s %s failed: %r", city, args[0], error)
        return False
    log.info("%s %s %s", city, args[0], f"saved {path.name} ({path.stat().st_size / 1024:.0f} KB)" if path else "unchanged")
    return True


def collect_live(session, producer=None):
    # shortcut: feeds are fetched one after another, use threads when a round no longer fits in POLL_SECONDS
    return all([attempt(save_live, session, city, feed, url, producer)
                for city, source in CITIES.items() for feed, url in source["live"].items()])


def collect_timetables(session):
    # shortcut: a new timetable pauses live polling while it downloads, use a thread if those gaps matter
    return all([attempt(save_timetable, session, city, source["timetable"]) for city, source in CITIES.items()])


def run(session, producer):
    if "--once" in sys.argv[1:]:
        results = [collect_live(session, producer), collect_timetables(session)]
        return 0 if all(results) else 1
    next_timetable = 0
    while True:
        started = time.monotonic()
        collect_live(session, producer)
        if time.time() >= next_timetable:
            collect_timetables(session)
            next_timetable = time.time() + TIMETABLE_CHECK_SECONDS
        time.sleep(max(0, POLL_SECONDS - (time.monotonic() - started)))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    session = requests.Session()
    session.headers["User-Agent"] = "transit-delays/0.1"
    servers = os.environ.get("KAFKA_SERVERS")
    # v4: the Docker port listens on 127.0.0.1 only, and Windows tries ::1 first for localhost
    producer = Producer({"bootstrap.servers": servers, "broker.address.family": "v4"}) if servers else None
    try:
        sys.exit(run(session, producer))
    finally:
        if producer and (waiting := producer.flush(10)):
            log.error("stopped with %d snapshots not sent to kafka, the raw files are saved", waiting)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("stopped")
