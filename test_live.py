import duckdb
import pytest
from confluent_kafka import Consumer, Producer

import delays
import live
from test_delays import at, folders, snapshot  # noqa: F401, folders is a fixture


@pytest.fixture(autouse=True)
def output(tmp_path, monkeypatch):
    monkeypatch.setattr(live, "LIVE", tmp_path / "live")


def raw(taken, *trips):
    snapshot(taken, *trips)
    return next(delays.RAW.rglob(f"{taken}.pb.xz")).read_bytes()


def rows():
    return duckdb.read_parquet(str(live.LIVE / "city=x/delays.parquet")).project(
        "trip_id, stop_sequence, delay_seconds").fetchall()


def stops(*reached, then):
    return [(stop, at(clock), at(clock), True) for stop, clock in reached] + [(then[0], at(then[1]), at(then[1]), False)]


def test_one_row_per_running_trip_at_its_last_stop():
    running = stops(("A", "12:00:00"), ("B", "12:12:00"), then=("C", "12:22:00"))
    finished = [(s, at(c), at(c), True) for s, c in [("A", "13:00:00"), ("B", "13:10:00"), ("A", "13:20:00")]]
    live.update("x", raw("20261219T101500Z", ("12:00:00", running, False), ("13:00:00", finished, False)))
    assert rows() == [("day", 2, 120)]


def test_no_running_trips_gives_an_empty_table():
    live.update("x", raw("20261219T101500Z"))
    assert rows() == []


def test_only_the_newest_waiting_snapshot_is_used_and_then_committed(monkeypatch):
    snapshots = [raw("20261219T100130Z", ("12:00:00", stops(("A", "12:01:00"), then=("B", "12:11:00")), False)),
                 raw("20261219T101500Z", ("12:00:00", stops(("B", "12:13:00"), then=("C", "12:23:00")), False))]
    producer = Producer({"bootstrap.servers": "unused", "test.mock.num.brokers": 1})
    for data in snapshots:
        producer.produce("transit.trip_updates", key="x", value=data)
    assert producer.flush(10) == 0
    brokers = producer.list_topics(timeout=10).brokers.values()
    consumer = Consumer({"bootstrap.servers": ",".join(f"{b.host}:{b.port}" for b in brokers), "group.id": "test",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe(["transit.trip_updates"])
    used, update = [], live.update
    monkeypatch.setattr(live, "update", lambda city, data: (used.append(data), update(city, data)))
    for _ in range(20):
        live.step(consumer)
        if used:
            break
    offsets = [part.offset for part in consumer.committed(consumer.assignment(), timeout=10)]
    consumer.close()
    assert used == snapshots[1:]
    assert max(offsets) == 2
    assert rows() == [("day", 2, 180)]
