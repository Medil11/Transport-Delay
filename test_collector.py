import io
import lzma
import zipfile

import pytest
import requests
from confluent_kafka import Consumer, Producer, TopicPartition
from google.transit import gtfs_realtime_pb2

import collector


class FakeSession:
    """Answers each URL with (status, body, headers)."""

    def __init__(self, answers):
        self.answers = answers

    def get(self, url, **_):
        status, body, headers = self.answers[url]
        response = requests.Response()
        response.status_code, response.raw = status, io.BytesIO(body)
        response.headers.update(headers)
        return response


def feed(timestamp=1797676915):
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = timestamp
    return message.SerializeToString()


def timetable(name="stop_times.txt"):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, "trip_id\n1\n")
    return buffer.getvalue()


@pytest.fixture(autouse=True)
def raw(tmp_path, monkeypatch):
    monkeypatch.setattr(collector, "RAW", tmp_path)
    return tmp_path


def saved(raw):
    return [path for path in raw.rglob("*") if path.is_file()]


def test_live_snapshot_is_stored_unchanged_and_only_once(raw):
    session = FakeSession({"u": (200, feed(), {})})
    path = collector.save_live(session, "helsinki", "trip_updates", "u")
    assert path == raw / "city=helsinki/feed=trip_updates/date=2026-12-19/20261219T104155Z.pb.xz"
    assert lzma.decompress(path.read_bytes()) == feed()
    assert collector.save_live(session, "helsinki", "trip_updates", "u") is None
    assert saved(raw) == [path]


@pytest.mark.parametrize("status, body", [(200, b"<html>error</html>"), (200, b""), (503, feed()), (200, feed(0))])
def test_bad_live_answer_is_not_stored(raw, status, body):
    assert not collector.attempt(collector.save_live, FakeSession({"u": (status, body, {})}), "helsinki", "x", "u")
    assert saved(raw) == []


def test_one_broken_feed_does_not_stop_the_others(raw, monkeypatch):
    monkeypatch.setattr(collector, "CITIES", {"a": {"live": {"x": "bad"}}, "b": {"live": {"x": "good"}}})
    assert not collector.collect_live(FakeSession({"bad": (500, b"", {}), "good": (200, feed(), {})}))
    assert [path.relative_to(raw).parts[0] for path in saved(raw)] == ["city=b"]


def test_timetable_is_stored_once_per_version(raw):
    headers = {"Last-Modified": "Sat, 19 Dec 2026 05:49:27 GMT"}
    session = FakeSession({"u": (200, timetable(), headers)})
    path = collector.save_timetable(session, "helsinki", "u")
    assert path.name == "20261219T054927Z.zip" and path.read_bytes() == timetable()
    assert collector.save_timetable(session, "helsinki", "u") is None


@pytest.mark.parametrize("body", [b"not a zip", timetable()[:-30], timetable("other.txt")])
def test_bad_timetable_is_never_published(raw, body):
    session = FakeSession({"u": (200, body, {"Last-Modified": "Sat, 19 Dec 2026 05:49:27 GMT"})})
    assert not collector.attempt(collector.save_timetable, session, "helsinki", "u")
    assert not list(raw.rglob("*.zip"))


def test_each_new_snapshot_is_published_once(monkeypatch):
    monkeypatch.setattr(collector, "CITIES", {"helsinki": {"live": {"trip_updates": "u"}}})
    producer = Producer({"bootstrap.servers": "unused", "test.mock.num.brokers": 1})  # a broker simulated in memory
    for timestamp in (1797676915, 1797676915, 1797676945):
        assert collector.collect_live(FakeSession({"u": (200, feed(timestamp), {})}), producer)
    assert producer.flush(10) == 0
    metadata = producer.list_topics("transit.trip_updates", timeout=10)
    servers = ",".join(f"{broker.host}:{broker.port}" for broker in metadata.brokers.values())
    consumer = Consumer({"bootstrap.servers": servers, "group.id": "test", "auto.offset.reset": "earliest",
                         "enable.partition.eof": True})
    partitions = metadata.topics["transit.trip_updates"].partitions
    consumer.assign([TopicPartition("transit.trip_updates", number, 0) for number in partitions])
    received, finished = [], 0
    while finished < len(partitions):
        message = consumer.poll(10)
        assert message is not None, "timed out"
        if message.error():
            finished += 1  # end of this partition
        else:
            received.append((message.key(), lzma.decompress(message.value())))
    consumer.close()
    assert received == [(b"helsinki", feed(1797676915)), (b"helsinki", feed(1797676945))]


def test_kafka_being_down_does_not_lose_the_raw_file(raw):
    producer = Producer({"bootstrap.servers": "127.0.0.1:1", "message.timeout.ms": 200})
    session = FakeSession({"u": (200, feed(), {})})
    assert collector.attempt(collector.save_live, session, "helsinki", "trip_updates", "u", producer)
    assert len(saved(raw)) == 1
    producer.flush(5)
