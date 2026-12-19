import io
import lzma
import zipfile

import pytest
import requests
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
