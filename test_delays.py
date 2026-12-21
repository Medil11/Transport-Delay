import lzma
import zipfile
from datetime import date, datetime
from zoneinfo import ZoneInfo

import duckdb
import pytest
from google.transit import gtfs_realtime_pb2

import delays

ZONE = ZoneInfo("Europe/Helsinki")
SATURDAY = date(2026, 12, 19)
TRIPS = {  # trip: (service, [(stop, planned time)])
    "day": ("sat", [("A", "12:00:00"), ("B", "12:10:00"), ("C", "12:20:00")]),
    "loop": ("sat", [("A", "13:00:00"), ("B", "13:10:00"), ("A", "13:20:00")]),
    "late_friday": ("fri", [("A", "25:10:00"), ("B", "25:20:00")]),
    "twin1": ("sat", [("A", "15:00:00"), ("B", "15:10:00")]),
    "twin2": ("sat", [("A", "15:00:00"), ("B", "15:10:00")]),
    "removed": ("off", [("A", "16:00:00"), ("B", "16:10:00")]),
}


def at(clock, day=19):
    hours, minutes, seconds = map(int, clock.split(":"))
    return int(datetime(2026, 12, day, hours, minutes, seconds, tzinfo=ZONE).timestamp())


@pytest.fixture(autouse=True)
def folders(tmp_path, monkeypatch):
    monkeypatch.setattr(delays, "RAW", tmp_path / "raw")
    monkeypatch.setattr(delays, "CLEAN", tmp_path / "clean")
    path = tmp_path / "raw/city=x/feed=timetable/date=2026-12-19/20261219T054927Z.zip"
    path.parent.mkdir(parents=True)
    week = "monday,tuesday,wednesday,thursday,friday,saturday,sunday"
    files = {
        "agency": ["agency_id,agency_timezone", "X,Europe/Helsinki"],
        "calendar": [f"service_id,{week},start_date,end_date", "sat,0,0,0,0,0,1,0,20261201,20261231",
                     "fri,0,0,0,0,1,0,0,20261201,20261231", "off,0,0,0,0,0,1,0,20261201,20261231"],
        "calendar_dates": ["service_id,date,exception_type", "off,20261219,2"],
        "routes": ["route_id,route_short_name", "1001,1"],
        "stops": ["stop_id,stop_name", 'A,"Market, north"', "B,Beach", "C,Castle"],
        "trips": ["route_id,service_id,trip_id,direction_id"] + [f"1001,{s},{t},0" for t, (s, _) in TRIPS.items()],
        "stop_times": ["trip_id,arrival_time,departure_time,stop_id,stop_sequence"] + [
            f"{trip},{clock},{clock},{stop},{n}"
            for trip, (_, stops) in TRIPS.items() for n, (stop, clock) in enumerate(stops, 1)],
    }
    with zipfile.ZipFile(path, "w") as archive:
        for name, lines in files.items():
            archive.writestr(f"{name}.txt", "\n".join(lines) + "\n")


def snapshot(taken, *trips):
    """Save a snapshot. Each trip is (start_time, [(stop, arrival, departure, observed)], canceled)."""
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    for number, (start, stops, canceled) in enumerate(trips):
        entity = message.entity.add(id=str(number))
        trip = entity.trip_update.trip
        trip.route_id, trip.direction_id, trip.start_date, trip.start_time = "1001", 0, "20261219", start
        trip.schedule_relationship = delays.CANCELED if canceled else 0
        for stop, arrival, departure, observed in stops:
            update = entity.trip_update.stop_time_update.add(stop_id=stop)
            update.arrival.time, update.departure.time = arrival, departure
            if observed:
                update.arrival.uncertainty = update.departure.uncertainty = 0
    path = delays.RAW / f"city=x/feed=trip_updates/date={taken[:4]}-{taken[4:6]}-{taken[6:8]}/{taken}.pb.xz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(lzma.compress(message.SerializeToString()))


def rows(force=False):
    path = delays.build("x", SATURDAY, force)
    return duckdb.read_parquet(str(path)).project("trip_id, stop_sequence, delay_seconds").fetchall()


def test_only_reached_stops_count_and_the_first_uses_departure():
    stops = [("A", at("11:50:00"), at("12:01:00"), True), ("B", at("12:12:00"), at("12:12:30"), True),
             ("C", at("12:19:00"), at("12:19:00"), False)]  # C is only predicted
    snapshot("20261219T101500Z", ("12:00:00", stops, False))
    assert rows() == [("day", 1, 60), ("day", 2, 120)]


def test_last_snapshot_wins():
    snapshot("20261219T101500Z", ("12:00:00", [("B", at("12:12:00"), at("12:12:00"), True)], False))
    snapshot("20261219T101530Z", ("12:00:00", [("B", at("12:13:00"), at("12:13:00"), True)], False))
    assert rows() == [("day", 2, 180)]


def test_loop_trip_pairs_each_visit_to_the_same_stop():
    stops = [(s, at(c), at(c), True) for s, c in [("A", "13:00:00"), ("B", "13:10:00"), ("A", "13:21:00")]]
    snapshot("20261219T113000Z", ("13:00:00", stops, False))
    assert rows() == [("loop", 1, 0), ("loop", 2, 0), ("loop", 3, 60)]


def test_trip_after_midnight_matches_the_previous_service_day():
    snapshot("20261218T233000Z", ("01:10:00", [("B", at("01:20:30"), at("01:20:30"), True)], False))
    assert rows() == [("late_friday", 2, 30)]


@pytest.mark.parametrize("start, canceled", [("15:00:00", False), ("16:00:00", False), ("12:00:00", True)])
def test_ambiguous_removed_and_canceled_trips_are_left_out(start, canceled):
    clock = start[:3] + "10:00"
    snapshot("20261219T143000Z", (start, [("B", at(clock), at(clock), True)], canceled))
    assert rows() == []


def test_departure_delay_is_kept_except_at_the_last_stop():
    stops = [("A", at("11:50:00"), at("12:01:00"), True), ("B", at("12:08:00"), at("12:10:30"), True),
             ("C", at("12:18:00"), at("12:25:00"), True)]
    snapshot("20261219T103000Z", ("12:00:00", stops, False))
    table = duckdb.read_parquet(str(delays.build("x", SATURDAY)))
    assert table.project("delay_seconds, departure_delay_seconds").fetchall() == [(60, 60), (-120, 30), (-120, None)]


def test_canceled_trips_are_listed():
    snapshot("20261219T103000Z", ("12:00:00", [], True), ("13:00:00", [], False))
    delays.build("x", SATURDAY)
    path = delays.CLEAN.parent / "canceled_trips/city=x/date=2026-12-19/trips.parquet"
    assert duckdb.read_parquet(str(path)).project("line, epoch(trip_start)::BIGINT").fetchall() == [("1", at("12:00:00"))]


def test_rebuilds_only_when_there_is_new_data():
    snapshot("20261219T101500Z", ("12:00:00", [("B", at("12:12:00"), at("12:12:00"), True)], False))
    first = rows()
    assert delays.build("x", SATURDAY) is None
    assert rows(force=True) == first


def test_service_day_starts_twelve_hours_before_noon_when_clocks_change():
    assert delays.midnight(date(2026, 3, 29), ZONE) == datetime(2026, 3, 28, 23, tzinfo=ZONE).timestamp()
