import duckdb
import pytest

import delays
import ranking
from test_delays import folders  # noqa: F401, a fixture


@pytest.fixture(autouse=True)
def tables(tmp_path, monkeypatch):
    monkeypatch.setattr(ranking, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(ranking, "MIN_TRIPS", 2)
    stops = [  # line, trip, planned (UTC), arrival delay, departure delay
        ("good", "a", "2026-12-19 22:30", -120, 0),     # early but waits
        ("good", "b", "2026-12-19 22:30", -300, None),  # early at the last stop
        ("bad", "c", "2026-12-21 06:00", -61, -61),     # leaves too early
        ("bad", "d", "2026-12-21 06:00", 181, 170),     # arrives too late
        ("bad", "d", "2026-12-21 06:05", 180, 190),     # just on time
        ("rare", "e", "2026-12-21 06:00", 0, 0),
    ]
    for name, columns, rows in [
        ("clean/city=x/date=2026-12-19/delays.parquet",
         "line, trip_id, planned_at::TIMESTAMPTZ AS planned_at, delay_seconds, departure_delay_seconds, 0 AS trip_start",
         [(line, trip, f"{planned}:00+00", arrival, departure) for line, trip, planned, arrival, departure in stops]),
        ("canceled_trips/city=x/date=2026-12-19/trips.parquet", "line", [("bad",), ("gone",)]),
    ]:
        path = tmp_path / name
        path.parent.mkdir(parents=True)
        names = "line, trip_id, planned_at, delay_seconds, departure_delay_seconds" if len(rows[0]) > 1 else "line"
        marks = ", ".join("(" + ", ".join("?" * len(row)) + ")" for row in rows)
        duckdb.sql(f"SELECT {columns} FROM (VALUES {marks}) AS t({names})",
                   params=[value for row in rows for value in row]).write_parquet(str(path))
    assert delays.CLEAN == tmp_path / "clean"


def test_lines_are_ranked_by_on_time_share():
    lines = ranking.rank("x")
    assert [(number, line, trips, canceled) for number, line, trips, *_, canceled in lines] == [
        (1, "good", 2, 0), (2, "bad", 2, 1)]  # "rare" has too few trips
    assert lines[0][3:6] == (1, 0, 0)
    assert lines[1][3:6] == pytest.approx((1 / 3, 1 / 3, 1 / 3))


def test_hours_use_the_city_clock():
    ranking.rank("x")
    hours = duckdb.read_parquet(str(ranking.RESULTS / "city=x/hours.parquet")).project("weekday, hour, stops").fetchall()
    assert hours == [(1, 8, 4), (7, 0, 2)]  # 22:30 UTC on Saturday is already Sunday in Helsinki
