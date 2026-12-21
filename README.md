# Transit delays

Which Helsinki lines can you rely on, and when are they late? This project collects the live feeds, measures real
delays at every stop, ranks the lines, and shows how late each vehicle is right now.

## Run

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python collector.py          # collect until Ctrl+C
.venv\Scripts\python collector.py --once   # one round, then exit
.venv\Scripts\python delays.py              # build the delay table for every day with new data
.venv\Scripts\python delays.py 2026-12-19   # rebuild one day
.venv\Scripts\python ranking.py             # rank the lines, after delays.py
.venv\Scripts\python -m pytest
```

## What it saves

Everything is stored exactly as published, in `data/raw/city=<city>/feed=<feed>/date=<UTC date>/`:

| Feed | Checked | Content |
|---|---|---|
| `vehicle_positions` | every 30 s | Where each vehicle is (GTFS-Realtime, xz) |
| `trip_updates` | every 30 s | Predicted arrival times per stop (GTFS-Realtime, xz) |
| `timetable` | every hour, saved when changed | Planned times (GTFS zip) |

Files are named after the publisher's timestamp, so collecting the same snapshot twice never creates a duplicate.

Helsinki publishes neither delays nor trip IDs. A delay is the predicted time minus the planned time, matched on
`route_id`, `direction_id`, `start_date` and `start_time`. That is why each timetable version is kept.

## The delay table

`data/clean/stop_delays/city=<city>/date=<trip start date>/delays.parquet` has one row per stop a vehicle really reached:
`route_id`, `line`, `direction_id`, `trip_id`, `trip_start`, `stop_sequence`, `stop_id`, `stop_name`, `planned_at`,
`actual_at`, `delay_seconds` (negative means early), `departure_delay_seconds` (empty at the last stop).

- **Only real events count.** HSL marks them with `uncertainty: 0`. Predictions are left out, even once their time has passed.
- **The first stop uses departure time**, every other stop uses arrival: vehicles wait at the first stop before leaving.
- **Left out:** canceled trips (listed in `data/clean/canceled_trips/` instead), and trips that match no timetable trip or more than one. The log counts them.
- **Safe to rerun:** a day is rebuilt from raw and replaced in one step, so reruns never create duplicates.

```python
import duckdb
duckdb.sql("""
    SELECT line, count(*) AS stops, median(delay_seconds) AS median_delay
    FROM 'data/clean/stop_delays/*/*/*.parquet' GROUP BY line ORDER BY median_delay DESC
""").show()
```

## The line ranking

`data/results/city=<city>/lines.parquet` ranks the lines by their share of stops on time. `hours.parquet` has the same
numbers for each weekday and hour, on the city's own clock.

- **On time** is our own definition, not an official one: arrives at most 3 minutes late and leaves at most 1 minute early.
- **Early is about leaving**, because that is what makes people miss it. A vehicle that arrives early and waits is on
  time, and so is one that reaches its last stop early.
- **Lines with under 30 trips are left out:** their numbers say more about luck than about the line.
- **Cancellations are a count**, not a rate: they are too rare to compare lines on.

## Kafka (optional)

With `KAFKA_SERVERS` set, the collector also publishes each new snapshot to `transit.vehicle_positions` and
`transit.trip_updates`. The key is the city, and the value is the same xz data as the raw file. The raw file is always
saved first, so Kafka being down never loses data. Needs Docker.

```powershell
docker compose up -d
$env:KAFKA_SERVERS = "localhost:9092"
.venv\Scripts\python collector.py
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092   # messages per topic
```

## Live delays

With Kafka and the collector running, start this in a second window:

```powershell
.venv\Scripts\python live.py   # until Ctrl+C
```

It reads `transit.trip_updates` and replaces `data/live/running/city=<city>/delays.parquet` after each snapshot: one row
per running trip, at the last stop it reached, with the same columns as the delay table plus `snapshot_at`.

- **Same logic as the daily table:** both use the code in `delays.py`, so they cannot disagree on what a delay is.
- **Catches up at once:** a snapshot holds the full state, so after a stop it skips to the newest one. The daily table
  still uses every snapshot, from the raw files.
- **Safe to restart:** its place in Kafka is saved only after the table is written.
- **Slow first update:** loading the timetable takes about 30 s, once per day. Later updates take about a second.

```python
import duckdb
duckdb.sql("""
    SELECT line, stop_name, delay_seconds FROM 'data/live/running/*/*.parquet' ORDER BY delay_seconds DESC LIMIT 10
""").show()
```

Source: [HSL GTFS-RT](https://hsldevcom.github.io/gtfs_rt).
