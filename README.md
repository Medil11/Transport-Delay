# Transit delays

Which city has the most reliable public transport? This project collects live feeds and measures real delays.
Today it covers Helsinki: a collector for the raw feeds, and a clean table of real delays.

## Run

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python collector.py          # collect until Ctrl+C
.venv\Scripts\python collector.py --once   # one round, then exit
.venv\Scripts\python delays.py              # build the delay table for every day with new data
.venv\Scripts\python delays.py 2026-12-19   # rebuild one day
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
`actual_at`, `delay_seconds` (negative means early).

- **Only real events count.** HSL marks them with `uncertainty: 0`. Predictions are left out, even once their time has passed.
- **The first stop uses departure time**, every other stop uses arrival: vehicles wait at the first stop before leaving.
- **Left out:** canceled trips, and trips that match no timetable trip or more than one. The log counts them.
- **Safe to rerun:** a day is rebuilt from raw and replaced in one step, so reruns never create duplicates.

```python
import duckdb
duckdb.sql("""
    SELECT line, count(*) AS stops, median(delay_seconds) AS median_delay
    FROM 'data/clean/stop_delays/*/*/*.parquet' GROUP BY line ORDER BY median_delay DESC
""").show()
```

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

Source: [HSL GTFS-RT](https://hsldevcom.github.io/gtfs_rt).
