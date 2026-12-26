# Air quality data ingestion adapter

This project reads air-quality measurements from the provided mock source API, validates and deduplicates them, then publishes valid readings to RabbitMQ and stores valid and rejected records in PostgreSQL.

## Architecture

```mermaid
flowchart LR
    S[Mock source API] -->|OAuth token and paginated readings| A[Adapter]
    A -->|Valid readings, persistent messages| R[RabbitMQ queue]
    A -->|Valid readings and quarantine records| P[(PostgreSQL)]
    A -->|Scheduled incremental runs| S
```

## Requirements

- Docker Desktop with Docker Compose
- The provided `mock_source_api.py`

Docker Compose starts the mock API, the adapter scheduler, PostgreSQL, and RabbitMQ. The adapter container connects to the other containers by their Compose service names.

## Configure and run

1. Copy `.env.example` to `.env` in the project directory.
2. Open `.env` and enter the mock API credentials supplied with the assignment. Keep `.env` private; it is excluded by `.gitignore`.
3. From PowerShell, change to this project directory and start the services:

   ```powershell
   docker compose up -d --build
   ```

4. Check service health and adapter logs:

   ```powershell
   docker compose ps
   docker compose logs -f adapter
   ```

   Press `Ctrl+C` to stop following logs. This does not stop the containers.

5. Stop the services when finished:

   ```powershell
   docker compose down
   ```

The database schema is initialized from `schema.sql` when PostgreSQL first creates its data volume. To preserve collected data, use `docker compose down` without `-v`.

## Configuration

The main adapter settings are read from `.env` and passed into the adapter container by `docker-compose.yml`.

| Setting | Example | Purpose |
| --- | ---: | --- |
| `FETCH_MODE` | `incremental` | Start from the latest stored observation time. |
| `RUN_INTERVAL_SECONDS` | `60` | Delay between scheduler runs. |
| `MAX_ATTEMPTS` | `5` | Maximum API retry attempts. |
| `PAGE_SIZE` | `10000` | Maximum readings requested per API page. |
| `API_TIMEOUT_SECONDS` | `15` | Timeout for each HTTP request. |
| `PUBLISH_BATCH_SIZE` | `500` | Number of messages sent before waiting for RabbitMQ confirmations. |

The values above are example settings. The mock source API settings in `.env` control its simulated delays, failures, rate limits, and live data mode.

## Processing behavior

1. The adapter requests a fresh access token for each page. If a page still returns 401, it refreshes the token and retries that page once.
2. Transient HTTP failures are retried with backoff. Each request uses the configured timeout.
3. Records are validated. Invalid records are written to the `quarantine` table with a reason.
4. Valid records are deduplicated using `(device_id, observed_at)`. If the same key appears more than once in a fetch, the later record is kept.
5. Valid records are published as persistent JSON messages to the durable `aq.readings.queue` queue. Publisher confirmations are checked in groups of `PUBLISH_BATCH_SIZE`.
6. Valid records are inserted or updated in PostgreSQL. The database unique key is also `(device_id, observed_at)`.

Publishing occurs before database writes. This avoids advancing the stored incremental watermark if publishing fails. If a failure happens after some messages have reached RabbitMQ, a retry can publish those messages again. Consumers should therefore treat `(device_id, observed_at)` as an idempotency key.

## Data and SQL

- `readings` contains valid, deduplicated observations.
- `quarantine` contains rejected observations and their validation reasons.
- `queries.sql` contains example queries for latest readings, city/day summaries, highest-average devices by city, observation gaps, and devices without a recent observation.
- `schema.sql` defines the tables, uniqueness constraint, and indexes.

### Query output snapshots

These are summarized outputs from the populated local database. Query 1 returns one row per device, so its full result has 200 rows.

| Query | Output observed |
| --- | --- |
| Latest reading for each device | 200 rows, one for each device. |
| City/day PM2.5 average and maximum | Example rows: Udaipur, 2026-11-01, average 84.35, maximum 222.0; Jaipur, 2026-11-02, average 85.73, maximum 252.6; Jodhpur, 2026-11-02, average 85.95, maximum 225.0; Kota, 2026-11-02, average 83.93, maximum 208.9; Udaipur, 2026-11-02, average 87.29, maximum 239.3. |
| Highest-average device in each city | Jaipur AQ-0107: 88.76; Jodhpur AQ-0016: 88.68; Kota AQ-0014: 87.36; Udaipur AQ-0082: 88.81. |
| Gaps longer than 30 minutes | 378 gap periods across 200 devices; the longest observed gap was 49 days, 9 hours, 16 minutes. |
| No reading in the final two hours of the dataset | 0 devices at the time of the query. |

### Index rationale

- The unique constraint on `(device_id, observed_at)` creates a B-tree index that enforces the idempotency key and supports upserts. Its key order also helps per-device latest-reading and consecutive-reading gap queries.
- `readings_city_observed_at_idx` on `(city, observed_at)` supports city and time lookups and is a useful access path for city/day analysis when a city or time range is filtered.
- `readings_observed_at_idx` on `(observed_at)` supports finding the dataset end and looking up readings in a time window.
- The city/day and city/device queries aggregate many rows; PostgreSQL may still choose a sequential scan when that is cheaper. I would compare `EXPLAIN (ANALYZE, BUFFERS)` plans at production scale before adding wider indexes.

## Tests

The unit tests can be run from an activated project virtual environment:

```powershell
python -m pytest -q
```

The project tests passed locally: **3 passed**. Docker Compose configuration was also checked with `docker compose config --quiet`.

## Full run summary

One completed full fetch reported:

| Measure | Result |
| --- | ---: |
| Records fetched | 101,372 |
| Valid before deduplication | 100,116 |
| Quarantined | 1,256 |
| Duplicate valid records | 1,900 (980 exact resends and 920 corrected resends) |
| Unique records after deduplication | 98,216 |
| Published to RabbitMQ and saved or updated in PostgreSQL | 98,216 |
| API errors | Two 503 responses; both retries succeeded |

The mock API adds live readings and injects failures, so counts vary between runs. These values describe one observed run, not fixed expected totals.

## Data findings

### Shape and reporting interval

In a database snapshot ending at `2026-12-25 20:47:56 UTC`, there were 156,339 readings from 200 devices, across four cities and 13 city/ward combinations. The observations ranged from `2026-11-01 00:00:00 UTC` to that snapshot time. A cadence query on a later populated snapshot returned 156,524 consecutive device intervals; both the median and 90th percentile were 15 minutes.

### Quality issues and duplicates

In one full fetch of 100,590 source records, 99,345 passed validation and 1,245 were quarantined:

| Validation reason | Records |
| --- | ---: |
| PM2.5 outside 0–1,000 | 622 |
| PM2.5 not numeric | 328 |
| Invalid timestamp | 200 |
| Missing device ID | 95 |
| **Total quarantined** | **1,245** |

Text values that parse as numbers are converted to numeric values. Records with missing device IDs, non-UTC or invalid timestamps, nonnumeric PM2.5, or PM2.5 outside the accepted range are retained in `quarantine` with their raw data and reason.

That fetch also contained 1,899 duplicate valid records: 982 exact resends and 917 corrected resends. Deduplication kept the last record seen for each `(device_id, observed_at)` key, so a later corrected value replaces the earlier one. It left 97,446 unique valid readings.

### Gaps and patterns

The gap query found 378 periods longer than 30 minutes across all 200 devices, with a mean gap of 37,641.2 minutes. There were 200 gaps of at least one day; the longest was 49 days, 9 hours, 16 minutes. Another 178 gaps were under one day and involved 121 devices; the longest in that group was one hour. The row-level query returns each device ID with its gap start and end. A consumer should distinguish a sensor outage from a legitimate period with no reading before treating a gap as missing pollution data.

City summaries in the observed snapshot were close in average PM2.5: Udaipur 85.4, Jodhpur 85.4, Jaipur 85.2, and Kota 84.9. Jaipur had the highest city maximum at 252.6. The highest-average ward was Fatehpura in Udaipur at 86.1 across 8,675 readings. The PM2.5/PM10 correlation was 0.956, and the average PM10-to-PM2.5 ratio was 1.65. These are descriptive results from this synthetic dataset, not conclusions about health or city-wide air quality.

### Questions for the data owner

- What are the units, calibration process, and intended interpretation of each pollutant and temperature field?
- Are the accepted PM2.5 range and UTC timestamp requirement official validation rules, or should other ranges and time zones be accepted?
- Does a resend with the same device and timestamp always represent a correction, and is there a source version or correction timestamp we should retain?
- Are device and ward identifiers stable over time, and how should retired, moved, or newly registered sensors be represented?
- What service-level expectation should consumers use for gaps, late readings, and backfilled data?

## Scaling to 50 source APIs

For 50 APIs running every 15 minutes, I would keep one adapter implementation but give every source its own configuration, credentials, checkpoint, rate limit, and failure status. A durable scheduler such as a managed workflow service would start bounded, isolated runs and prevent overlapping runs for the same source. Workers could scale horizontally while respecting each API's concurrency and rate limits. I would use a secrets manager, per-source queues or routing keys, database-level source identifiers, and idempotent writes. Metrics and alerts would cover run freshness, success rate, retries, quarantine rate, queue depth, and database failures. A dead-letter path and replay procedure would make persistent message failures inspectable.

## What I would do with more time

- Add integration and fault-injection tests for 401 token refresh, repeated 429/5xx responses, RabbitMQ outages, database failures, and scheduler recovery.
- Add consumer-side idempotency examples and end-to-end tests using disposable PostgreSQL and RabbitMQ services.
- Measure query plans and ingestion throughput at a larger dataset size before choosing additional indexes or partitioning.
- Add monitoring metrics and a dead-letter queue, then document alert thresholds and an operator replay procedure.
