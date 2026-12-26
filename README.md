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

1. The adapter requests an access token and fetches readings page by page.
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

## Tests

The unit tests can be run from an activated project virtual environment:

```powershell
python -m pytest -q
```

The project tests passed locally: **3 passed**. Docker Compose configuration was also checked with `docker compose config --quiet`.

## Observed full-fetch example

One completed fetch reported 101,372 records fetched, 100,116 valid records, and 1,256 quarantined records. After deduplication, 98,216 unique readings were published and saved or updated. The mock API can change its generated data between runs, so these counts are a run snapshot, not fixed expected totals.

## Possible production improvements

- Add monitoring and alerts for repeated API failures, queue growth, and database write failures.
- Add a dead-letter queue and define how consumers handle poison messages.
- Add integration tests that run against temporary PostgreSQL and RabbitMQ instances.
- Review token reuse, rate-limit coordination, and parallel page fetching with the source API owner before increasing throughput.
- For many source APIs, use a shared adapter framework with per-source configuration and isolated checkpoints, credentials, queues, and failure metrics.
