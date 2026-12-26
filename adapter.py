import math
import os
import sys
import time
import threading
from pika import spec
import json
import pika
import psycopg
from psycopg.types.json import Jsonb
from collections import Counter
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

import requests

load_dotenv()
API_BASE_URL = os.environ.get("SOURCE_API_URL")
CLIENT_ID = os.environ.get("SOURCE_CLIENT_ID")
CLIENT_SECRET = os.environ.get("SOURCE_CLIENT_SECRET")

MAX_ATTEMPTS = int(os.environ.get("MAX_ATTEMPTS", "5"))


def log_event(event, level="INFO", **fields):
    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "event": event,
        **fields,
    }
    sys.stdout.write(
        json.dumps(entry, separators=(",", ":"), default=str) + "\n"
    )
    sys.stdout.flush()


def log_message(*values):
    message = " ".join(str(value) for value in values)
    log_event("adapter_log", message=message)


def request_with_retry(session, method, url, **kwargs):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.request(method, url, **kwargs)
        except requests.exceptions.RequestException:
            if attempt == MAX_ATTEMPTS:
                raise

            delay = min(2 ** (attempt - 1), 30)
            log_message(
                f"Request failed; attempt {attempt}/{MAX_ATTEMPTS}. "
                f"Retrying in {delay} seconds."
            )
            time.sleep(delay)
            continue

        is_rate_limited = response.status_code == 429
        is_server_error = 500 <= response.status_code < 600

        if is_rate_limited or is_server_error:
            if attempt == MAX_ATTEMPTS:
                response.raise_for_status()

            delay = min(2 ** (attempt - 1), 30)

            if is_rate_limited:
                retry_after = response.headers.get("Retry-After")
                if retry_after is not None:
                    try:
                        delay = max(0, float(retry_after))
                    except ValueError:
                        pass

            log_message(
                f"API returned {response.status_code}; "
                f"attempt {attempt}/{MAX_ATTEMPTS}. "
                f"Retrying in {delay} seconds."
            )
            time.sleep(delay)
            continue

        response.raise_for_status()
        return response

    raise RuntimeError("Request failed after all attempts.")


def get_access_token(session):
    response = request_with_retry(
        session,
        "POST",
        f"{API_BASE_URL}/auth/token",
        json={
            "client_id": CLIENT_ID,
            "client_secret": CLIENT_SECRET,
        },
        timeout=int(os.environ.get("API_TIMEOUT_SECONDS", "15")),
    )
    return response.json()["access_token"]


def fetch_page(session, token, page_number, since=None):
    params = {
    "page": page_number,
    "page_size": int(os.environ.get("PAGE_SIZE", "10000")),
}
    if since is not None:
        params["since"] = since

    response = request_with_retry(
        session,
        "GET",
        f"{API_BASE_URL}/v1/readings",
        params=params,
        headers={"Authorization": f"Bearer {token}"},
        timeout=int(os.environ.get("API_TIMEOUT_SECONDS", "15")),
    )
    return response.json()


def fetch_page_with_token_refresh(session, page_number, since=None):
    token = get_access_token(session)
    try:
        return fetch_page(session, token, page_number, since=since)
    except requests.exceptions.HTTPError as error:
        response = error.response
        if response is None or response.status_code != 401:
            raise

        log_message(
            "API returned 401; refreshing the access token and retrying the page."
        )
        refreshed_token = get_access_token(session)
        return fetch_page(
            session,
            refreshed_token,
            page_number,
            since=since,
        )


def validate_record(record):
    reasons = []
    cleaned_record = dict(record)

    device_id = record.get("device_id")
    if not isinstance(device_id, str) or not device_id.strip():
        reasons.append("device_id is missing")

    observed_at = record.get("observed_at")
    if not isinstance(observed_at, str):
        reasons.append("observed_at is missing or not text")
    else:
        try:
            parsed_time = datetime.fromisoformat(
                observed_at.replace("Z", "+00:00")
            )
            if (
                parsed_time.tzinfo is None
                or parsed_time.utcoffset() != timedelta(0)
            ):
                reasons.append("observed_at must be a UTC timestamp")
        except ValueError:
            reasons.append("observed_at is not a valid timestamp")

    raw_pm25 = record.get("pm25")
    if isinstance(raw_pm25, bool):
        reasons.append("pm25 must be numeric")
    else:
        try:
            pm25 = float(raw_pm25)
        except (TypeError, ValueError):
            reasons.append("pm25 must be numeric")
        else:
            if not math.isfinite(pm25):
                reasons.append("pm25 must be a finite number")
            elif not 0 <= pm25 <= 1000:
                reasons.append("pm25 is outside the range 0 to 1000")
            else:
                cleaned_record["pm25"] = pm25

    if reasons:
        return None, reasons

    return cleaned_record, []
def deduplicate_records(records):
    latest_by_key = {}
    exact_resends = 0
    changed_resends = 0

    for record in records:
        key = (record["device_id"], record["observed_at"])
        previous_record = latest_by_key.get(key)

        if previous_record is not None:
            if previous_record == record:
                exact_resends += 1
            else:
                changed_resends += 1

        # A later record with the same key replaces the earlier version.
        latest_by_key[key] = record

    unique_records = list(latest_by_key.values())
    return unique_records, exact_resends, changed_resends
def publish_records(readings):
    max_attempts = 5
    batch_size = int(os.environ.get("PUBLISH_BATCH_SIZE", "500"))

    for attempt in range(1, max_attempts + 1):
        connection = None

        try:
            credentials = pika.PlainCredentials(
                os.environ["RABBITMQ_USER"],
                os.environ["RABBITMQ_PASSWORD"],
            )
            parameters = pika.ConnectionParameters(
                host=os.environ["RABBITMQ_HOST"],
                port=int(os.environ["RABBITMQ_PORT"]),
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=60,
            )

            connection = pika.Connection(parameters)
            channel = connection.channel()

            exchange_name = "aq.readings"
            queue_name = "aq.readings.queue"
            routing_key = "aq.readings"

            channel.exchange_declare(
                exchange=exchange_name,
                exchange_type="direct",
                durable=True,
            )
            channel.queue_declare(queue=queue_name, durable=True)
            channel.queue_bind(
                queue=queue_name,
                exchange=exchange_name,
                routing_key=routing_key,
            )

            pending = set()
            rejected = set()
            condition = threading.Condition()

            def on_confirmation(method_frame):
                method = method_frame.method

                with condition:
                    if method.multiple:
                        confirmed_tags = {
                            tag for tag in pending
                            if tag <= method.delivery_tag
                        }
                    else:
                        confirmed_tags = {method.delivery_tag} & pending

                    if isinstance(method, spec.Basic.Nack):
                        rejected.update(confirmed_tags)

                    pending.difference_update(confirmed_tags)
                    condition.notify_all()

            def remember_publish(tag):
                with condition:
                    pending.add(tag)

            channel.confirm_delivery(on_confirmation)

            for number, record in enumerate(readings, start=1):
                channel.basic_publish(
                    exchange=exchange_name,
                    routing_key=routing_key,
                    body=json.dumps(record),
                    properties=pika.BasicProperties(
                        content_type="application/json",
                        delivery_mode=2,
                    ),
                    on_publish=remember_publish,
                )

                if number % batch_size == 0:
                    with condition:
                        confirmed = condition.wait_for(
                            lambda: not pending,
                            timeout=60,
                        )

                    if not confirmed:
                        raise TimeoutError(
                            "Timed out waiting for RabbitMQ confirmations."
                        )
                    if rejected:
                        raise RuntimeError(
                            f"RabbitMQ rejected {len(rejected)} messages."
                        )

                    if number % 10000 == 0:
                        log_message(f"Published {number} messages.")

            with condition:
                confirmed = condition.wait_for(
                    lambda: not pending,
                    timeout=60,
                )

            if not confirmed:
                raise TimeoutError(
                    "Timed out waiting for final RabbitMQ confirmations."
                )
            if rejected:
                raise RuntimeError(
                    f"RabbitMQ rejected {len(rejected)} messages."
                )

            log_message(f"Published {len(readings)} messages to RabbitMQ.")
            return

        except (pika.exceptions.AMQPError, OSError, TimeoutError) as error:
            if attempt == max_attempts:
                raise

            delay = min(2 ** (attempt - 1), 30)
            log_message(
                f"RabbitMQ publish failed; attempt "
                f"{attempt}/{max_attempts}: {error}. "
                f"Retrying in {delay} seconds."
            )
            time.sleep(delay)

        finally:
            if connection is not None and connection.is_open:
                connection.close()
def save_to_database(readings, quarantined_records):
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO readings (
                    device_id, city, ward, observed_at,
                    pm25, pm10, no2, temperature_c
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (device_id, observed_at) DO UPDATE SET
                    city = EXCLUDED.city,
                    ward = EXCLUDED.ward,
                    pm25 = EXCLUDED.pm25,
                    pm10 = EXCLUDED.pm10,
                    no2 = EXCLUDED.no2,
                    temperature_c = EXCLUDED.temperature_c
                """,
                (
                    (
                        record["device_id"],
                        record.get("city"),
                        record.get("ward"),
                        record["observed_at"],
                        record["pm25"],
                        record.get("pm10"),
                        record.get("no2"),
                        record.get("temperature_c"),
                    )
                    for record in readings
                ),
            )

            cursor.executemany(
                """
                INSERT INTO quarantine (raw_record, reasons)
                VALUES (%s, %s)
                """,
                (
                    (Jsonb(item["record"]), Jsonb(item["reasons"]))
                    for item in quarantined_records
                ),
            )

    log_message(
        f"Saved or updated {len(readings)} readings and "
        f"quarantined {len(quarantined_records)} records in PostgreSQL."
    )
def get_latest_stored_timestamp():
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT MAX(observed_at) FROM readings")
            latest_timestamp = cursor.fetchone()[0]

    if latest_timestamp is None:
        return None

    return latest_timestamp.astimezone(timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def main():
    required_settings = {
        "SOURCE_API_URL": API_BASE_URL,
        "SOURCE_CLIENT_ID": CLIENT_ID,
        "SOURCE_CLIENT_SECRET": CLIENT_SECRET,
    }
    missing_settings = [
        name for name, value in required_settings.items() if not value
    ]
    if missing_settings:
        raise RuntimeError(
            "Missing required settings: " + ", ".join(missing_settings)
        )
    fetch_mode = os.environ.get("FETCH_MODE", "incremental").lower()
    if fetch_mode not in {"full", "incremental"}:
        raise ValueError("FETCH_MODE must be 'full' or 'incremental'")

    since = None
    if fetch_mode == "incremental":
        since = get_latest_stored_timestamp()
        if since is None:
            log_message("No stored readings; this run will fetch all available data.")
        else:
            log_message(f"Incremental fetch starting at {since}.")
    else:
        log_message("Full fetch requested.")

    valid_records = []
    quarantined_records = []
    page_number = 1
    total_pages = 1
    total_fetched = 0

    with requests.Session() as session:
        while page_number <= total_pages:
            page = fetch_page_with_token_refresh(
                session,
                page_number,
                since=since,
            )

            total_pages = page["total_pages"]
            records = page["data"]
            total_fetched += len(records)

            for record in records:
                cleaned_record, reasons = validate_record(record)
                if reasons:
                    quarantined_records.append(
                        {"record": record, "reasons": reasons}
                    )
                else:
                    valid_records.append(cleaned_record)

            log_message(
                f"Processed page {page_number}/{total_pages}: "
                f"{len(records)} rows"
            )
            page_number += 1

    if total_fetched == 0:
        log_message("No new records returned; nothing to publish or store.")
        return

    unique_records, exact_resends, changed_resends = (
        deduplicate_records(valid_records)
    )

    reason_counts = Counter(
        reason
        for item in quarantined_records
        for reason in item["reasons"]
    )

    log_message(
        f"Finished. Fetched {total_fetched}; "
        f"valid {len(valid_records)}; "
        f"quarantined {len(quarantined_records)}."
    )
    log_message("Quarantine reasons:")
    for reason, count in reason_counts.items():
        log_message(f"  {reason}: {count}")

    duplicate_count = exact_resends + changed_resends
    log_message(
        f"Deduplication: {duplicate_count} duplicates "
        f"({exact_resends} exact resends, "
        f"{changed_resends} changed resends); "
        f"{len(unique_records)} unique readings."
    )

    publish_records(unique_records)
    save_to_database(unique_records, quarantined_records)


if __name__ == "__main__":
    main()
