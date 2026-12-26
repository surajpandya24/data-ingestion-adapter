import requests

import adapter
from adapter import deduplicate_records, validate_record


def make_record(device_id="AQ-0001", observed_at="2026-11-01T00:00:00Z", pm25=45.5):
    return {
        "device_id": device_id,
        "city": "Jaipur",
        "ward": "C-Scheme",
        "observed_at": observed_at,
        "pm25": pm25,
        "pm10": 80.0,
        "no2": 30.0,
        "temperature_c": 22.0,
    }


def test_text_pm25_is_converted_to_number():
    cleaned_record, reasons = validate_record(make_record(pm25="45.5"))

    assert reasons == []
    assert cleaned_record["pm25"] == 45.5
    assert isinstance(cleaned_record["pm25"], float)


def test_invalid_record_returns_validation_reasons():
    record = make_record(
        device_id="",
        observed_at="01/11/2026",
        pm25=-1,
    )

    cleaned_record, reasons = validate_record(record)

    assert cleaned_record is None
    assert set(reasons) == {
        "device_id is missing",
        "observed_at is not a valid timestamp",
        "pm25 is outside the range 0 to 1000",
    }


def test_deduplication_keeps_last_version():
    first = make_record(pm25=45.5)
    exact_resend = dict(first)
    corrected_resend = make_record(pm25=47.0)
    another_device = make_record(device_id="AQ-0002", pm25=30.0)

    unique_records, exact_count, changed_count = deduplicate_records(
        [first, exact_resend, corrected_resend, another_device]
    )

    assert len(unique_records) == 2
    assert exact_count == 1
    assert changed_count == 1
    assert unique_records[0]["pm25"] == 47.0


def test_401_refreshes_token_and_retries_page(monkeypatch):
    tokens = iter(["expired-token", "fresh-token"])
    request_tokens = []

    def fake_get_access_token(session):
        return next(tokens)

    def fake_fetch_page(session, token, page_number, since=None):
        request_tokens.append(token)
        if token == "expired-token":
            response = requests.Response()
            response.status_code = 401
            raise requests.HTTPError("unauthorized", response=response)
        return {"page": page_number, "data": []}

    monkeypatch.setattr(adapter, "get_access_token", fake_get_access_token)
    monkeypatch.setattr(adapter, "fetch_page", fake_fetch_page)

    result = adapter.fetch_page_with_token_refresh(object(), 3)

    assert result == {"page": 3, "data": []}
    assert request_tokens == ["expired-token", "fresh-token"]
