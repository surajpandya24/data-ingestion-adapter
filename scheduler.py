import os
import time

import adapter


def run_forever():
    interval_seconds = int(os.environ.get("RUN_INTERVAL_SECONDS", "900"))
    if interval_seconds <= 0:
        raise ValueError("RUN_INTERVAL_SECONDS must be greater than zero")

    adapter.log_event(
        "scheduler_started",
        interval_seconds=interval_seconds,
    )

    while True:
        run_started = time.monotonic()

        try:
            adapter.main()
        except Exception as error:
            adapter.log_event(
                "ingestion_run_failed",
                level="ERROR",
                error=repr(error),
            )

        elapsed = time.monotonic() - run_started
        sleep_seconds = max(0, interval_seconds - elapsed)

        adapter.log_event(
            "run_cycle_finished",
            elapsed_seconds=round(elapsed, 1),
            sleep_seconds=round(sleep_seconds, 1),
        )
        time.sleep(sleep_seconds)


if __name__ == "__main__":
    run_forever()
