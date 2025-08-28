import shortuuid
import random
import time
from orb import Orb
import os

EXTERNAL_CUSTOMER_ID = "telco-customer-123"
ORG_NAME = "Demo"
BATCH_SIZE = 400

client = Orb(
api_key="INSERT_YOUR_API",
)


def batch(iterable, n=1):
    """
    Create batches
    From: https://stackoverflow.com/questions/8290397/how-to-split-an-iterable-in-constant-size-chunks
    """
    length = len(iterable)
    for ndx in range(0, length, n):
        yield iterable[ndx: min(ndx + n, length)]


def generate_idempotency_key():
    return f"{ORG_NAME}_demo_{generate_string_id()}"


def generate_string_id():
    return shortuuid.uuid()[:16]


def generate_random_instance_id():
    """
    Generate a random instance ID in the format i-7j6k5l4m3n2o1p0
    """
    # First character is always 'i-'
    # Next 16 characters are a mix of hex digits and lowercase letters
    hex_chars = '0123456789abcdef'
    random_part = ''.join(random.choice(hex_chars) for _ in range(16))
    return f"i-{random_part}"


def generate_timestamp(month, day, year):
    return f"{year}-{month:02}-{day:02}T20:08:19Z"


def generate_api_request_event(month, day, year):
    return {
        "external_customer_id": EXTERNAL_CUSTOMER_ID,
        "event_name": "phone_call_usage",
        "timestamp": generate_timestamp(month, day, year),
        "idempotency_key": generate_idempotency_key(),
        "properties": {
            "minutes": random.randint(1, 120),
            "mode": random.choice(["international", "local", "roaming"]),
            "friends_family": random.choice(["yes", "no"]),
            "call_time": random.choice(["peak", "off_peak"])
        },
    }


def ingest_batch(events, timeframe_start, timeframe_end):
    backfill = client.events.backfills.create(
        timeframe_start=timeframe_start,
        timeframe_end=timeframe_end,
        external_customer_id=EXTERNAL_CUSTOMER_ID,
        replace_existing_events=True,
    )

    print(f"Opened backfill {backfill.id}")

    num_batches_processed = 1
    for curr_batch in batch(events, BATCH_SIZE):
        result = client.events.ingest(
            events=curr_batch,
            backfill_id=backfill.id
        )
        if len(result.validation_failed) > 0:
            print("Batch failed to process")
            exit()
        else:
            print(f"Batch {num_batches_processed} processed")
        num_batches_processed += 1
        time.sleep(10)

    client.events.backfills.close(backfill.id)

    # wait until backfill is reflected
    while True:
        if not client.events.backfills.fetch(backfill.id).status == "reflected":
            time.sleep(5)
        else:
            break

    print("Events in batch successfully ingested")


def generate_and_ingest_batch(month, year, start_day, end_day, num_events=100):
    events = []
    for day_idx in range(start_day, end_day + 1):
        events.extend([
            *[generate_api_request_event(month, day_idx, year) for i in range(random.randint(num_events // 2, num_events))],
        ])
    ingest_batch(
        events,
        f"{year}-{month:02}-{start_day:02}T00:00:00.000Z",
        f"{year}-{month:02}-{end_day:02}T23:59:59.000Z",
    )


if __name__ == "__main__":
    backfills = client.events.backfills.list()
    while not all([backfill.status not in ["pending", "pending_revert"] for backfill in backfills]):
        for backfill in backfills:
            if backfill.status == "pending":
                client.events.backfills.revert(backfill.id)
        time.sleep(5)
        backfills = client.events.backfills.list()

    generate_and_ingest_batch(6, 2025, 1, 10, num_events=30)
    generate_and_ingest_batch(6, 2025, 11, 20, num_events=30)
    generate_and_ingest_batch(6, 2025, 21, 24, num_events=30)
