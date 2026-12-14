"""Consumer: reads orders from Kafka and saves them to data/raw/orders.jsonl."""
import json
from pathlib import Path

from kafka import KafkaConsumer                     # Kafka client that READS messages

BROKER = "localhost:9092"
TOPIC = "orders"
GROUP_ID = "order-consumer-group"                   # Kafka remembers progress per group

# Build paths from this file's location, so it works from any folder
RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
RAW_FILE = RAW_DIR / "orders.jsonl"                 # one JSON order per line
INVALID_FILE = RAW_DIR / "invalid_messages.log"     # rejected messages
REQUIRED = ("order_id", "customer_name", "product_name", "amount", "timestamp")


def load_seen_ids():
    """Read saved order IDs, so duplicates are detected even after a restart."""
    seen = set()
    if RAW_FILE.exists():
        for line in RAW_FILE.read_text(encoding="utf-8").splitlines():
            try:
                order_id = str(json.loads(line)["order_id"]).strip()
            except (ValueError, KeyError, TypeError):
                continue                            # skip a damaged line
            if order_id:
                seen.add(order_id)
    return seen


def handle_message(value, seen):
    """Process one message. Returns 'saved', 'duplicate' or 'invalid'."""
    try:
        order = json.loads(value.decode("utf-8"))   # bytes -> text -> Python object
        if not isinstance(order, dict):
            raise ValueError("not a JSON object")
        missing = [key for key in REQUIRED if key not in order]
        if missing:
            raise ValueError(f"missing fields {missing}")
    except (ValueError, AttributeError) as error:   # bad or empty message: log it, keep running
        with INVALID_FILE.open("a", encoding="utf-8") as file:
            file.write(f"{error} | {value!r}\n")
        print(f"INVALID message skipped: {error}")
        return "invalid"

    order_id = str(order["order_id"] or "").strip()
    if order_id and order_id in seen:
        print(f"DUPLICATE skipped: {order_id}")
        return "duplicate"

    with RAW_FILE.open("a", encoding="utf-8") as file:   # 'a' means append
        file.write(json.dumps(order) + "\n")
    if order_id:
        seen.add(order_id)
    print(f"RECEIVED and saved: {order}")
    return "saved"


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    seen = load_seen_ids()
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",     # a new group starts from the oldest message
        enable_auto_commit=False,         # we commit only after the order is handled
    )
    print(f"Waiting for orders on '{TOPIC}'... (Ctrl+C to stop)")
    try:
        for message in consumer:          # waits for new messages forever
            print(f"\nPartition {message.partition}, offset {message.offset}")
            handle_message(message.value, seen)
            consumer.commit()             # tell Kafka this message is done
    except KeyboardInterrupt:
        print("\nConsumer stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
