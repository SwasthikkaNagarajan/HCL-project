"""Send fixed test messages: valid, duplicate, bad amounts, empty name, broken JSON."""
import json
from datetime import datetime

from kafka import KafkaProducer

TESTS = [
    ("O1001", "Asha", "Laptop", 55000),
    ("O1002", "Ravi", "Headphones", 2000),
    ("O1003", "Meena", "Headphones", 2500),
    ("O1001", "Asha", "Laptop", 55000),     # duplicate ID
    ("O1004", "Kiran", "Mouse", 0),         # zero amount
    ("O1005", "Divya", "Keyboard", -500),   # negative amount
    ("O1006", "", "Monitor", 9000),         # empty customer
    ("O1007", "Arjun", "Headphones", 1800),
]
FIELDS = ("order_id", "customer_name", "product_name", "amount")

producer = KafkaProducer(bootstrap_servers="localhost:9092", acks="all")
messages = []
for values in TESTS:
    order = dict(zip(FIELDS, values))
    order["timestamp"] = datetime.now().astimezone().isoformat(timespec="seconds")
    messages.append(json.dumps(order))
messages.append("this is not JSON")

for text in messages:
    producer.send("orders", text.encode("utf-8")).get(timeout=10)
    print("Sent:", text)
producer.close()
