"""Producer: asks for an order and sends it to the Kafka topic 'orders'."""
import json                                   # turns Python dictionaries into JSON text
from datetime import datetime                 # used for the order timestamp

from kafka import KafkaProducer               # Kafka client that SENDS messages
from kafka.errors import KafkaError           # base class for Kafka problems

BROKER = "localhost:9092"                     # address of your Kafka broker
TOPIC = "orders"                              # topic that receives the orders


def build_order(order_id, customer, product, amount):
    """Create one order event."""
    return {
        "order_id": order_id,
        "customer_name": customer,
        "product_name": product,
        "amount": amount,
        "timestamp": datetime.now().astimezone().isoformat(timespec="seconds"),
    }


def ask_amount():
    """Keep asking until a number is typed."""
    while True:
        try:
            return float(input("Amount       : ").strip())
        except ValueError:
            print("Please type a number, for example 1500")


def main():
    producer = KafkaProducer(
        bootstrap_servers=BROKER,                                  # where Kafka is
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),  # dict -> JSON bytes
        acks="all",                                                # wait for confirmation
    )
    print("Type an order. Enter q as the Order ID to quit.")
    try:
        while True:
            order_id = input("\nOrder ID     : ").strip()
            if order_id.lower() == "q":
                break
            customer = input("Customer name: ").strip()
            product = input("Product name : ").strip()
            order = build_order(order_id, customer, product, ask_amount())
            try:
                # send() is asynchronous; get() waits until Kafka has stored it
                info = producer.send(TOPIC, order).get(timeout=10)
                print(f"SUCCESS: sent to {info.topic}, partition {info.partition}, offset {info.offset}")
            except KafkaError as error:
                print(f"FAILED to send: {error}")
    except (KeyboardInterrupt, EOFError):
        print()
    finally:
        producer.close()                                           # send anything left, then disconnect


if __name__ == "__main__":
    main()
