"""Airflow 3 DAG: validate, clean, transform and report the saved orders.

Airflow does NOT read Kafka. It reads the file written by the consumer.
"""
import csv
import json
import math
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task     # Airflow 3 way of importing

DATA_DIR = Path("/usr/local/airflow/data")       # path INSIDE the Airflow container
RAW_FILE = DATA_DIR / "raw" / "orders.jsonl"
CSV_FILE = DATA_DIR / "processed" / "cleaned_orders.csv"
REPORT_FILE = DATA_DIR / "reports" / "sales_summary.txt"
COLUMNS = ["order_id", "customer_name", "product_name", "amount", "timestamp", "order_date"]


def clean_text(value):
    """None becomes empty; extra spaces are removed."""
    return " ".join(str(value if value is not None else "").split())


@dag(
    dag_id="ecommerce_order_pipeline",
    schedule="@daily",                                      # once a day, at midnight UTC
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,                                          # do not run all past days
    max_active_runs=1,                                      # two runs never write at once
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["ecommerce"],
)
def ecommerce_order_pipeline():

    # Task 1: does the raw file exist?
    @task
    def check_raw_file():
        if not RAW_FILE.exists():
            raise FileNotFoundError(f"{RAW_FILE} not found. Run the consumer and send orders first.")
        return str(RAW_FILE)

    # Task 2: read one JSON order per line
    @task
    def read_raw_orders(path):
        records = []
        for number, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
            try:
                record = json.loads(line)
                if not isinstance(record, dict):
                    raise ValueError("not an object")
                records.append(record)
            except ValueError:
                print(f"Skipping damaged line {number}")
        print(f"Read {len(records)} records")
        return records

    # Task 3: keep only records that pass the rules
    @task
    def validate_orders(records):
        valid = []
        for record in records:
            reasons = [
                f"{field} is empty"
                for field in ("order_id", "customer_name", "product_name")
                if not clean_text(record.get(field))
            ]
            try:
                amount = float(record.get("amount"))
                if not math.isfinite(amount) or amount <= 0:
                    reasons.append("amount must be greater than zero")
            except (TypeError, ValueError):
                reasons.append("amount is not a number")

            if reasons:
                print(f"REJECTED {record}: {', '.join(reasons)}")
            else:
                valid.append(record)
        print(f"{len(valid)} valid, {len(records) - len(valid)} rejected")
        return valid

    # Task 4: tidy the text, fix types, add order_date, remove repeated IDs
    @task
    def transform_orders(records):
        cleaned = {}
        for record in records:
            order_id = clean_text(record["order_id"])
            product = clean_text(record["product_name"])
            timestamp = clean_text(record.get("timestamp"))
            cleaned.setdefault(order_id, {
                "order_id": order_id,
                "customer_name": clean_text(record["customer_name"]).title(),
                "product_name": product.title() if product.islower() else product,
                "amount": round(float(record["amount"]), 2),
                "timestamp": timestamp,
                "order_date": timestamp[:10],               # YYYY-MM-DD part
            })
        return list(cleaned.values())

    # Task 5: write the cleaned orders to CSV
    @task
    def save_to_csv(orders):
        CSV_FILE.parent.mkdir(parents=True, exist_ok=True)
        with CSV_FILE.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(orders)
        return str(CSV_FILE)

    # Task 6: calculate the sales summary from the CSV
    @task
    def generate_summary(csv_path):
        with open(csv_path, newline="", encoding="utf-8") as file:
            orders = list(csv.DictReader(file))
        revenue = sum(float(order["amount"]) for order in orders)
        products = {}                       # name -> (number of orders, revenue)
        for order in orders:
            count, total = products.get(order["product_name"], (0, 0.0))
            products[order["product_name"]] = (count + 1, total + float(order["amount"]))
        # Most orders wins; a tie is decided by higher revenue
        best = max(products, key=products.get) if products else "N/A"
        return {
            "total_orders": len(orders),
            "total_revenue": round(revenue, 2),
            "average_amount": round(revenue / len(orders), 2) if orders else 0,
            "top_product": best,
        }

    # Task 7: save the summary as a text report
    @task
    def save_report(summary):
        text = (
            "SALES SUMMARY REPORT\n"
            f"Generated       : {pendulum.now('UTC').to_datetime_string()} UTC\n"
            f"Total orders    : {summary['total_orders']}\n"
            f"Total revenue   : {summary['total_revenue']:.2f}\n"
            f"Average amount  : {summary['average_amount']:.2f}\n"
            f"Highest-selling : {summary['top_product']}\n"
        )
        REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
        REPORT_FILE.write_text(text, encoding="utf-8")
        print(text)

    # Dependencies: passing one task's output to the next sets the order
    records = read_raw_orders(check_raw_file())
    orders = transform_orders(validate_orders(records))
    save_report(generate_summary(save_to_csv(orders)))


ecommerce_order_pipeline()      # creates the DAG so Airflow can find it
