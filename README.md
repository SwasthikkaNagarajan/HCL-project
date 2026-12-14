# Real-Time E-Commerce Order Data Pipeline

Kafka 3.9.2 (ZooKeeper), Python (kafka-python 2.3.2), Apache Airflow 3.3 (Astro CLI + Docker Desktop).

## Architecture

```
 UBUNTU (WSL)                                        DOCKER (Airflow)
 ------------                                        ----------------
 Customer order
      |
 order_producer.py
      |
 Kafka broker :9092  <--> ZooKeeper :2181
      |  topic: orders
 order_consumer.py
      |
 data/raw/orders.jsonl  ====== shared folder =====>  DAG ecommerce_order_pipeline
                                                       check -> read -> validate
                                                       -> transform -> save CSV
 data/processed/cleaned_orders.csv  <===============   -> summary -> save report
 data/reports/sales_summary.txt     <===============
```

Kafka and Airflow never talk to each other. The `data` folder is the only link.

## Folder structure

```
ecommerce_data_pipeline/
  producer/order_producer.py       sends orders to Kafka
  consumer/order_consumer.py       saves orders from Kafka
  dags/ecommerce_order_pipeline.py Airflow DAG
  data/raw, processed, reports     shared data
  scripts/setup.sh                 one-time setup
  scripts/send_test_orders.py      test messages
  requirements.txt  Dockerfile  packages.txt  docker-compose.override.yml  .astro/
```

## 1. Install (once)

Keep the project in your Ubuntu home folder, not under `/mnt/c`.

```bash
cd ~/ecommerce_data_pipeline
bash scripts/setup.sh
curl -sSL install.astronomer.io | sudo bash -s
astro version
```

If the venv step fails: `sudo apt update && sudo apt install python3-venv`, then run setup again.

## 2. Run

In terminals 1, 2 and 3, first set your Kafka folder (change the path to yours):

```bash
export KAFKA_HOME=~/kafka_2.13-3.9.2
```

**Terminal 1, ZooKeeper (keep running)**

```bash
$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties
```
Expect a line mentioning port 2181.

**Terminal 2, Kafka broker (keep running)**

```bash
$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties
```
Expect `started (kafka.server.KafkaServer)`.

**Terminal 3, create the topic (runs once)**

```bash
$KAFKA_HOME/bin/kafka-topics.sh --create --if-not-exists --topic orders \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
$KAFKA_HOME/bin/kafka-topics.sh --describe --topic orders --bootstrap-server localhost:9092
```
Expect `Topic: orders` with `PartitionCount: 1`.

**Terminal 4, consumer (keep running)**

```bash
cd ~/ecommerce_data_pipeline && source venv/bin/activate
python consumer/order_consumer.py
```
Expect `Waiting for orders on 'orders'...`

**Terminal 5, producer**

```bash
cd ~/ecommerce_data_pipeline && source venv/bin/activate
python scripts/send_test_orders.py     # test data
python producer/order_producer.py      # type your own orders, q to quit
```

**Terminal 6, check the raw data, then start Airflow** (Docker Desktop must be running)

```bash
cd ~/ecommerce_data_pipeline
cat data/raw/orders.jsonl
astro dev start
```
The first start downloads images and takes a while. Open the URL it prints (often http://localhost:8080). If asked to log in, try `admin` / `admin`. The containers keep running after the command finishes.

## 3. Trigger and check

1. Open **Dags**, then `ecommerce_order_pipeline`.
2. Switch it on (unpause). A scheduled run may start by itself.
3. Click **Trigger**.
4. All 7 tasks should turn green. Click a task and open **Logs** to see its output.

```bash
cat data/processed/cleaned_orders.csv
cat data/reports/sales_summary.txt
```

Stop: `astro dev stop`, Ctrl+C in the consumer, then stop Kafka, then ZooKeeper.

## 4. Tests

Expected results for `send_test_orders.py` on empty data (before typing your own orders):

| Message | Consumer | Airflow |
|---|---|---|
| O1001, O1002, O1003, O1007 | saved | accepted |
| O1001 again | DUPLICATE skipped | never sees it |
| O1004 (amount 0) | saved | rejected |
| O1005 (amount -500) | saved | rejected |
| O1006 (no customer) | saved | rejected |
| `this is not JSON` | INVALID, logged | never sees it |

Report:

```
Total orders    : 4
Total revenue   : 61300.00
Average amount  : 15325.00
Highest-selling : Headphones
```

To test again from empty data: `rm -f data/raw/orders.jsonl data/raw/invalid_messages.log`, then restart the consumer.

## 5. Troubleshooting

| Problem | Fix |
|---|---|
| `NoBrokersAvailable` | Start ZooKeeper and then Kafka; check `ss -ltn \| grep 9092` |
| Task 1 fails | No `orders.jsonl` yet: run consumer and producer |
| `Permission denied` in Task 5 or 7 | `chmod 777 data/processed data/reports` |
| DAG not listed | `astro dev run dags list-import-errors` |
| Port already in use | `astro config set api-server.port 8081`, then `astro dev restart` |

## Concepts

- **Producer:** program that sends messages. **Consumer:** program that reads them.
- **Broker:** the Kafka server that stores messages.
- **Topic:** a named stream of messages, here `orders`.
- **Partition:** an ordered slice of a topic. We use one.
- **Offset:** a message's position number in a partition.
- **Consumer group:** a named set of consumers that share the work and remember their offsets.
- **ZooKeeper:** keeps cluster information for this Kafka setup.
- **DAG:** the workflow, with tasks in a one-way order. **Task:** one step.
- **Scheduler:** decides when tasks run. **Airflow UI:** web page to trigger and monitor runs.
- **XCom:** how one task passes a small result to the next.

## College demo script

"A customer places an order. The producer turns it into JSON and sends it to the Kafka topic. The consumer reads it, skips broken or duplicate messages and saves it to a file. Once a day, or when triggered, Airflow reads that file, rejects bad records, cleans the rest, writes a CSV and creates a sales report."

## Interview questions

- **Why Kafka?** It separates the sender from the receiver. Orders wait in the topic if the consumer is down, within Kafka's retention period.
- **Why Airflow?** It schedules the steps, retries failures and shows logs.
- **Is it all real time?** Ingestion is near real time. Reporting is batch.
- **How are duplicates handled?** The consumer remembers saved order IDs; the DAG also removes repeats.
- **What if the consumer crashes?** Offsets are committed after handling, so unfinished messages are read again.
- **Limitations?** One machine, one partition, one consumer, and file storage. The report covers all stored orders, not only today's.

## Resume description

Built an e-commerce order pipeline using Python, Apache Kafka and Apache Airflow. Streamed orders through Kafka with duplicate and invalid-message handling, and orchestrated validation, cleaning and sales reporting with an Airflow DAG in Docker.

MySQL is left out to keep the project simple.
