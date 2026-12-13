import argparse
import csv
import json
import logging
from pathlib import Path
from datetime import datetime, timezone

from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)

DATASET = Path(__file__).resolve().parents[1] / "data" / "dataset.csv"
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-data"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--skip", type=int, default=0)
    args = parser.parse_args()

    producer = None
    sent = 0

    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(
                value, ensure_ascii=False
            ).encode("utf-8"),
            key_serializer=lambda key: key.encode("utf-8"),
            acks="all"
        )

        logging.info("Connected to Kafka")

        with DATASET.open("r", encoding="utf-8-sig") as file:
            reader = csv.DictReader(file)

            for index, row in enumerate(reader):
                if index < args.skip:
                    continue

                if args.limit is not None and sent >= args.limit:
                    break

                message = {
                    "source": "batch",
                    "date": row["date"],
                    "currency": row["currency"],
                    "nominal": int(row["nominal"]),
                    "value": float(row["value"]),
                    "rate_rub": float(row["rate_rub"]),
                    "timestamp": datetime.now(
                        timezone.utc
                    ).isoformat()
                }

                metadata = producer.send(
                    TOPIC,
                    key="source_batch",
                    value=message
                ).get(timeout=15)

                sent += 1

                logging.info(
                    "Sent #%s: %s %s | offset=%s",
                    sent,
                    message["date"],
                    message["currency"],
                    metadata.offset
                )

        producer.flush()
        logging.info("Successfully sent %s records", sent)

    except Exception:
        logging.exception("Producer error. Confirmed records: %s", sent)
        raise

    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    main()