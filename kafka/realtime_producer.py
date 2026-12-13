import argparse
import json
import logging
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer


logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)

logging.getLogger("kafka").setLevel(logging.WARNING)

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-data"

CBR_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
CURRENCIES = {"USD", "EUR", "CNY"}


def get_current_rates():
    response = requests.get(CBR_URL, timeout=20)
    response.raise_for_status()

    root = ET.fromstring(response.content)

    rate_date = datetime.strptime(
        root.attrib["Date"], "%d.%m.%Y"
    ).date().isoformat()

    records = []

    for item in root.findall("Valute"):
        currency = item.findtext("CharCode")

        if currency not in CURRENCIES:
            continue

        nominal = int(item.findtext("Nominal"))

        value = float(
            item.findtext("Value").replace(",", ".")
        )

        message = {
            "source": "realtime",
            "date": rate_date,
            "currency": currency,
            "nominal": nominal,
            "value": value,
            "rate_rub": value / nominal,
            "timestamp": datetime.now(
                timezone.utc
            ).isoformat()
        }

        records.append(message)

    if len(records) != len(CURRENCIES):
        raise ValueError("Not all currencies received")

    return records


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--interval",
        type=int,
        default=60
    )

    parser.add_argument(
        "--polls",
        type=int,
        default=0
    )

    args = parser.parse_args()

    if args.interval <= 0 or args.polls < 0:
        parser.error("Invalid interval or polls")

    producer = None
    sent = 0
    polls = 0
    last_sent = {}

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
        logging.info("Real-time producer started")
        logging.info("Polling interval: %s seconds", args.interval)

        while args.polls == 0 or polls < args.polls:

            polls += 1
            logging.info("Request #%s to CBR API", polls)

            try:
                records = get_current_rates()

                for message in records:
                    currency = message["currency"]

                    signature = (
                        message["date"],
                        message["nominal"],
                        message["value"]
                    )

                    if last_sent.get(currency) == signature:
                        logging.info(
                            "%s: rate unchanged, skipped",
                            currency
                        )
                        continue

                    metadata = producer.send(
                        TOPIC,
                        key="source_realtime",
                        value=message
                    ).get(timeout=15)

                    last_sent[currency] = signature
                    sent += 1

                    logging.info(
                        "Sent: %s | %s | %.4f RUB | offset=%s",
                        message["date"],
                        currency,
                        message["rate_rub"],
                        metadata.offset
                    )

                producer.flush()

            except Exception:
                logging.exception("Data collection or sending error")

            logging.info("Total sent records: %s", sent)

            if args.polls and polls >= args.polls:
                break

            time.sleep(args.interval)

    except KeyboardInterrupt:
        logging.info("Real-time producer stopped")

    except Exception:
        logging.exception("Producer error")
        raise

    finally:
        if producer is not None:
            producer.close()

        logging.info("Final sent records: %s", sent)


if __name__ == "__main__":
    main()