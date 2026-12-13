import json
import logging
import subprocess
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from kafka import KafkaConsumer


logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-data"
GROUP_ID = "big-data-hdfs-consumer"

HDFS_ROOT = "/user/cloudera/raw_data"
BATCH_SIZE = 100

SSH_KEY = Path.home() / ".ssh" / "bigdata_cloudera"

SSH_COMMAND = [
    "ssh",
    "-T",
    "-o", "HostKeyAlgorithms=+ssh-rsa",
    "-o", "PubkeyAcceptedAlgorithms=ssh-rsa",
    "-o", "IdentitiesOnly=yes",
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=10",
    "-i", str(SSH_KEY),
    "-p", "2222",
    "cloudera@127.0.0.1"
]


def save_to_hdfs(records):
    groups = defaultdict(list)

    for record in records:
        message = json.loads(record.value.decode("utf-8"))

        source = message["source"]

        if source not in ("batch", "realtime"):
            raise ValueError(f"Unknown source: {source}")

        date = datetime.fromisoformat(
            message["timestamp"]
        ).date().isoformat()

        groups[(source, date, record.partition)].append(
            (record.offset, message)
        )

    for (source, date, partition), items in groups.items():

        directory = (
            f"{HDFS_ROOT}/source={source}/date={date}"
        )

        first_offset = items[0][0]
        last_offset = items[-1][0]

        filename = (
            f"file_{partition}_{first_offset}_{last_offset}.json"
        )

        hdfs_path = f"{directory}/{filename}"

        payload = "".join(
            json.dumps(message, ensure_ascii=False) + "\n"
            for _, message in items
        )

        command = (
            f"hdfs dfs -mkdir -p {directory} && "
            f"hdfs dfs -put -f - {hdfs_path}"
        )

        result = subprocess.run(
            SSH_COMMAND + [command],
            input=payload.encode("utf-8"),
            capture_output=True,
            timeout=120
        )

        if result.returncode != 0:
            raise RuntimeError(
                result.stderr.decode("utf-8", errors="replace")
            )

        logging.info(
            "Saved %s records to %s",
            len(items),
            hdfs_path
        )


def main():
    consumer = None
    pending = []
    total = 0

    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id=GROUP_ID,
            auto_offset_reset="earliest",
            enable_auto_commit=False
        )

        logging.info("Connected to Kafka")
        logging.info("Waiting for messages...")

        while True:
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=BATCH_SIZE - len(pending)
            )

            for records in batches.values():
                pending.extend(records)

            if pending and (
                len(pending) >= BATCH_SIZE or not batches
            ):
                save_to_hdfs(pending)

                consumer.commit()

                total += len(pending)
                pending.clear()

                logging.info(
                    "Total saved records: %s", total
                )

    except KeyboardInterrupt:
        logging.info("Consumer stopped by user")
        logging.info("Total confirmed records: %s", total)

    except Exception:
        logging.exception("Consumer error")
        raise

    finally:
        if consumer is not None:
            consumer.close(autocommit=False)


if __name__ == "__main__":
    main()