# Apache Kafka

## Конфигурация

- Apache Kafka 4.2.0
- Python 3.12.1
- kafka-python 2.3.1
- Bootstrap server: localhost:9092
- Topic: raw-data
- Partitions: 1
- Replication factor: 1

## Запуск Consumer

py kafka/consumer_hdfs.py

## Тестовая отправка данных

py kafka/batch_producer.py --limit 10

## Отправка оставшихся записей

py kafka/batch_producer.py --skip 10

## Хранение данных

Данные автоматически сохраняются в HDFS через SSH.

Путь:
 /user/cloudera/raw_data/source=batch/date=YYYY-MM-DD/

Формат хранения: JSON Lines.
Размер пакета: до 100 записей.

## Результаты тестирования

Собрано записей: 741
Отправлено записей: 741
Сохранено в HDFS: 741
Количество JSON-файлов: 9