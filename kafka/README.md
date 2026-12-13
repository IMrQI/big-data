# Apache Kafka

В данной части проекта реализована передача исторических и актуальных курсов валют через Kafka с последующим сохранением данных в HDFS.

## Конфигурация

- Apache Kafka 4.2.0
- Python 3.12.1
- kafka-python 2.3.1
- Сервер: localhost:9092
- Топик: raw-data
- Количество партиций: 1
- Коэффициент репликации: 1

## Файлы

- `batch_producer.py` — отправка исторических данных из CSV-файла.
- `realtime_producer.py` — получение и отправка актуальных курсов валют.
- `consumer_hdfs.py` — получение сообщений из Kafka и сохранение в HDFS.

## Запуск Consumer

```powershell
py kafka/consumer_hdfs.py
```

## Запуск Batch Producer

Отправка первых 10 записей для проверки:

```powershell
py kafka/batch_producer.py --limit 10
```

Отправка оставшихся записей:

```powershell
py kafka/batch_producer.py --skip 10
```

Отправка полного датасета при первоначальной загрузке:

```powershell
py kafka/batch_producer.py
```

## Запуск Real-time Producer

```powershell
py kafka/realtime_producer.py --interval 15 --polls 2
```

Параметр `interval` задаёт интервал между запросами, а `polls` — количество запросов.

Для непрерывной работы:

```powershell
py kafka/realtime_producer.py --interval 60
```

## Хранение данных

Consumer автоматически сохраняет полученные данные в HDFS через SSH.

Исторические данные:

```text
/user/cloudera/raw_data/source=batch/date=YYYY-MM-DD/
```

Актуальные данные:

```text
/user/cloudera/raw_data/source=realtime/date=YYYY-MM-DD/
```

Формат хранения — JSON Lines.

Размер пакета — до 100 записей.

## Возникшие проблемы

При запуске Kafka возникали ошибки удаления служебных файлов в Windows. Для решения проблемы было создано новое хранилище Kafka и временно отключена автоматическая очистка и уплотнение журналов.

Также потребовалось настроить SSH-подключение к виртуальной машине Cloudera из-за несовместимости версий OpenSSH.

## Результаты тестирования

- Исторических записей: 741.
- Актуальных записей: 3.
- Всего отправлено сообщений: 744.
- Сохранено записей в HDFS: 744.
- Количество JSON-файлов: 10.

Передача и сохранение данных прошли успешно.