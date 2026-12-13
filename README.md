# Анализ курсов валют

Проектная работа по дисциплине «Основы работы с большими данными».

Цель работы — реализовать сбор курсов валют, передачу данных через Apache Kafka, сохранение в HDFS, обработку данных и визуализацию полученных результатов.

## Источник данных

Данные получены с официального сайта Центрального банка РФ.

Для анализа были выбраны три валюты:

- USD — доллар США;
- EUR — евро;
- CNY — китайский юань.

Исторические данные собраны за 2025 год. Всего получена 741 историческая запись и 3 записи с актуальными курсами.

## Используемые технологии

- Python
- Apache Kafka
- Hadoop и HDFS
- MapReduce
- Apache Hive
- Apache Pig
- Pandas, NumPy, Matplotlib
- Cloudera QuickStart VM
- VirtualBox

## Структура проекта

```text
big-data/
├── data/           — исходные данные
├── scraper/        — сбор данных с сайта ЦБ
├── kafka/          — producer и consumer
├── hadoop/         — скрипты аналитики
├── visualization/  — построение графиков
├── results/        — результаты работы
├── README.md
└── requirements.txt
```

## Схема работы проекта

```text
Сайт ЦБ РФ
     |
Сбор данных
     |
Batch Producer / Real-time Producer
     |
Apache Kafka
     |
Consumer
     |
HDFS
     |
MapReduce / Hive / Pig
     |
Графики и отчёт
```

## Установка библиотек

```powershell
py -m pip install -r requirements.txt
```

## Сбор данных

```powershell
py scraper/collect_rates.py
```

После выполнения программы создаётся файл `data/dataset.csv` с историческими курсами валют.

## Запуск Kafka

Используется Apache Kafka 4.2.0.

Адрес сервера: `localhost:9092`.

Название топика: `raw-data`.

Запуск сервера из папки Kafka:

```powershell
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

Создание топика:

```powershell
.\bin\windows\kafka-topics.bat --create --if-not-exists --bootstrap-server localhost:9092 --topic raw-data --partitions 1 --replication-factor 1
```

## Запуск Consumer

```powershell
py kafka/consumer_hdfs.py
```

Consumer получает сообщения из Kafka и сохраняет их в HDFS через SSH.

Для подключения к Cloudera используется проброс порта 2222 и отдельный SSH-ключ `~/.ssh/bigdata_cloudera`. Ключ необходимо настроить самостоятельно, в репозитории он отсутствует.

## Отправка исторических данных

Сначала отправляем 10 записей для проверки:

```powershell
py kafka/batch_producer.py --limit 10
```

Затем отправляем оставшиеся записи:

```powershell
py kafka/batch_producer.py --skip 10
```

Если данные ещё не загружались, можно отправить весь датасет одной командой:

```powershell
py kafka/batch_producer.py
```

## Отправка актуальных данных

```powershell
py kafka/realtime_producer.py --interval 15 --polls 2
```

Программа получает актуальные курсы валют с сайта ЦБ и отправляет их в Kafka. Если курс не изменился, повторная отправка в рамках одного запуска не производится.

## Хранение данных

Данные сохраняются в HDFS в формате JSON Lines.

Исторические данные:

```text
/user/cloudera/raw_data/source=batch/
```

Актуальные данные:

```text
/user/cloudera/raw_data/source=realtime/
```

Всего в HDFS было сохранено 744 записи.

## Анализ данных

Для обработки данных использовались три инструмента.

### MapReduce

Расчёт количества записей, среднего, минимального и максимального курса каждой валюты.

Для запуска необходимо перенести mapper.py и reducer.py в Cloudera и выполнить команду из каталога с этими файлами:

```bash
hadoop jar /usr/lib/hadoop-mapreduce/hadoop-streaming.jar \
-D mapreduce.job.name=CurrencyAnalytics \
-D mapreduce.job.reduces=1 \
-files mapper.py,reducer.py \
-input '/user/cloudera/raw_data/source=batch/date=*/*.json' \
-input '/user/cloudera/raw_data/source=realtime/date=*/*.json' \
-output /user/cloudera/results_currency_project_mr \
-mapper "python mapper.py" \
-reducer "python reducer.py"
```

### Hive

Создание внешней таблицы и выполнение двух SQL-запросов:

- Общая статистика по валютам.
- Помесячная статистика за 2025 год.

Запуск в Cloudera из папки с файлом analytics.hql:

```bash
hive --hiveconf ingest_date=2026-12-13 -f analytics.hql
```

Дата указывается в соответствии с каталогом загруженных данных.

### Pig

Определение десяти дней с максимальными курсами для каждой валюты.

Запуск в Cloudera из папки с файлом analytics.pig:

```bash
pig -x mapreduce analytics.pig
```

При повторном запуске MapReduce и Pig необходимо использовать новые выходные каталоги или предварительно убрать старые результаты.

## Визуализация

После выполнения аналитики результаты выгружаются из HDFS и переносятся в папку `results` на компьютере.

Для построения графиков необходимы файлы:

- batch.jsonl
- realtime.jsonl
- mapreduce.tsv
- hive_summary.tsv
- hive_monthly.tsv
- pig_top10.tsv

Запуск программы:

```powershell
py visualization/dashboard.py
```

Программа создаёт шесть графиков, общий дашборд и текстовый отчёт.

![Дашборд](results/dashboard.png)

## Результаты работы

| Валюта | Средний курс за 2025 год | Минимум | Максимум |
|---|---:|---:|---:|
| USD | 83,2108 | 76,0937 | 103,4380 |
| EUR | 94,0522 | 87,5697 | 106,2493 |
| CNY | 11,5273 | 10,7328 | 13,9486 |

Всего:

- Собрана 741 историческая запись.
- Получено 3 актуальных курса.
- Обработано 744 записи.
- Построено 6 графиков.
- Сформирован текстовый отчёт.
- Результаты MapReduce и Hive совпали.

В репозитории хранится образец исходных данных. Полные файлы с историческими данными находятся в итоговом архиве проекта.

## Вывод

В ходе выполнения проекта был реализован полный процесс сбора, передачи, хранения и обработки данных. На основе полученных результатов построены графики и проведён анализ изменения курсов валют за 2025 год.