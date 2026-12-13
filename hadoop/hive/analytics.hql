SET hive.execution.engine=mr;

CREATE EXTERNAL TABLE IF NOT EXISTS currency_project_raw (
    raw_json STRING
)
PARTITIONED BY (
    source STRING,
    ingest_date STRING
)
STORED AS TEXTFILE
LOCATION '/user/cloudera/raw_data';

ALTER TABLE currency_project_raw
ADD IF NOT EXISTS PARTITION (
    source='batch',
    ingest_date='${hiveconf:ingest_date}'
)
LOCATION '/user/cloudera/raw_data/source=batch/date=${hiveconf:ingest_date}';

ALTER TABLE currency_project_raw
ADD IF NOT EXISTS PARTITION (
    source='realtime',
    ingest_date='${hiveconf:ingest_date}'
)
LOCATION '/user/cloudera/raw_data/source=realtime/date=${hiveconf:ingest_date}';


CREATE VIEW IF NOT EXISTS currency_project_rates AS
SELECT
    source,
    get_json_object(raw_json, '$.date') AS rate_date,
    get_json_object(raw_json, '$.currency') AS currency,
    CAST(
        get_json_object(raw_json, '$.rate_rub') AS DOUBLE
    ) AS rate_rub
FROM currency_project_raw;


-- Query 1: Currency statistics

INSERT OVERWRITE DIRECTORY
'/user/cloudera/results_currency_project_hive/summary'

SELECT
    source,
    currency,
    COUNT(rate_rub),
    ROUND(AVG(rate_rub), 6),
    ROUND(MIN(rate_rub), 6),
    ROUND(MAX(rate_rub), 6)
FROM currency_project_rates
GROUP BY source, currency
ORDER BY source, currency;


-- Query 2: Monthly historical statistics

INSERT OVERWRITE DIRECTORY
'/user/cloudera/results_currency_project_hive/monthly'

SELECT
    SUBSTR(rate_date, 1, 7) AS rate_month,
    currency,
    COUNT(rate_rub),
    ROUND(AVG(rate_rub), 6),
    ROUND(MIN(rate_rub), 6),
    ROUND(MAX(rate_rub), 6)
FROM currency_project_rates
WHERE source = 'batch'
GROUP BY SUBSTR(rate_date, 1, 7), currency
ORDER BY rate_month, currency;