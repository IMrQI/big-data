-- Load historical currency rates from HDFS

raw_data = LOAD
    '/user/cloudera/raw_data/source=batch/date=*/*.json'
    USING JsonLoader(
        'source:chararray,date:chararray,currency:chararray,nominal:int,value:double,rate_rub:double,timestamp:chararray'
    );

-- Select required fields

rates = FOREACH raw_data GENERATE
    currency AS currency,
    date AS rate_date,
    rate_rub AS rate;

-- Remove invalid records and duplicates

valid_rates = FILTER rates BY
    currency IS NOT NULL AND
    rate_date IS NOT NULL AND
    rate IS NOT NULL AND
    rate > 0;

unique_rates = DISTINCT valid_rates;

-- Group by currency

grouped_rates = GROUP unique_rates BY currency;

-- Select 10 highest rates for each currency

top_rates = FOREACH grouped_rates {
    sorted_rates = ORDER unique_rates BY rate DESC, rate_date ASC;
    limited_rates = LIMIT sorted_rates 10;
    GENERATE FLATTEN(limited_rates)
        AS (currency:chararray, rate_date:chararray, rate:double);
};

-- Sort final results

result = ORDER top_rates BY currency ASC, rate DESC, rate_date ASC;

-- Save results to HDFS

STORE result INTO
    '/user/cloudera/results_currency_project_pig'
    USING PigStorage('\t');