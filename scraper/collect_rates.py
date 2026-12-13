"""Download historical official exchange rates from the Bank of Russia."""
import argparse
import csv
import logging
import xml.etree.ElementTree as ET
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import requests

URL = 'https://www.cbr.ru/scripts/XML_dynamic.asp'
CURRENCIES = {'USD': 'R01235', 'EUR': 'R01239', 'CNY': 'R01375'}
ROOT = Path(__file__).resolve().parents[1]
FIELDS = ['date', 'currency', 'nominal', 'value', 'rate_rub']


def parse_records(xml_bytes, currency):
    root = ET.fromstring(xml_bytes)
    rows = []
    for record in root.findall('Record'):
        nominal = int(record.findtext('Nominal'))
        value = Decimal(record.findtext('Value').replace(',', '.'))
        if nominal <= 0 or value <= 0:
            raise ValueError('Invalid exchange rate')
        rows.append({'date': datetime.strptime(record.attrib['Date'], '%d.%m.%Y').date().isoformat(),
                     'currency': currency, 'nominal': nominal, 'value': str(value),
                     'rate_rub': str(value / nominal)})
    if not rows:
        raise ValueError('No records returned for ' + currency)
    return rows


def collect(start, end):
    if start > end or end > date.today():
        raise ValueError('Invalid date range')
    rows = []
    with requests.Session() as session:
        for currency, code in CURRENCIES.items():
            response = session.get(URL, params={'date_req1': start.strftime('%d/%m/%Y'),
                'date_req2': end.strftime('%d/%m/%Y'), 'VAL_NM_RQ': code}, timeout=30)
            response.raise_for_status()
            records = parse_records(response.content, currency)
            rows.extend(records)
            logging.info('%s: %d records', currency, len(records))
    unique = {(row['date'], row['currency']): row for row in rows}
    return sorted(unique.values(), key=lambda row: (row['date'], row['currency']))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=date.fromisoformat, default=date(2025, 1, 1))
    parser.add_argument('--end', type=date.fromisoformat, default=date(2025, 12, 31))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
    try:
        rows = collect(args.start, args.end)
        output = ROOT / 'data' / 'dataset.csv'
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open('w', newline='', encoding='utf-8') as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        logging.info('Saved %d records to %s', len(rows), output)
    except (requests.RequestException, ET.ParseError, ValueError, ArithmeticError, OSError, TypeError, KeyError) as error:
        logging.error('Collection failed: %s', error)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
