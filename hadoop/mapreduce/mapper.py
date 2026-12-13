import sys
import json


for line in sys.stdin:
    line = line.strip()

    if not line:
        continue

    record = json.loads(line)

    source = record["source"]
    currency = record["currency"]
    rate = float(record["rate_rub"])

    key = "%s|%s" % (source, currency)

    sys.stdout.write("%s\t%.8f\n" % (key, rate))