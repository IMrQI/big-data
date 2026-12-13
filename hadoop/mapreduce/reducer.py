import sys
from itertools import groupby


def read_records():
    for line in sys.stdin:
        key, value = line.strip().split("\t", 1)
        yield key, float(value)


for key, records in groupby(
    read_records(),
    lambda item: item[0]
):
    count = 0
    total = 0.0
    minimum = float("inf")
    maximum = float("-inf")

    for _, rate in records:
        count += 1
        total += rate

        minimum = min(minimum, rate)
        maximum = max(maximum, rate)

    average = total / count
    source, currency = key.split("|")

    sys.stdout.write(
        "%s\t%s\t%d\t%.6f\t%.6f\t%.6f\n"
        % (
            source,
            currency,
            count,
            average,
            minimum,
            maximum
        )
    )