
import sys
import csv

for line in sys.stdin:

    try:
        row = next(csv.reader([line]))

        carrier = row[0]
        delay = float(row[1])

        print(f"{carrier}\t{delay}\t1")

    except (ValueError, IndexError, StopIteration):
        continue
