
import sys

current_carrier = None
total_delay = 0.0
total_count = 0

for line in sys.stdin:

    carrier, delay, count = line.strip().split("\t")

    delay = float(delay)
    count = int(count)

    if current_carrier == carrier:

        total_delay += delay
        total_count += count

    else:

        if current_carrier is not None:
            average_delay = total_delay / total_count
            print(f"{current_carrier}\t{average_delay:.10f}\t{total_count}")

        current_carrier = carrier
        total_delay = delay
        total_count = count

if current_carrier is not None:
    average_delay = total_delay / total_count
    print(f"{current_carrier}\t{average_delay:.10f}\t{total_count}")
