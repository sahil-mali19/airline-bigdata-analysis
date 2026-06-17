#!/usr/bin/env python3
"""
=============================================================================
HADOOP MAPREDUCE — REDUCER: Airline Delay Analysis
=============================================================================
Author  : Sahil Mali | MSc BA&C, Strathclyde
Job     : Aggregate delay metrics per airport
=============================================================================
"""

import sys

def reducer():
    """
    Reads sorted (key, value) pairs from mapper.
    Aggregates: total delay, flight count → computes avg delay per airport.

    Output format (TSV):
        airport  total_flights  avg_delay_mins  delayed_flights  delay_rate%
    """
    current_airport = None
    total_delay     = 0.0
    flight_count    = 0
    delayed_count   = 0
    DELAY_THRESHOLD = 15.0  # FAA definition: >15 min = delayed

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        try:
            airport, value_str = line.split('\t')
            delay_str, count_str = value_str.split(',')
            delay = float(delay_str)
            count = int(count_str)

            if current_airport == airport:
                total_delay   += delay
                flight_count  += count
                if delay > DELAY_THRESHOLD:
                    delayed_count += 1
            else:
                # Emit result for previous airport
                if current_airport is not None and flight_count > 0:
                    avg_delay  = total_delay / flight_count
                    delay_rate = delayed_count / flight_count * 100
                    print(f"{current_airport}\t{flight_count}\t"
                          f"{avg_delay:.2f}\t{delayed_count}\t{delay_rate:.1f}")

                # Reset for new airport
                current_airport = airport
                total_delay     = delay
                flight_count    = count
                delayed_count   = 1 if delay > DELAY_THRESHOLD else 0

        except (ValueError, IndexError):
            pass

    # Emit final airport
    if current_airport is not None and flight_count > 0:
        avg_delay  = total_delay / flight_count
        delay_rate = delayed_count / flight_count * 100
        print(f"{current_airport}\t{flight_count}\t"
              f"{avg_delay:.2f}\t{delayed_count}\t{delay_rate:.1f}")


if __name__ == '__main__':
    reducer()
