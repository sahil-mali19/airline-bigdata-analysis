#!/usr/bin/env python3
"""
=============================================================================
HADOOP MAPREDUCE — MAPPER: Airline Delay Analysis
=============================================================================
Author  : Sahil Mali | MSc BA&C, Strathclyde
Job     : Compute average arrival delay by airport
Cluster : AWS EMR — Hadoop Streaming

How to Run on AWS EMR:
    hadoop jar /usr/lib/hadoop/hadoop-streaming.jar \
        -input  s3://bucket/airline_data/     \
        -output s3://bucket/output/           \
        -mapper  airline_mapper.py            \
        -reducer airline_reducer.py

Local Test:
    cat sample_data.csv | python3 airline_mapper.py | sort | python3 airline_reducer.py
=============================================================================
"""

import sys

def mapper():
    """
    Reads CSV records from stdin.
    Emits: (origin_airport TAB arr_delay) for each delayed flight.

    Input format (CSV):
        flight_date, year, month, quarter, day_of_week, carrier,
        carrier_name, origin, origin_city, origin_region, dest,
        dest_city, dep_time, arr_delay, delay_minutes, delay_cause,
        weather_delay, cancelled, diverted, flight_dist
    """
    ORIGIN_COL    = 7   # 0-indexed column positions
    ARR_DELAY_COL = 13
    CANCELLED_COL = 17

    for line in sys.stdin:
        line = line.strip()

        # Skip header
        if line.startswith('flight_date') or line.startswith('FlightDate'):
            continue

        try:
            fields = line.split(',')

            origin    = fields[ORIGIN_COL].strip()
            arr_delay = float(fields[ARR_DELAY_COL].strip())
            cancelled = int(fields[CANCELLED_COL].strip())

            # Only emit valid, non-cancelled flights
            if origin and not cancelled:
                # Key = airport code | Value = delay_minutes,1
                print(f"{origin}\t{arr_delay:.1f},1")

        except (ValueError, IndexError):
            # Skip malformed records (standard MapReduce pattern)
            pass


if __name__ == '__main__':
    mapper()
