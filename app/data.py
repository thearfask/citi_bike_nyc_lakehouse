import os
import re
from datetime import date, timedelta
from urllib.parse import urlsplit

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config


def catalog():
    name = os.environ.get("CITI_BIKE_CATALOG", "nyc_citi_bike_catalog")
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise ValueError("Set CITI_BIKE_CATALOG to a valid catalog name.")
    return f"`{name}`"


@st.cache_data(ttl=300, max_entries=64, show_spinner=False)
def query(statement, parameters=None):
    config = Config()
    warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]
    with sql.connect(
        server_hostname=urlsplit(config.host).hostname,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: config.authenticate,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(statement, parameters=parameters)
            return pd.DataFrame.from_records(
                cursor.fetchall(), columns=[column[0] for column in cursor.description]
            )


def trip_bounds():
    return query(f"""
        SELECT MIN(TRY_CAST(started_at AS TIMESTAMP_NTZ)::DATE) AS first_day,
               MAX(TRY_CAST(started_at AS TIMESTAMP_NTZ)::DATE) AS last_day
        FROM {catalog()}.bronze.raw_trips_tbl
        WHERE NULLIF(TRIM(ride_id), '') IS NOT NULL
    """).iloc[0]


def trip_summary(start: date, end: date, rider: str):
    return query(f"""
        WITH parsed AS (
            SELECT TRY_CAST(started_at AS TIMESTAMP_NTZ) AS trip_start,
                   TRY_CAST(ended_at AS TIMESTAMP_NTZ) AS trip_end,
                   COALESCE(NULLIF(LOWER(TRIM(member_casual)), ''), 'unknown') AS rider,
                   COALESCE(NULLIF(LOWER(TRIM(rideable_type)), ''), 'unknown') AS bike,
                   NULLIF(TRIM(start_station_name), '') AS station
            FROM {catalog()}.bronze.raw_trips_tbl
            WHERE NULLIF(TRIM(ride_id), '') IS NOT NULL
        ),
        selected AS (
            SELECT CAST(trip_start AS DATE) AS day, rider, bike, station,
                   TIMESTAMPDIFF(SECOND, trip_start, trip_end) AS duration_seconds
            FROM parsed
            WHERE trip_start >= CAST(:start_day AS TIMESTAMP_NTZ)
              AND trip_start < CAST(:end_day AS TIMESTAMP_NTZ)
              AND (:rider = '' OR rider = :rider)
        ),
        totals AS (
            SELECT CASE
                       WHEN GROUPING(day) = 0 THEN 'daily'
                       WHEN GROUPING(rider) = 0 THEN 'rider'
                       WHEN GROUPING(bike) = 0 THEN 'bike'
                       WHEN GROUPING(station) = 0 THEN 'station'
                       ELSE 'total'
                   END AS metric,
                   COALESCE(CAST(day AS STRING), rider, bike, station) AS label,
                   COUNT(*) AS trips,
                   AVG(CASE WHEN duration_seconds > 0 THEN duration_seconds / 60.0 END)
                       AS avg_minutes
            FROM selected
            GROUP BY GROUPING SETS ((), (day), (rider), (bike), (station))
        ),
        ranked AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY metric ORDER BY trips DESC, label)
                       AS rank_in_metric
            FROM totals
            WHERE metric <> 'station' OR label IS NOT NULL
        )
        SELECT metric, label, trips, avg_minutes
        FROM ranked
        WHERE metric <> 'station' OR rank_in_metric <= 10
        ORDER BY metric, rank_in_metric
    """, {"start_day": start.isoformat(), "end_day": (end + timedelta(days=1)).isoformat(),
          "rider": rider})


def recent_events():
    return query(f"""
        SELECT batch_id, data_month, stage, status, source_zip_name,
               TRY_CAST(finished_at AS TIMESTAMP) AS finished_at
        FROM {catalog()}.audit.audit_events_tbl
        ORDER BY finished_at DESC NULLS LAST, event_id DESC
        LIMIT 100
    """)
