import logging
import os
from datetime import timedelta

import pandas as pd
import streamlit as st

from data import query, recent_events, trip_bounds, trip_summary

logger = logging.getLogger(__name__)


def show_trips():
    bounds = trip_bounds()
    if pd.isna(bounds.last_day):
        st.info("No Bronze rows with a ride ID and a valid start date were found.")
        return

    first_day = pd.Timestamp(bounds.first_day).date()
    last_day = pd.Timestamp(bounds.last_day).date()
    dates = st.sidebar.date_input(
        "Trip start dates",
        value=(max(first_day, last_day - timedelta(days=29)), last_day),
        min_value=first_day,
        max_value=last_day,
    )
    rider = st.sidebar.selectbox("Rider type", ["All riders", "Member", "Casual"])
    if len(dates) != 2:
        st.info("Select a start and end date.")
        return

    summary = trip_summary(*dates, "" if rider == "All riders" else rider.lower())
    total = summary.loc[summary.metric.eq("total")].iloc[0]
    if not total.trips:
        st.info("No trips match the selected filters.")
        return

    trips, duration = st.columns(2)
    trips.metric("Bronze trip rows", f"{int(total.trips):,}")
    avg = total.avg_minutes
    duration.metric("Average ride duration", "—" if pd.isna(avg) else f"{avg:,.1f} min")
    st.caption("Counts may include duplicate ride IDs. Average duration uses positive, parseable intervals.")

    daily = summary.loc[summary.metric.eq("daily"), ["label", "trips"]].copy()
    daily["label"] = pd.to_datetime(daily["label"])
    daily = daily.set_index("label").reindex(
        pd.date_range(*dates, name="Date"), fill_value=0
    )
    st.subheader("Daily trips")
    st.line_chart(daily, y="trips", y_label="Trip rows")

    for column, metric, heading in zip(
        st.columns(2), ("rider", "bike"), ("Rider mix", "Bike mix")
    ):
        with column:
            st.subheader(heading)
            groups = summary.loc[summary.metric.eq(metric), ["label", "trips"]]
            st.bar_chart(groups, x="label", y="trips", x_label=heading, y_label="Trip rows")

    st.subheader("Top start stations")
    stations = summary.loc[summary.metric.eq("station"), ["label", "trips"]]
    if stations.empty:
        st.info("No start station names are available for the selected trips.")
    else:
        st.dataframe(
            stations.rename(columns={"label": "Station", "trips": "Trip rows"}),
            hide_index=True,
        )


def show_pipeline():
    st.subheader("Recent pipeline events")
    st.caption("Latest 100 events across extraction and Bronze ingestion.")
    events = recent_events()
    if events.empty:
        st.info("No pipeline events have been recorded.")
        return
    st.dataframe(
        events.rename(columns={
            "batch_id": "Batch", "data_month": "Source month", "stage": "Stage",
            "status": "Status", "source_zip_name": "ZIP file", "finished_at": "Finished",
        }),
        hide_index=True,
    )


st.set_page_config(page_title="Citi Bike Lakehouse", layout="wide")
st.title("Citi Bike Lakehouse")
if not os.environ.get("DATABRICKS_WAREHOUSE_ID"):
    st.info("Attach a SQL warehouse with the resource key sql-warehouse to load the dashboard.")
    st.stop()

page = st.sidebar.radio("View", ["Trips", "Pipeline"])
if st.sidebar.button("Refresh data"):
    query.clear()

try:
    with st.spinner("Loading dashboard data…"):
        if page == "Trips":
            show_trips()
        else:
            show_pipeline()
except Exception:
    logger.exception("Could not load %s", page)
    st.error("Could not load this view. Check the SQL warehouse, app table grants, and deployment logs.")
