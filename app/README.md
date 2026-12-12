# Citi Bike Lakehouse dashboard

A read-only Streamlit dashboard for the [Citi Bike lakehouse pipeline](https://github.com/thearfask/citi_bike_nyc_lakehouse/tree/dev). The Trips view shows daily volume, duration, rider and bike mix, and top start stations. The Pipeline view shows the latest 100 extraction and ingestion audit events.

Trips use the Bronze table because the pipeline currently has no published Silver or Gold trips table. The default window is the latest 30 calendar days of available data. Dates use the local clock values in the source. Counts include each row with a nonblank ride ID and a parseable start time, so repeated ride IDs can contribute more than once. Average duration uses positive, parseable intervals. The station ranking groups by the recorded start station name.

## Deploy to Databricks Apps

1. Create a custom app and configure this GitHub repository as its source.
2. Add a SQL warehouse resource with **Can use** and resource key `sql-warehouse`. Databricks passes its ID to the app using `app.yaml`.
3. Copy the app service principal's application ID from the app's authorization settings. A Unity Catalog owner or administrator can run the SQL below after replacing `APP_SERVICE_PRINCIPAL_APPLICATION_ID`. The app uses its own OAuth credentials. Viewers with app access see what the app service principal can read.
4. Choose **Deploy → From Git** and select branch `main`. Open the app and check both views. SQL query results are cached for five minutes and can be reloaded with **Refresh data**.

The target catalog defaults to `nyc_citi_bike_catalog`. Change `CITI_BIKE_CATALOG` in `app.yaml` and adjust the grants for a different deployment catalog.

```sql
GRANT USE CATALOG ON CATALOG nyc_citi_bike_catalog TO \`APP_SERVICE_PRINCIPAL_APPLICATION_ID\`;
GRANT USE SCHEMA ON SCHEMA nyc_citi_bike_catalog.bronze TO \`APP_SERVICE_PRINCIPAL_APPLICATION_ID\`;
GRANT USE SCHEMA ON SCHEMA nyc_citi_bike_catalog.audit TO \`APP_SERVICE_PRINCIPAL_APPLICATION_ID\`;
GRANT SELECT ON TABLE nyc_citi_bike_catalog.bronze.raw_trips_tbl TO \`APP_SERVICE_PRINCIPAL_APPLICATION_ID\`;
GRANT SELECT ON TABLE nyc_citi_bike_catalog.audit.audit_events_tbl TO \`APP_SERVICE_PRINCIPAL_APPLICATION_ID\`;
```

## Run locally

With Databricks unified authentication configured for an identity with warehouse and table access, set `DATABRICKS_WAREHOUSE_ID` to your warehouse ID and run:

```sh
uv run --with-requirements requirements.txt streamlit run app.py
```
