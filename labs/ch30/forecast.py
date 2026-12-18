"""Chapter 30, BigQuery ML in one chapter: the steps run.sh calls one by one (python forecast.py <step>).

Trips per zone per hour from the real history, eight weeks up to Sunday 2022-06-26; then tomorrow's demand (48
hours, Monday and Tuesday 27 and 28 June 2022) forecast two ways: an ARIMA_PLUS model (CREATE MODEL,
ML.FORECAST, ML.EVALUATE) and AI.FORECAST with the built-in TimesFM model (no model to train). Both are scored
against what really happened, and the 8 am answer ("which zones need bikes?") is compared. Everything lives in
nl_scratch_ch30 and is deleted at the end (run.sh calls `cleanup`, also after a failure).
"""
import os
import sys
import time

from google.cloud import bigquery

from northlight import clients, config
from northlight.clients import err, run, sql_file, size

P = config.PROJECT
DS = "nl_scratch_ch30"
HERE = os.path.dirname(os.path.abspath(__file__))


def _sql(name):
    return sql_file(os.path.join(HERE, name), scratch=DS)


def series():
    c = clients.bq()
    ds = bigquery.Dataset(f"{P}.{DS}")
    ds.location = config.BQ_LOCATION
    ds.labels = dict(config.LABELS)
    ds.storage_billing_model = "PHYSICAL"
    c.create_dataset(ds, exists_ok=True)
    run(c, _sql("series.sql"), label="hourly trips per zone, 2022-05-02 to 2022-06-28 (every hour, zeros filled)")
    _, rows = run(c, f"""SELECT COUNT(DISTINCT zone_id) AS zones, COUNT(*) AS points, MIN(hour) AS first, MAX(hour) AS last,
          COUNTIF(hour < TIMESTAMP '2022-06-27') AS train, SUM(trips) AS trips
        FROM `{P}.{DS}.zone_hourly`""")
    r = rows[0]
    print(f"  {r.zones} zones, {r.points:,} points ({r.train:,} for training), {r.first:%Y-%m-%d %H:%M} to"
          f" {r.last:%Y-%m-%d %H:%M}, {r.trips:,} trips")
    t = c.get_table(f"{P}.{DS}.zone_hourly")
    print(f"  table size {size(t.num_bytes)}")


def arima():
    c = clients.bq()
    t0 = time.time()
    job, _ = run(c, _sql("arima_create.sql"), label="CREATE MODEL arima_zone_hourly (ARIMA_PLUS, 30 series)")
    print(f"  trained in {time.time() - t0:.0f} s of wall time; statement {job.statement_type}")
    st = job._properties["statistics"]["query"]
    ml = st.get("mlStatistics", {})
    print(f"  mlStatistics: modelType {ml.get('modelType')}, trainingType {ml.get('trainingType')},"
          f" iterations {len(ml.get('iterationResults', []))}")
    _, rows = run(c, f"""SELECT zone_id, non_seasonal_p AS p, non_seasonal_d AS d, non_seasonal_q AS q,
          has_drift, ROUND(aic, 0) AS aic, seasonal_periods, has_holiday_effect
        FROM ML.ARIMA_EVALUATE(MODEL `{P}.{DS}.arima_zone_hourly`, STRUCT(FALSE AS show_all_candidate_models))
        ORDER BY zone_id LIMIT 3""", label="ML.ARIMA_EVALUATE: the model chosen for each zone (first three)")
    for r in rows:
        print(f"  {r.zone_id}: ARIMA({r.p},{r.d},{r.q}) drift {r.has_drift}, AIC {r.aic}, seasonal {list(r.seasonal_periods)},"
              f" holiday effect {r.has_holiday_effect}")
    run(c, _sql("arima_forecast.sql"), label="ML.FORECAST, 48 hours, 90% interval")
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DS}.forecast_arima`")
    print(f"  {rows[0].n:,} forecast rows")
    _, rows = run(c, f"""SELECT * FROM ML.EVALUATE(MODEL `{P}.{DS}.arima_zone_hourly`,
          (SELECT zone_id, hour, trips FROM `{P}.{DS}.zone_hourly` WHERE hour >= TIMESTAMP '2022-06-27'),
          STRUCT(TRUE AS perform_aggregation, 48 AS horizon))""",
                  label="ML.EVALUATE against the 48 real hours")
    for r in rows[:1]:
        d = dict(r)
        print("  " + ", ".join(f"{k} {v:.2f}" if isinstance(v, float) else f"{k} {v}" for k, v in d.items()))


def timesfm():
    c = clients.bq()
    t0 = time.time()
    job, _ = run(c, _sql("ai_forecast.sql"), label="AI.FORECAST (TimesFM), 48 hours, 90% interval")
    _, rows = run(c, f"SELECT COUNT(*) AS n FROM `{P}.{DS}.forecast_timesfm`")
    print(f"  {rows[0].n:,} forecast rows in {time.time() - t0:.0f} s of wall time; no model to train or store")
    st = job._properties["statistics"]["query"]
    print(f"  statement {job.statement_type}, billingTier {st.get('billingTier')}, totalBytesProcessedAccuracy"
          f" {st.get('totalBytesProcessedAccuracy')}")


def compare():
    c = clients.bq()
    _, rows = run(c, _sql("compare.sql"), label="both forecasts against what happened (48 hours, 30 zones)")
    for r in rows:
        print(f"  {r.method:12s} MAE {r.mae:5.2f} trips an hour, RMSE {r.rmse:5.2f}, inside the 90% interval"
              f" {r.coverage:.0%}, total forecast {r.forecast_total:,.0f} against {r.actual_total:,} real trips")
    _, rows = run(c, _sql("eight_am.sql"), label="8 am on Monday 27 June 2022: the five busiest zones")
    for r in rows:
        print(f"  {r.zone_id}: real {r.actual:3}  ARIMA_PLUS {r.arima:6.1f}  TimesFM {r.timesfm:6.1f}")


def anomalies():
    c = clients.bq()
    try:
        _, rows = run(c, f"""SELECT COUNTIF(is_anomaly) AS anomalies, COUNT(*) AS points
            FROM ML.DETECT_ANOMALIES(MODEL `{P}.{DS}.arima_zone_hourly`, STRUCT(0.99 AS anomaly_prob_threshold))""",
                      label="ML.DETECT_ANOMALIES on the training data (probability 0.99)")
        print(f"  {rows[0].anomalies:,} of {rows[0].points:,} zone-hours flagged")
    except Exception as e:      # noqa: BLE001
        print(f"ML.DETECT_ANOMALIES: REFUSED {err(e)[:250]}")
    try:
        _, rows = run(c, _sql("ai_detect_anomalies.sql"),
                      label="AI.DETECT_ANOMALIES (TimesFM): the 48 real hours against the eight weeks before")
        flagged = [dict(r) for r in rows if r.get("is_anomaly")]
        print(f"  {len(flagged):,} of {len(rows):,} zone-hours flagged; columns {list(dict(rows[0]).keys()) if rows else []}")
        for d in flagged[:3]:
            print("    " + ", ".join(f"{k} {v:.1f}" if isinstance(v, float) else f"{k} {v}" for k, v in d.items()))
    except Exception as e:      # noqa: BLE001
        print(f"AI.DETECT_ANOMALIES: REFUSED {err(e)[:250]}")


def jobs():
    c = clients.bq()
    since = int(os.environ.get("BQP_LAB_START", "0"))
    _, rows = run(c, f"""SELECT statement_type, COUNT(*) AS jobs, SUM(total_bytes_processed) AS processed,
          SUM(total_bytes_billed) AS billed, SUM(total_slot_ms) AS slot_ms
        FROM `region-eu`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP_SECONDS({since})
          AND EXISTS (SELECT 1 FROM UNNEST(labels) l WHERE l.key = 'lab' AND l.value = 'ch30')
        GROUP BY 1 ORDER BY 1""")
    for r in rows:
        print(f"  {r.statement_type:24s} {r.jobs:2} jobs, processed {size(r.processed or 0)}, billed {size(r.billed or 0)},"
              f" slot time {(r.slot_ms or 0) / 1000:,.0f} s")


def cleanup():
    c = clients.bq()
    c.delete_dataset(f"{P}.{DS}", delete_contents=True, not_found_ok=True)
    print(f"dataset {DS} deleted (series, model, forecasts)")
    print(f"datasets named {DS}: {[d.dataset_id for d in c.list_datasets() if d.dataset_id == DS]}")


if __name__ == "__main__":
    globals()[sys.argv[1]]()
