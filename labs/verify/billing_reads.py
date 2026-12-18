"""Live checks read from the Cloud Billing export: what chapters 23, 27, 29 and 30 really cost.

Steps (python labs/verify/billing_reads.py <step>):
  newest   the newest usage hour in the export (it runs hours behind)
  lineage  chapter 27: automatic lineage, premium processing for the project by hour, 17 and 18 December 2026
  scans    chapter 27: data quality and profile scans (label goog-dataplex-workload-type DATA_QUALITY / DATA_PROFILE)
  spark    chapter 23: serverless Spark rows for the 18 December 00:00 hour (the recorded batch ran 00:29 to 00:31 UTC)
  copy     chapter 29: cross-region rows for the 02:00 hour (the recorded copies ran 02:28 to 02:35 UTC)
  bqml     chapter 30: BigQuery ML rows for the 02:00 hour (the recorded CREATE MODEL ran at 02:36 UTC)
  catalog  list prices from the Cloud Billing Catalog: BigQuery ML in EU, and cross-region networking between EU
           and europe-west4 (the SKUs the chapters 29 and 30 rows name)
Free: each query reads a few MiB of the export, inside the free tier. The export is for the whole billing account, so
every query filters on this project. Costs are in the billing account's currency, as the export shows them.
"""
import sys

from northlight import clients, config

P = config.PROJECT
c = clients.bq()
_t = [x.table_id for x in c.list_tables(f"{P}.billing_export") if x.table_id.startswith("gcp_billing_export_v1")][0]
T = f"`{P}.billing_export.{_t}`"
MINE = f"project.id = '{P}'"
WORKLOAD = "(SELECT l.value FROM UNNEST(labels) l WHERE l.key = 'goog-dataplex-workload-type')"


def _q(sql):
    return list(c.query(sql).result())


def newest():
    r = _q(f"SELECT MAX(usage_end_time) AS u, MAX(export_time) AS e, ANY_VALUE(currency) AS cur FROM {T} WHERE {MINE}")[0]
    print(f"newest usage hour ends {r.u:%Y-%m-%d %H:%M} UTC; last export {r.e:%Y-%m-%d %H:%M} UTC; currency {r.cur}")


def _workload(kinds):
    rows = _q(f"""SELECT usage_start_time AS h, {WORKLOAD} AS w, location.location AS loc,
                         SUM(usage.amount_in_pricing_units) AS mdcuh, SUM(cost) AS cost, ANY_VALUE(currency) AS cur
                  FROM {T} WHERE {MINE} AND service.description = 'Dataplex'
                    AND sku.description LIKE 'Dataplex Premium Processing%'
                    AND usage_start_time >= TIMESTAMP '2026-12-17 00:00:00'
                    AND {WORKLOAD} IN UNNEST({kinds})
                  GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""")
    if not rows:
        print(f"  no premium processing rows labelled {kinds} for this project since 2026-12-17")
        return
    tot, cost = {}, {}
    for r in rows:
        print(f"  {r.h:%m-%d %H:00} {r.w:12s} {r.loc:14s} {r.mdcuh / 1000:7.4f} DCU-hours  {r.cost:.6f} {r.cur}")
        tot[r.w] = tot.get(r.w, 0) + r.mdcuh / 1000
        cost[r.w] = cost.get(r.w, 0) + r.cost
    for w in tot:
        print(f"  total {w}: {tot[w]:.4f} DCU-hours, {cost[w]:.4f} {rows[0].cur}")


def lineage():
    print("automatic lineage (every BigQuery job in the project while the Data Lineage API is on):")
    _workload(["LINEAGE"])


def scans():
    print("data quality and profile scans:")
    _workload(["DATA_QUALITY", "DATA_PROFILE", "DATA_DISCOVERY"])


def _window(start, end, where):
    rows = _q(f"""SELECT service.description AS s, sku.description AS k, usage_start_time AS h,
                         SUM(usage.amount_in_pricing_units) AS n, ANY_VALUE(usage.pricing_unit) AS u,
                         SUM(cost) AS cost, ANY_VALUE(currency) AS cur
                  FROM {T} WHERE {MINE} AND usage_start_time >= TIMESTAMP '{start}' AND usage_start_time < TIMESTAMP '{end}'
                    AND ({where})
                  GROUP BY 1, 2, 3 ORDER BY 3, 1, 2""")
    if not rows:
        print(f"  no rows yet for {start} to {end} UTC")
    for r in rows:
        print(f"  {r.h:%m-%d %H:00} {r.s} | {r.k}: {r.n:.6f} {r.u}, {r.cost:.6f} {r.cur}")


def spark():
    print("serverless Spark, 18 December 00:00 to 01:00 UTC:")
    _window("2026-12-18 00:00:00", "2026-12-18 01:00:00",
            "service.description LIKE '%Spark%' OR service.description LIKE '%Dataproc%' OR sku.description LIKE '%DCU%' "
            "AND service.description != 'Dataplex'")


def copy():
    print("cross-region traffic and copies, 18 December 02:00 to 03:00 UTC:")
    _window("2026-12-18 02:00:00", "2026-12-18 03:00:00",
            "LOWER(sku.description) LIKE '%cross region%' OR LOWER(sku.description) LIKE '%inter-region%' "
            "OR LOWER(sku.description) LIKE '%copy%' OR LOWER(sku.description) LIKE '%replication%'")


def bqml():
    print("BigQuery ML and analysis in EU, 18 December 02:00 to 03:00 UTC:")
    _window("2026-12-18 02:00:00", "2026-12-18 03:00:00",
            "service.description = 'BigQuery' AND (LOWER(sku.description) LIKE '%ml%' "
            "OR LOWER(sku.description) LIKE '%machine learning%' OR LOWER(sku.description) LIKE '%analysis%')")


def _skus(service_name, keep):
    from northlight.clients import rest
    st, b = rest("GET", "https://cloudbilling.googleapis.com/v1/services", params={"pageSize": 5000})
    sid = [x["serviceId"] for x in b.get("services", []) if x["displayName"] == service_name]
    if not sid:
        print(f"  service {service_name!r} not found (HTTP {st})")
        return
    token, out = None, []
    while True:
        params = {"pageSize": 5000, "currencyCode": "USD", **({"pageToken": token} if token else {})}
        st, b = rest("GET", f"https://cloudbilling.googleapis.com/v1/services/{sid[0]}/skus", params=params)
        out += b.get("skus", [])
        token = b.get("nextPageToken")
        if not token:
            break
    for k in out:
        if keep(k):
            for tier in k["pricingInfo"][0]["pricingExpression"]["tieredRates"]:
                u = tier["unitPrice"]
                price = int(u.get("units", 0)) + u.get("nanos", 0) / 1e9
                print(f"  {k['description']} [{', '.join(k.get('serviceRegions', []))}]: from {tier['startUsageAmount']}"
                      f" {k['pricingInfo'][0]['pricingExpression']['usageUnit']}, USD {price:g}")


def catalog():
    print("BigQuery SKUs in the Cloud Billing Catalog that name ML or a model (any region):")
    _skus("BigQuery", lambda k: any(w in k["description"] for w in ("ML", "Machine Learning", "Model")))
    print("  (end of list)")
    print("BigQuery's cross-region transfer SKUs within Europe:")
    _skus("BigQuery", lambda k: "Cross Region" in k["description"] and "within Europe" in k["description"])
    print("BigQuery's on-demand analysis SKU for the EU multi-region:")
    _skus("BigQuery", lambda k: k["description"] == "Analysis" and "europe" in k.get("serviceRegions", []))


if __name__ == "__main__":
    for step in sys.argv[1:]:
        globals()[step]()
