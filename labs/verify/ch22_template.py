"""Live check for chapter 22, section 22.1: Google's Pub/Sub to BigQuery Dataflow template, run once.

It reuses the chapter 22 lab (labs/ch22/dataflow_lab.py) for the API, the dataset, topic, subscription, bucket,
subnet and worker account, then launches the provided flex template instead of the Beam pipeline: one e2-standard-2
worker, no public IP. Run in one call with VERIFY_CLEANUP=1:
  bash labs/verify/run.sh ch22_template apis_on setup network service_account template
Steps:
  template  an output table, the template launched (JSON messages from the subscription into the table), 60 dock
            readings published as JSON once the job runs, rows counted until they arrive, the job cancelled
  cleanup   the lab's teardown and listing (job, topic, subscription, bucket, account, network, dataset, API)
Cost: about USD 0.10 (a launcher VM and one worker for about 15 minutes, Streaming Engine off by default).
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch22"))
import dataflow_lab as lab  # noqa: E402  the chapter 22 lab

from northlight import clients, config  # noqa: E402
from northlight.clients import rest, run  # noqa: E402

P, REGION, DS = config.PROJECT, config.REGION, lab.DS
apis_on, setup, network, service_account = lab.apis_on, lab.setup, lab.network, lab.service_account
TEMPLATE = f"gs://dataflow-templates-{REGION}/latest/flex/PubSub_to_BigQuery_Flex"
JOB = f"nl-ch22-template-{lab.RUN}"


def template():
    from google.cloud import pubsub_v1
    c = clients.bq()
    run(c, f"""CREATE TABLE `{P}.{DS}.template_out` (dock_id INT64, ts TIMESTAMP, bikes_available INT64,
        ebikes_available INT64, empty_docks INT64, status STRING)""")
    print(f"table {DS}.template_out: the template needs the output table to exist")
    body = {"launchParameter": {
        "jobName": JOB, "containerSpecGcsPath": TEMPLATE,
        "parameters": {"inputSubscription": f"projects/{P}/subscriptions/{lab.SUB}",
                       "outputTableSpec": f"{P}:{DS}.template_out"},
        "environment": {"serviceAccountEmail": lab.SA, "subnetwork": f"regions/{REGION}/subnetworks/{lab.SUBNET}",
                        "ipConfiguration": "WORKER_IP_PRIVATE", "numWorkers": 1, "maxWorkers": 1,
                        "machineType": "e2-standard-2", "tempLocation": f"gs://{lab.BUCKET}/temp",
                        "stagingLocation": f"gs://{lab.BUCKET}/staging",
                        "additionalUserLabels": {"lab": "verify-ch22", "book": "bigquery-in-production"}}}}
    t0 = time.time()
    st, d = rest("POST", f"https://dataflow.googleapis.com/v1b3/projects/{P}/locations/{REGION}/flexTemplates:launch", body)
    if st != 200:
        print(f"launch: HTTP {st} {json.dumps(d)[:400]}")
        return
    jid = d["job"]["id"]
    lab._save(job_id=jid, submitted=t0)
    print(f"template PubSub_to_BigQuery_Flex launched at {lab._now()} UTC (job {JOB})")
    state = None
    while time.time() - t0 < 900:
        j = lab._job()
        if j and j.get("currentState") != state:
            state = j.get("currentState")
            print(f"  +{time.time() - t0:.0f} s: job {state}")
        if state in ("JOB_STATE_RUNNING", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED"):
            break
        time.sleep(10)
    if state != "JOB_STATE_RUNNING":
        return
    pub = pubsub_v1.PublisherClient(credentials=clients.creds())
    topic = pub.topic_path(P, lab.TOPIC)
    sent = time.time()
    futures = []
    for i in range(60):
        msg = {"dock_id": 1000 + i, "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
               "bikes_available": i % 7, "ebikes_available": i % 3, "empty_docks": 20 - i % 7, "status": "in_service"}
        futures.append(pub.publish(topic, json.dumps(msg).encode()))
    for f in futures:
        f.result()
    print(f"published 60 JSON dock readings at {lab._now()} UTC")
    n = 0
    while time.time() - sent < 600:
        n = list(c.query(f"SELECT COUNT(*) AS n FROM `{P}.{DS}.template_out`").result())[0].n
        if n >= 60:
            break
        time.sleep(15)
    print(f"rows in template_out {time.time() - sent:.0f} s after publishing: {n}")
    _, rows = run(c, f"SELECT * FROM `{P}.{DS}.template_out` ORDER BY dock_id LIMIT 2")
    for r in rows:
        print(f"  {dict(r)}")
    st, _ = rest("PUT", f"{lab.DF}/{jid}", {"requestedState": "JOB_STATE_CANCELLED"})
    print(f"cancel requested at {lab._now()} UTC: HTTP {st}; the job lived {(time.time() - t0) / 60:.0f} minutes")
    for _ in range(40):
        j = lab._job()
        if j.get("currentState") in ("JOB_STATE_CANCELLED", "JOB_STATE_FAILED"):
            break
        time.sleep(10)
    print(f"  job now {j.get('currentState')}")
    st, m = rest("GET", f"{lab.DF}/{jid}/metrics")
    sums = {x["name"]["name"]: x.get("scalar") for x in m.get("metrics", []) if x["name"]["name"].startswith("Total")}
    print(f"  job metrics: TotalVcpuTime {sums.get('TotalVcpuTime')} s, TotalMemoryUsage {sums.get('TotalMemoryUsage')}"
          f" MB-s, TotalPdUsage {sums.get('TotalPdUsage')} GB-s")


def cleanup():
    lab.teardown()
    lab.listing()


if __name__ == "__main__":
    globals()[sys.argv[1]]()
