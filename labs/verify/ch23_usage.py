"""Live check for chapter 23: when does a serverless Spark batch report its approximate usage (DCUs)?

The recorded lab read runtimeInfo.approximateUsage straight after the batch ended and found it empty. This runs the
same batch again with the chapter's own steps (labs/ch23/spark.py: network, setup, batch) and then reads the batch
every 30 s for up to 10 minutes, printing approximateUsage each time, then cleans up with the chapter's cleanup.

Steps (python labs/verify/ch23_usage.py <step>):
  run      network, setup, the batch, then the usage reads
  cleanup  the chapter's cleanup and its listing
Paid, short: one small batch (the chapter's estimate: under USD 0.05).
"""
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ch23"))
import spark as lab  # noqa: E402  the chapter 23 steps

from northlight import clients  # noqa: E402


def run():
    lab.network()
    lab.setup()
    t_end = None
    batch_id = lab._submit(lab.BATCH)
    if batch_id is None:
        print("waiting 180 s for the grants to reach BigQuery, then submitting again", flush=True)
        time.sleep(180)
        batch_id = lab._submit(lab.BATCH + "-2")
    if not batch_id:
        return
    print(f"reading the batch every 30 s for up to 10 minutes, from {time.strftime('%H:%M:%S', time.gmtime())} UTC")
    t0 = time.time()
    while time.time() - t0 < 600:
        st, b = clients.rest("GET", f"{lab.DATAPROC}/{batch_id}")
        usage = b.get("runtimeInfo", {}).get("approximateUsage") if st == 200 else None
        t_end = t_end or b.get("stateTime", "")[11:19]
        print(f"  +{time.time() - t0:4.0f} s: state {b.get('state')}, ended {t_end} UTC, approximateUsage {usage}", flush=True)
        if usage and usage.get("milliDcuSeconds"):
            dcu_h = int(usage["milliDcuSeconds"]) / 1000 / 3600
            print(f"  = {dcu_h:.3f} DCU-hours, {int(usage.get('shuffleStorageGbSeconds', 0)) / 3600:.3f} GB-hours shuffle")
            break
        time.sleep(30)


def cleanup():
    lab.cleanup()


if __name__ == "__main__":
    globals()[sys.argv[1]]()
