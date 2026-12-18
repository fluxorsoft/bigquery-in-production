"""Chapter 22: Northlight's dock status stream on Dataflow, written with Apache Beam in Python.

Pub/Sub (one JSON message per dock reading; event time = Pub/Sub publish time, see below)
  -> parse, add the dock's zone (a small lookup passed in with the pipeline)
  -> BigQuery `dock_status_zoned` through the Storage Write API (at-least-once, the default stream)
  -> 1-minute fixed windows per zone: readings, average bikes, readings of an empty dock
  -> BigQuery `zone_minute` through the Storage Write API

Launched by dataflow_lab.py (step `launch`) with the job's options; runs on Dataflow, not on your machine.
"""
import json

import apache_beam as beam
from apache_beam.io.gcp.bigquery import WriteToBigQuery
from apache_beam.transforms import window
from apache_beam.utils.timestamp import Timestamp

ZONED_SCHEMA = ("dock_id:INTEGER,zone_id:STRING,zone_name:STRING,ts:TIMESTAMP,bikes_available:INTEGER,"
                "ebikes_available:INTEGER,empty_docks:INTEGER,status:STRING,published_at:TIMESTAMP,"
                "processed_at:TIMESTAMP")
MINUTE_SCHEMA = ("window_start:TIMESTAMP,window_end:TIMESTAMP,zone_id:STRING,zone_name:STRING,readings:INTEGER,"
                 "avg_bikes:FLOAT,empty_readings:INTEGER,emitted_at:TIMESTAMP")


# TIMESTAMP values for the Storage Write API sink must be Beam Timestamps (it builds typed Beam Rows from the dicts)

def _ts(value) -> Timestamp:
    if value is None:
        return None
    if isinstance(value, str):
        return Timestamp.from_rfc3339(value)
    if hasattr(value, "to_utc_datetime"):        # already a Beam Timestamp
        return value
    return Timestamp.of(value.timestamp())          # a datetime (Pub/Sub's publish time on Dataflow)


class AddZone(beam.DoFn):
    def __init__(self, zones):
        self.zones = zones            # {dock_id: [zone_id, zone_name]}

    def process(self, msg):
        e = json.loads(msg.data.decode())
        z = self.zones.get(str(e["dock_id"]), ["z-??", "unknown"])
        yield {**e, "ts": _ts(e["ts"]), "zone_id": z[0], "zone_name": z[1],
               "published_at": _ts(msg.publish_time), "processed_at": Timestamp.now()}


class ZoneMinute(beam.DoFn):
    def process(self, kv, win=beam.DoFn.WindowParam):
        (zone_id, zone_name), (n, bikes, empty) = kv
        yield {"window_start": win.start, "window_end": win.end, "zone_id": zone_id, "zone_name": zone_name,
               "readings": n, "avg_bikes": round(bikes / n, 2), "empty_readings": empty, "emitted_at": Timestamp.now()}


class SumReadings(beam.CombineFn):
    def create_accumulator(self):
        return 0, 0, 0

    def add_input(self, acc, row):
        return acc[0] + 1, acc[1] + row["bikes_available"], acc[2] + (1 if row["bikes_available"] == 0 else 0)

    def merge_accumulators(self, accs):
        return tuple(sum(x) for x in zip(*accs))

    def extract_output(self, acc):
        return acc


def build(p, subscription, zoned_table, minute_table, zones):
    zoned = (p
             # No timestamp_attribute: with one, Dataflow creates a second, tracking subscription on the topic, which
             # needs the right to create subscriptions in the project (see docs/lab-notes.md, chapter 22)
             | "Read dock status" >> beam.io.ReadFromPubSub(subscription=subscription, with_attributes=True)
             | "Add zone" >> beam.ParDo(AddZone(zones)))
    (zoned
     | "Write zoned rows" >> WriteToBigQuery(zoned_table, schema=ZONED_SCHEMA,
                                             method=WriteToBigQuery.Method.STORAGE_WRITE_API,
                                             use_at_least_once=True,
                                             create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                                             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND))
    (zoned
     | "1-minute windows" >> beam.WindowInto(window.FixedWindows(60))
     | "Key by zone" >> beam.Map(lambda r: ((r["zone_id"], r["zone_name"]), r))
     | "Sum per zone" >> beam.CombinePerKey(SumReadings())
     | "Format" >> beam.ParDo(ZoneMinute())
     | "Write zone minutes" >> WriteToBigQuery(minute_table, schema=MINUTE_SCHEMA,
                                               method=WriteToBigQuery.Method.STORAGE_WRITE_API,
                                               use_at_least_once=True,
                                               create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                                               write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND))
