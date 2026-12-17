"""Remove everything the labs keep: Northlight's datasets, the raw-zone bucket, the budget, and any lab scratch
left behind by a failed run. Without --yes it only lists what it would delete."""
import sys

from google.api_core import exceptions

from northlight import clients, config

DELETE = "--yes" in sys.argv
verb = "deleting" if DELETE else "would delete"


def main():
    c = clients.bq()
    for d in c.list_datasets():
        if d.dataset_id.startswith(("northlight", "nl_scratch_")):
            print(f"{verb} dataset {d.dataset_id} (and every table in it)")
            if DELETE:
                c.delete_dataset(d.reference, delete_contents=True, not_found_ok=True)
    g = clients.gcs()
    b = g.lookup_bucket(config.BUCKET)
    if b:
        blobs = list(g.list_blobs(config.BUCKET))
        print(f"{verb} bucket gs://{config.BUCKET} with {len(blobs)} objects")
        if DELETE:
            for i in range(0, len(blobs), 100):
                with g.batch():
                    for bl in blobs[i:i + 100]:
                        bl.delete()
            b.delete()
    from google.cloud import pubsub_v1
    pub, sub = pubsub_v1.PublisherClient(credentials=clients.creds()), pubsub_v1.SubscriberClient(credentials=clients.creds())
    for s in sub.list_subscriptions(project=f"projects/{config.PROJECT}"):
        if s.name.split("/")[-1].startswith("nl-"):
            print(f"{verb} Pub/Sub subscription {s.name.split('/')[-1]}")
            if DELETE:
                sub.delete_subscription(subscription=s.name)
    for t in pub.list_topics(project=f"projects/{config.PROJECT}"):
        if t.name.split("/")[-1].startswith("nl-"):
            print(f"{verb} Pub/Sub topic {t.name.split('/')[-1]}")
            if DELETE:
                pub.delete_topic(topic=t.name)
    from google.cloud import bigquery_datatransfer_v1 as dts
    tc = dts.DataTransferServiceClient(credentials=clients.creds())
    for loc in ("eu", config.REGION):
        for t in tc.list_transfer_configs(parent=f"projects/{config.PROJECT}/locations/{loc}"):
            if t.display_name.startswith("nl-"):
                print(f"{verb} transfer config {t.display_name} ({loc})")
                if DELETE:
                    tc.delete_transfer_config(name=t.name)
    if config.BILLING_ACCOUNT:
        from google.cloud.billing import budgets_v1
        bc = budgets_v1.BudgetServiceClient(credentials=clients.creds())
        for bu in bc.list_budgets(parent=f"billingAccounts/{config.BILLING_ACCOUNT}"):
            if bu.display_name == "northlight-labs":
                print(f"{verb} budget {bu.display_name}")
                if DELETE:
                    bc.delete_budget(name=bu.name)
    print("done" if DELETE else "nothing deleted: run with --yes to delete")


if __name__ == "__main__":
    try:
        main()
    except exceptions.GoogleAPICallError as e:
        print("stopped:", clients.err(e))
        sys.exit(1)
