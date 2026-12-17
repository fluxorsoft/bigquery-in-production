"""Settings every lab reads from the environment (scripts/lib.sh loads them from .env)."""
import os

PROJECT = os.environ.get("BQP_PROJECT", "your-project-id")
BQ_LOCATION = os.environ.get("BQP_BQ_LOCATION", "EU")          # every BigQuery dataset of the book
REGION = os.environ.get("BQP_REGION", "europe-west4")          # buckets and single-region services
BUCKET = os.environ.get("BQP_BUCKET", f"{PROJECT}-northlight-raw")
BILLING_ACCOUNT = os.environ.get("BQP_BILLING_ACCOUNT", "")

# Northlight's datasets (see docs/design.md)
LANDING = "northlight_landing"   # files and streams as they arrive
CORE = "northlight"              # modelled tables, the real history included
MARTS = "northlight_marts"       # built by the ELT chapters
LABELS = {"book": "bigquery-in-production", "app": "northlight"}

PUBLIC_HISTORY = "bigquery-public-data.london_bicycles"
