import os

# Secrets come from environment variables (injected by CI/CD, Airflow connections,
# or a secrets manager like AWS Secrets Manager) — never hardcoded in source control.
DB_HOST = os.environ["DB_HOST"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_NAME = os.environ["DB_NAME"]

S3_BUCKET = os.environ.get("S3_BUCKET", "s3://my-company-data-lake/orders/")
AGG_OUTPUT_PATH = os.environ.get("AGG_OUTPUT_PATH", "s3://my-company-data-lake/agg/")
