import argparse
import logging
import sys
import uuid
from datetime import datetime, timedelta

from extract import extract_orders, extract_customers
from transform import run_transform, write_daily_partition
from validate import validate_output, ValidationError
from config import AGG_OUTPUT_PATH

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s run_id=%(run_id)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def run_for_date(date_str, run_id):
    """Runs the pipeline for a single date. Raises on failure — no silent partial success."""
    log_extra = {"run_id": run_id}
    logger.info("Starting pipeline for %s", date_str, extra=log_extra)

    start = datetime.strptime(date_str, "%Y-%m-%d")
    end = start + timedelta(days=1)

    orders = extract_orders(start, end)
    customers = extract_customers()

    agg = run_transform(orders, customers, date_str)

    # Validation gate — blocks a bad run from ever reaching the published table.
    validate_output(agg)

    write_daily_partition(agg, date_str, AGG_OUTPUT_PATH)
    logger.info("Pipeline succeeded for %s", date_str, extra=log_extra)


def main():
    parser = argparse.ArgumentParser(description="Daily revenue pipeline")
    parser.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--end-date", required=False, help="YYYY-MM-DD (inclusive, for backfills)")
    args = parser.parse_args()

    run_id = str(uuid.uuid4())  # ties every log line in this run together for traceability

    start = datetime.strptime(args.start_date, "%Y-%m-%d")
    end = datetime.strptime(args.end_date, "%Y-%m-%d") if args.end_date else start

    date = start
    while date <= end:
        date_str = date.strftime("%Y-%m-%d")
        try:
            run_for_date(date_str, run_id)
        except ValidationError as e:
            logger.error("Validation failed for %s: %s", date_str, e, extra={"run_id": run_id})
            sys.exit(1)  # fail loudly — don't let a bad day silently continue
        except Exception:
            logger.exception("Pipeline crashed for %s", date_str, extra={"run_id": run_id})
            sys.exit(1)
        date += timedelta(days=1)


if __name__ == "__main__":
    main()
