import logging
from contextlib import contextmanager

import pymysql
import pandas as pd

from config import DB_HOST, DB_USER, DB_PASSWORD, DB_NAME

logger = logging.getLogger(__name__)

# Only select the columns the pipeline actually needs — cheaper I/O, and avoids
# silently ingesting columns (e.g., PII) nobody asked for.
ORDER_COLUMNS = "order_id, customer_id, amount, created_at, status"
CUSTOMER_COLUMNS = "customer_id, name, region, signup_date"


@contextmanager
def get_connection():
    conn = pymysql.connect(host=DB_HOST, user=DB_USER, password=DB_PASSWORD, database=DB_NAME)
    try:
        yield conn
    finally:
        # guaranteed to close even if the query raises
        conn.close()


def extract_orders(start_date, end_date):
    """
    Extract orders for a date range using a parameterized, index-friendly range query.
    Range comparisons on created_at can use a B-tree index; LIKE 'date%' on a datetime
    column generally cannot.
    """
    query = f"""
        SELECT {ORDER_COLUMNS}
        FROM orders
        WHERE created_at >= %s AND created_at < %s
    """
    with get_connection() as conn:
        df = pd.read_sql(query, conn, params=[start_date, end_date])
    logger.info("Extracted %d order rows for [%s, %s)", len(df), start_date, end_date)
    return df


def extract_customers():
    """
    NOTE: in a real system, prefer CDC (Debezium/DMS streaming the binlog) over a full
    table re-read on every run — this avoids load on the production DB and captures
    updates/deletes. Kept as a simple full read here for illustration.
    """
    query = f"SELECT {CUSTOMER_COLUMNS} FROM customers"
    with get_connection() as conn:
        df = pd.read_sql(query, conn)
    logger.info("Extracted %d customer rows", len(df))
    return df


def extract_orders_for_backfill(start_date, end_date):
    """
    Backfill uses the same indexed range filter pushed down to MySQL — never pull the
    full table and filter in pandas.
    """
    return extract_orders(start_date, end_date)
