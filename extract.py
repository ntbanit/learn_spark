import pymysql
import pandas as pd
from config import DB_HOST, DB_USER, DB_PASSWORD, DB_NAME


def extract_orders(date):
    conn = pymysql.connect(host=DB_HOST, user=DB_USER, password=DB_PASSWORD, database=DB_NAME)
    query = f"SELECT * FROM orders WHERE created_at LIKE '{date}%'"
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def extract_customers():
    conn = pymysql.connect(host=DB_HOST, user=DB_USER, password=DB_PASSWORD, database=DB_NAME)
    df = pd.read_sql("SELECT * FROM customers", conn)
    conn.close()
    return df


def extract_orders_for_backfill(start_date, end_date):
    # used when we need to recompute a range of days after finding bad data
    conn = pymysql.connect(host=DB_HOST, user=DB_USER, password=DB_PASSWORD, database=DB_NAME)
    query = "SELECT * FROM orders"  # pulls the ENTIRE table regardless of date range
    df = pd.read_sql(query, conn)
    conn.close()
    df = df[(df["created_at"] >= start_date) & (df["created_at"] <= end_date)]
    return df
