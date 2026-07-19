from extract import extract_orders, extract_customers
from transform import run_transform
from validate import validate_output


def main(date):
    orders = extract_orders(date)
    customers = extract_customers()
    result = run_transform(orders, customers, date)
    validate_output(result)
    print("Pipeline finished")


if __name__ == "__main__":
    main("2026-07-19")
