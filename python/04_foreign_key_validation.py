import pandas as pd
from pathlib import Path

path = Path("datasets")

# Required CSV files read kar rahe hain
customers = pd.read_csv(path / "olist_customers_dataset.csv")
orders = pd.read_csv(path / "olist_orders_dataset.csv")
items = pd.read_csv(path / "olist_order_items_dataset.csv")
products = pd.read_csv(path / "olist_products_dataset.csv")
sellers = pd.read_csv(path / "olist_sellers_dataset.csv")
payments = pd.read_csv(path / "olist_order_payments_dataset.csv")
reviews = pd.read_csv(path / "olist_order_reviews_dataset.csv")

# Foreign key check karne ke liye reusable function
def check_fk(child, parent, column):

    # Parent table mein missing IDs find kar rahe hain
    invalid = ~child[column].isin(parent[column])

    # Invalid records ki count return kar rahe hain
    return invalid.sum()


# Saari important relationships validate kar rahe hain
print("Orders -> Customers:", check_fk(orders, customers, "customer_id"))

print("Items -> Orders:", check_fk(items, orders, "order_id"))

print("Items -> Products:", check_fk(items, products, "product_id"))

print("Items -> Sellers:", check_fk(items, sellers, "seller_id"))

print("Payments -> Orders:", check_fk(payments, orders, "order_id"))

print("Reviews -> Orders:", check_fk(reviews, orders, "order_id"))