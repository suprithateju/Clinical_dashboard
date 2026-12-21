import csv
import random
from datetime import datetime, timedelta

categories = ['Electronics', 'Clothing', 'Home', 'Books', 'Beauty']
payments = ['Credit_Card', 'Debit_Card', 'UPI', 'PayPal']
statuses = ['Completed', 'Completed', 'Completed', 'Cancelled', 'Refunded']

start_date = datetime(2025, 1, 1)

with open('ecommerce_orders.csv', 'w', newline='', encoding='utf-8') as f:
    writer = csv.writer(f)
    writer.writerow(['order_id', 'customer_id', 'category', 'amount', 'payment_type', 'status', 'order_date'])
    for i in range(1, 10001):
        c_id = f"CUST{random.randint(100, 999)}"
        cat = random.choice(categories)
        amt = round(random.uniform(10.0, 500.0), 2)
        # Introduce a few dirty rows for Pig to clean
        if i % 100 == 0:
            amt = -10.0  # Invalid negative amount
        pay = random.choice(payments)
        stat = random.choice(statuses)
        date = (start_date + timedelta(days=random.randint(0, 300))).strftime('%Y-%m-%d')
        writer.writerow([f"ORD{i}", c_id, cat, amt, pay, stat, date])

print("Generated ecommerce_orders.csv with 10,000 rows successfully.")

