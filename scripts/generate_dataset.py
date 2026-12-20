#!/usr/bin/env python3
"""Synthetic E-Commerce Dataset Generator.

Generates 6 relationally consistent CSV datasets suitable for Hadoop HDFS,
Java MapReduce, Apache Hive, Apache HBase, and Apache Cassandra:
  - customers.csv
  - products.csv
  - orders.csv
  - order_items.csv
  - payments.csv
  - reviews.csv

Default sizing produces ~260,000+ total records across all tables
(50,000 orders, ~125,000 order_items, 50,000 payments, ~30,000 reviews,
10,000 customers, 1,000 products). Pass --orders 500000 to scale beyond 1M+.
"""

from __future__ import annotations

import argparse
import csv
import math
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from faker import Faker

# Deterministic seed for reproducible analytics and tests
DEFAULT_SEED = 42

CITIES_BY_COUNTRY = {
    "India": [
        ("Mumbai", "Maharashtra"),
        ("Delhi", "Delhi"),
        ("Bengaluru", "Karnataka"),
        ("Hyderabad", "Telangana"),
        ("Chennai", "Tamil Nadu"),
        ("Pune", "Maharashtra"),
        ("Kolkata", "West Bengal"),
        ("Ahmedabad", "Gujarat"),
        ("Jaipur", "Rajasthan"),
    ],
    "United States": [
        ("New York", "NY"),
        ("San Francisco", "CA"),
        ("Chicago", "IL"),
        ("Austin", "TX"),
        ("Seattle", "WA"),
        ("Boston", "MA"),
    ],
    "United Kingdom": [
        ("London", "England"),
        ("Manchester", "England"),
        ("Birmingham", "England"),
    ],
    "Germany": [
        ("Berlin", "Berlin"),
        ("Munich", "Bavaria"),
        ("Hamburg", "Hamburg"),
    ],
    "Singapore": [
        ("Singapore", "Central"),
    ],
    "Canada": [
        ("Toronto", "ON"),
        ("Vancouver", "BC"),
    ],
}

COUNTRY_WEIGHTS = {
    "India": 0.42,
    "United States": 0.24,
    "United Kingdom": 0.12,
    "Germany": 0.08,
    "Singapore": 0.06,
    "Canada": 0.08,
}

PRODUCT_CATALOG = {
    "Electronics": {
        "sub_categories": ["Smartphones", "Laptops", "Headphones", "Tablets", "Smartwatches"],
        "nouns": ["Pro Phone", "Ultrabook", "Noise-Canceling Headset", "OLED Tablet", "Fitness Watch", "Wireless Earbuds", "4K Monitor", "Mechanical Keyboard"],
        "price_range": (29.0, 1499.0),
    },
    "Fashion": {
        "sub_categories": ["Men Apparel", "Women Apparel", "Footwear", "Accessories"],
        "nouns": ["Denim Jacket", "Running Shoes", "Cotton Kurta", "Leather Tote", "Wool Sweater", "Polo Shirt", "Sneakers", "Sunglasses"],
        "price_range": (15.0, 220.0),
    },
    "Home & Kitchen": {
        "sub_categories": ["Appliances", "Cookware", "Decor", "Furniture"],
        "nouns": ["Air Fryer", "Espresso Maker", "Cast Iron Skillet", "Ceramic Lamp", "Ergonomic Chair", "Blender", "Knife Set", "Vacuum Cleaner"],
        "price_range": (18.0, 480.0),
    },
    "Books": {
        "sub_categories": ["Fiction", "Data & Tech", "Business", "Self-Help"],
        "nouns": ["Data Systems Guide", "Distributed SQL Handbook", "Modern Economics", "Cloud Patterns", "Mystery Novel", "Design Thinking", "Algorithms Workbook"],
        "price_range": (8.0, 65.0),
    },
    "Beauty & Personal Care": {
        "sub_categories": ["Skincare", "Haircare", "Fragrance", "Grooming"],
        "nouns": ["Vitamin C Serum", "Hydrating Moisturizer", "Herbal Shampoo", "Eau de Parfum", "Trim Kit", "Sunscreen SPF 50"],
        "price_range": (10.0, 130.0),
    },
    "Sports & Outdoors": {
        "sub_categories": ["Fitness", "Cycling", "Camping", "Team Sports"],
        "nouns": ["Yoga Mat", "Dumbbell Set", "Carbon Helmet", "Hiking Backpack", "Camping Tent", "Football", "Resistance Bands"],
        "price_range": (12.0, 390.0),
    },
    "Toys & Games": {
        "sub_categories": ["Board Games", "Building Sets", "STEM Kits", "Action Figures"],
        "nouns": ["Strategy Board Game", "Robotics Kit", "Brick Castle", "Puzzle 1000pc", "Drone Mini", "Card Deck Pro"],
        "price_range": (9.0, 160.0),
    },
}

BRANDS = [
    "Apex", "Nova", "Aura", "Vertex", "Zenith", "Orbit", "Lumina", "Stride",
    "Vanguard", "Pulse", "Terra", "Solstice", "Kinetix", "Crest", "Meridian", "Echo",
]

ADJECTIVES = ["Prime", "Ultra", "Classic", "Lite", "Max", "Essential", "Edition", "Studio", "Smart", "Air"]

PAYMENT_METHODS = ["Credit Card", "Debit Card", "UPI", "Net Banking", "Digital Wallet", "Cash on Delivery"]
PAYMENT_WEIGHTS = [0.28, 0.20, 0.24, 0.10, 0.12, 0.06]

ORDER_STATUSES = ["Completed", "Shipped", "Processing", "Pending", "Cancelled", "Returned"]
ORDER_STATUS_WEIGHTS = [0.70, 0.08, 0.05, 0.05, 0.08, 0.04]

LOYALTY_TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
LOYALTY_WEIGHTS = [0.45, 0.30, 0.18, 0.07]

REVIEW_TITLES_POS = ["Excellent quality", "Worth every penny", "Super fast delivery", "Highly recommend", "Exceeded expectations"]
REVIEW_TITLES_NEU = ["Good for the price", "Works as expected", "Decent product", "Average experience"]
REVIEW_TITLES_NEG = ["Disappointed", "Quality could be better", "Not what I expected", "Delayed and damaged"]

REVIEW_COMMENTS_POS = [
    "Build quality feels premium and packaging was secure.",
    "Exactly as described in the listing. Will buy again.",
    "Great performance right out of the box.",
    "Fantastic value and smooth checkout experience.",
]
REVIEW_COMMENTS_NEU = [
    "Does the job fine, nothing extraordinary.",
    "Good overall though minor improvements could help.",
    "Arrived on time and matches basic expectations.",
]
REVIEW_COMMENTS_NEG = [
    "Stopped working properly after a few days.",
    "Material feels flimsier than shown in photos.",
    "Sizing and finish were inconsistent.",
]


def _pick_country_city_arrays(rng: np.random.Generator, count: int):
    countries = list(COUNTRY_WEIGHTS.keys())
    probs = np.array([COUNTRY_WEIGHTS[c] for c in countries], dtype=float)
    probs /= probs.sum()
    chosen_countries = rng.choice(countries, size=count, p=probs)

    cities = np.empty(count, dtype=object)
    states = np.empty(count, dtype=object)
    for c in countries:
        mask = chosen_countries == c
        n = int(mask.sum())
        if n == 0:
            continue
        options = CITIES_BY_COUNTRY[c]
        idxs = rng.integers(0, len(options), size=n)
        cities[mask] = [options[i][0] for i in idxs]
        states[mask] = [options[i][1] for i in idxs]
    return chosen_countries, cities, states


def generate_customers(output_path: Path, num_customers: int, rng: np.random.Generator, fake: Faker):
    print(f"Generating {num_customers:,} customers -> {output_path.name}")
    # Build fast reusable name pools so 100k+ customers generate quickly
    first_pool = [fake.first_name() for _ in range(1500)]
    last_pool = [fake.last_name() for _ in range(1500)]
    domains = ["gmail.com", "outlook.com", "yahoo.com", "proton.me", "example.com"]

    countries, cities, states = _pick_country_city_arrays(rng, num_customers)
    tiers = rng.choice(LOYALTY_TIERS, size=num_customers, p=LOYALTY_WEIGHTS)
    first_idxs = rng.integers(0, len(first_pool), size=num_customers)
    last_idxs = rng.integers(0, len(last_pool), size=num_customers)
    domain_idxs = rng.integers(0, len(domains), size=num_customers)
    start_date = datetime(2021, 1, 1)
    signup_offsets = rng.integers(0, 365 * 4, size=num_customers)

    cust_cities = np.empty(num_customers, dtype=object)
    cust_countries = np.empty(num_customers, dtype=object)

    with output_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "customer_id", "first_name", "last_name", "full_name", "email",
            "phone", "city", "state", "country", "signup_date", "loyalty_tier",
        ])
        for i in range(num_customers):
            cid = f"CUST{i + 1:06d}"
            fn = first_pool[first_idxs[i]]
            ln = last_pool[last_idxs[i]]
            full = f"{fn} {ln}"
            email = f"{fn.lower()}.{ln.lower()}{i + 1}@{domains[domain_idxs[i]]}"
            phone = f"+91-{9000000000 + i}" if countries[i] == "India" else f"+1-555-{1000000 + (i % 8999999):07d}"
            sdate = (start_date + timedelta(days=int(signup_offsets[i]))).strftime("%Y-%m-%d")
            cust_cities[i] = cities[i]
            cust_countries[i] = countries[i]
            writer.writerow([cid, fn, ln, full, email, phone, cities[i], states[i], countries[i], sdate, tiers[i]])

    return cust_cities, cust_countries


def generate_products(output_path: Path, num_products: int, rng: np.random.Generator):
    print(f"Generating {num_products:,} products -> {output_path.name}")
    categories = list(PRODUCT_CATALOG.keys())
    cat_weights = np.array([0.22, 0.20, 0.17, 0.10, 0.11, 0.11, 0.09])
    cat_weights /= cat_weights.sum()

    prod_ids = []
    prod_cats = []
    prod_names = []
    prod_prices = np.zeros(num_products, dtype=float)
    start_date = datetime(2020, 6, 1)

    with output_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "product_id", "product_name", "category", "sub_category", "brand",
            "unit_price", "cost_price", "stock_qty", "rating_avg", "created_date",
        ])
        for i in range(num_products):
            pid = f"PROD{i + 1:05d}"
            cat = str(rng.choice(categories, p=cat_weights))
            spec = PRODUCT_CATALOG[cat]
            sub = str(rng.choice(spec["sub_categories"]))
            brand = str(rng.choice(BRANDS))
            noun = str(rng.choice(spec["nouns"]))
            adj = str(rng.choice(ADJECTIVES))
            name = f"{brand} {noun} {adj} #{i + 1}"
            low, high = spec["price_range"]
            price = round(float(rng.uniform(low, high)), 2)
            cost = round(price * float(rng.uniform(0.45, 0.72)), 2)
            stock = int(rng.integers(20, 1200))
            rating = round(float(np.clip(rng.normal(4.1, 0.55), 1.8, 5.0)), 1)
            cdate = (start_date + timedelta(days=int(rng.integers(0, 900)))).strftime("%Y-%m-%d")

            prod_ids.append(pid)
            prod_cats.append(cat)
            prod_names.append(name)
            prod_prices[i] = price
            writer.writerow([pid, name, cat, sub, brand, f"{price:.2f}", f"{cost:.2f}", stock, f"{rating:.1f}", cdate])

    return prod_ids, prod_cats, prod_names, prod_prices


def _build_seasonal_order_dates(rng: np.random.Generator, num_orders: int):
    """Generate order timestamps from 2023-01-01 to 2026-11-30 with growth & Q4 seasonality."""
    start = datetime(2023, 1, 1)
    end = datetime(2026, 11, 30)
    total_days = (end - start).days + 1
    days = np.arange(total_days)
    weights = np.zeros(total_days, dtype=float)
    for d in days:
        dt = start + timedelta(days=int(d))
        # Modest YoY growth + festive Q4 spike (Oct-Dec) + mid-year bump (Jul)
        growth = 1.0 + 0.18 * (dt.year - 2023)
        seasonal = 1.0 + 0.45 * (dt.month in (10, 11, 12)) + 0.15 * (dt.month == 7)
        weekend = 1.15 if dt.weekday() >= 5 else 1.0
        weights[d] = growth * seasonal * weekend
    weights /= weights.sum()

    chosen_days = rng.choice(days, size=num_orders, p=weights)
    chosen_seconds = rng.integers(0, 86400, size=num_orders)
    return start, chosen_days, chosen_seconds


def generate_orders_items_payments_reviews(
    raw_dir: Path,
    num_orders: int,
    num_customers: int,
    cust_cities,
    cust_countries,
    prod_ids,
    prod_cats,
    prod_names,
    prod_prices,
    rng: np.random.Generator,
):
    orders_path = raw_dir / "orders.csv"
    items_path = raw_dir / "order_items.csv"
    payments_path = raw_dir / "payments.csv"
    reviews_path = raw_dir / "reviews.csv"

    print(f"Generating {num_orders:,} orders + items + payments + reviews...")

    # Zipf-like customer propensity so we have realistic VIP & repeat customers
    cust_weights = 1.0 / np.power(np.arange(1, num_customers + 1, dtype=float), 0.55)
    cust_weights /= cust_weights.sum()
    cust_indices = rng.choice(num_customers, size=num_orders, p=cust_weights)

    # Product popularity weights (Pareto/Zipf skewed so top products clearly stand out)
    num_products = len(prod_ids)
    prod_weights = 1.0 / np.power(np.arange(1, num_products + 1, dtype=float), 0.65)
    prod_weights /= prod_weights.sum()

    start_dt, chosen_days, chosen_seconds = _build_seasonal_order_dates(rng, num_orders)
    statuses = rng.choice(ORDER_STATUSES, size=num_orders, p=ORDER_STATUS_WEIGHTS)
    pay_methods = rng.choice(PAYMENT_METHODS, size=num_orders, p=PAYMENT_WEIGHTS)
    items_per_order = rng.choice([1, 2, 3, 4], size=num_orders, p=[0.25, 0.35, 0.25, 0.15])

    total_items = int(items_per_order.sum())
    all_prod_idxs = rng.choice(num_products, size=total_items, p=prod_weights)
    all_qtys = rng.choice([1, 2, 3, 4, 5], size=total_items, p=[0.52, 0.26, 0.12, 0.06, 0.04])

    item_cursor = 0
    order_item_counter = 0
    review_counter = 0

    with (
        orders_path.open("w", newline="", encoding="utf-8") as fo,
        items_path.open("w", newline="", encoding="utf-8") as fi,
        payments_path.open("w", newline="", encoding="utf-8") as fp,
        reviews_path.open("w", newline="", encoding="utf-8") as fr,
    ):
        wo = csv.writer(fo)
        wi = csv.writer(fi)
        wp = csv.writer(fp)
        wr = csv.writer(fr)

        wo.writerow([
            "order_id", "customer_id", "order_date", "order_timestamp", "city", "country",
            "order_status", "total_amount", "item_count", "payment_method", "payment_status",
        ])
        wi.writerow([
            "order_item_id", "order_id", "product_id", "category", "product_name",
            "quantity", "unit_price", "line_total", "order_date",
        ])
        wp.writerow([
            "payment_id", "order_id", "customer_id", "payment_date", "payment_method",
            "payment_status", "amount", "transaction_ref",
        ])
        wr.writerow([
            "review_id", "order_id", "product_id", "customer_id", "rating",
            "review_title", "review_comment", "review_date", "verified_purchase",
        ])

        for i in range(num_orders):
            oid = f"ORD{i + 1:07d}"
            cidx = int(cust_indices[i])
            cid = f"CUST{cidx + 1:06d}"
            city = cust_cities[cidx]
            country = cust_countries[cidx]
            status = str(statuses[i])
            pmethod = str(pay_methods[i])

            dt = start_dt + timedelta(days=int(chosen_days[i]), seconds=int(chosen_seconds[i]))
            odate = dt.strftime("%Y-%m-%d")
            ots = dt.strftime("%Y-%m-%d %H:%M:%S")

            # Derive coherent payment_status from order_status
            if status in ("Completed", "Shipped", "Processing"):
                pstatus = "Success"
            elif status == "Pending":
                pstatus = "Pending" if rng.random() < 0.7 else "Failed"
            elif status == "Cancelled":
                pstatus = "Refunded" if rng.random() < 0.5 else "Failed"
            else:  # Returned
                pstatus = "Refunded"

            n_items = int(items_per_order[i])
            order_total = 0.0
            total_qty = 0
            first_pid = None

            for j in range(n_items):
                pidx = int(all_prod_idxs[item_cursor])
                qty = int(all_qtys[item_cursor])
                item_cursor += 1
                order_item_counter += 1

                pid = prod_ids[pidx]
                cat = prod_cats[pidx]
                pname = prod_names[pidx]
                price = float(prod_prices[pidx])
                line_total = round(price * qty, 2)
                order_total += line_total
                total_qty += qty
                if j == 0:
                    first_pid = pid

                wi.writerow([
                    f"ITEM{order_item_counter:08d}", oid, pid, cat, pname,
                    qty, f"{price:.2f}", f"{line_total:.2f}", odate,
                ])

            order_total = round(order_total, 2)
            wo.writerow([
                oid, cid, odate, ots, city, country, status,
                f"{order_total:.2f}", total_qty, pmethod, pstatus,
            ])

            pid_pay = f"PAY{i + 1:07d}"
            tx_ref = f"TXN-{dt.strftime('%Y%m%d')}-{i + 1:07d}"
            wp.writerow([pid_pay, oid, cid, odate, pmethod, pstatus, f"{order_total:.2f}", tx_ref])

            # ~85% of Completed orders receive a verified review for an item
            if status == "Completed" and first_pid is not None and rng.random() < 0.85:
                review_counter += 1
                rating = int(rng.choice([5, 4, 3, 2, 1], p=[0.46, 0.28, 0.14, 0.07, 0.05]))
                if rating >= 4:
                    title = str(rng.choice(REVIEW_TITLES_POS))
                    comment = str(rng.choice(REVIEW_COMMENTS_POS))
                elif rating == 3:
                    title = str(rng.choice(REVIEW_TITLES_NEU))
                    comment = str(rng.choice(REVIEW_COMMENTS_NEU))
                else:
                    title = str(rng.choice(REVIEW_TITLES_NEG))
                    comment = str(rng.choice(REVIEW_COMMENTS_NEG))
                rdate = (dt + timedelta(days=int(rng.integers(2, 21)))).strftime("%Y-%m-%d")
                wr.writerow([
                    f"REV{review_counter:07d}", oid, first_pid, cid, rating,
                    title, comment, rdate, "true",
                ])

    return order_item_counter, review_counter


def parse_args():
    parser = argparse.ArgumentParser(description="Generate synthetic e-commerce datasets.")
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"), help="Directory to write CSV files.")
    parser.add_argument("--customers", type=int, default=10_000, help="Number of customers (default: 10,000).")
    parser.add_argument("--products", type=int, default=1_000, help="Number of products (default: 1,000).")
    parser.add_argument("--orders", type=int, default=50_000, help="Number of orders (default: 50,000; ~260K+ total rows).")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Random seed for reproducibility.")
    return parser.parse_args()


def main():
    args = parse_args()
    t0 = time.time()
    raw_dir: Path = args.output_dir
    raw_dir.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(args.seed)
    fake = Faker()
    Faker.seed(args.seed)

    cust_cities, cust_countries = generate_customers(raw_dir / "customers.csv", args.customers, rng, fake)
    prod_ids, prod_cats, prod_names, prod_prices = generate_products(raw_dir / "products.csv", args.products, rng)
    n_items, n_reviews = generate_orders_items_payments_reviews(
        raw_dir, args.orders, args.customers, cust_cities, cust_countries,
        prod_ids, prod_cats, prod_names, prod_prices, rng,
    )

    total_rows = args.customers + args.products + args.orders + n_items + args.orders + n_reviews
    elapsed = time.time() - t0
    print("\n=== Dataset Generation Complete ===")
    print(f"customers.csv   : {args.customers:>10,} rows")
    print(f"products.csv    : {args.products:>10,} rows")
    print(f"orders.csv      : {args.orders:>10,} rows")
    print(f"order_items.csv : {n_items:>10,} rows")
    print(f"payments.csv    : {args.orders:>10,} rows")
    print(f"reviews.csv     : {n_reviews:>10,} rows")
    print(f"TOTAL RECORDS   : {total_rows:>10,} rows in {elapsed:.2f}s")
    print(f"Output directory: {raw_dir.resolve()}")


if __name__ == "__main__":
    main()
