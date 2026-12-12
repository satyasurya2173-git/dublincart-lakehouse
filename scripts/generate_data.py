"""Generate synthetic raw data for DublinCart, a fictional Dublin online grocery.

Raw landing zone (what source systems would drop into cloud storage):
  data/landing/customers.csv    customer master data, includes personal data (email, phone)
  data/landing/products.csv     product catalogue
  data/landing/orders/*.jsonl   one JSON order per line, items nested inside each order
Deliberate mess: re-sent orders (duplicates with newer status), zero quantities,
unknown SKUs, inconsistent area codes ("d02", "Dublin 2", "D2").
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"
rng = np.random.default_rng(11)

N_CUSTOMERS, N_PRODUCTS, N_ORDERS = 20_000, 400, 200_000
AREAS = [f"D{n:02d}" for n in range(1, 25)] + ["D6W"]
CATEGORIES = {"Fruit & Veg": (0.5, 4), "Dairy": (1, 6), "Bakery": (1, 5), "Meat & Fish": (4, 18),
              "Pantry": (1, 8), "Drinks": (1, 12), "Household": (2, 15), "Frozen": (2, 9)}


def messy_area(code):
    r = rng.random()
    if r < 0.08:
        return code.lower()
    if r < 0.14:
        return "Dublin " + code[1:].lstrip("0")
    if r < 0.18:
        return "D" + code[1:].lstrip("0")
    return code


def main():
    (LANDING / "orders").mkdir(parents=True, exist_ok=True)

    cust = pd.DataFrame({
        "customer_id": [f"CUS{i:06d}" for i in range(1, N_CUSTOMERS + 1)],
        "first_name": rng.choice(["Aoife", "Sean", "Niamh", "Conor", "Saoirse", "Liam", "Ciara",
                                  "Oisin", "Priya", "Tomasz", "Ana", "Wei"], N_CUSTOMERS),
        "signup_date": pd.to_datetime("2023-01-01")
                       + pd.to_timedelta(rng.integers(0, 900, N_CUSTOMERS), unit="D"),
        "home_area": [messy_area(a) for a in rng.choice(AREAS, N_CUSTOMERS)],
    })
    cust["email"] = cust["first_name"].str.lower() + "." + cust["customer_id"].str[-6:] + "@example.com"
    cust["phone"] = ["+353 8" + "".join(map(str, rng.integers(0, 10, 8))) for _ in range(N_CUSTOMERS)]
    cust.to_csv(LANDING / "customers.csv", index=False)

    cats = rng.choice(list(CATEGORIES), N_PRODUCTS)
    prod = pd.DataFrame({
        "sku": [f"SKU{i:05d}" for i in range(1, N_PRODUCTS + 1)],
        "product_name": [f"{c} item {i}" for i, c in enumerate(cats, start=1)],
        "category": cats,
        "list_price": [round(rng.uniform(*CATEGORIES[c]), 2) for c in cats],
    })
    prod.to_csv(LANDING / "products.csv", index=False)

    prices = dict(zip(prod["sku"], prod["list_price"]))
    skus = prod["sku"].to_numpy()
    popularity = rng.dirichlet(np.full(N_PRODUCTS, 0.4))          # a few best-sellers
    start = pd.Timestamp("2025-01-01")
    lines_per_file = 50_000
    buf, file_no = [], 1
    for i in range(1, N_ORDERS + 1):
        cid = f"CUS{rng.integers(1, N_CUSTOMERS + 1):06d}"
        ts = start + pd.Timedelta(minutes=int(rng.integers(0, 700 * 24 * 60)))
        n_items = int(rng.integers(1, 12))
        items = []
        for sku in rng.choice(skus, n_items, replace=False, p=popularity):
            qty = int(rng.integers(1, 5))
            if rng.random() < 0.003:
                qty = 0                                           # bad line
            if rng.random() < 0.002:
                sku = "SKU99999"                                  # unknown product
            items.append({"sku": str(sku), "qty": qty, "unit_price": prices.get(str(sku), 1.0)})
        order = {"order_id": f"ORD{i:07d}", "customer_id": cid,
                 "order_ts": ts.isoformat(), "delivery_area": messy_area(str(rng.choice(AREAS))),
                 "status": "DELIVERED" if rng.random() > 0.04 else "CANCELLED",
                 "items": items,
                 "payment": {"method": str(rng.choice(["card", "card", "wallet", "voucher"])),
                             "amount": round(sum(x["qty"] * x["unit_price"] for x in items), 2)}}
        buf.append(json.dumps(order))
        if rng.random() < 0.01:                                   # re-sent with a later status
            resent = dict(order, status="REFUNDED", order_ts=(ts + pd.Timedelta(days=2)).isoformat())
            buf.append(json.dumps(resent))
        if len(buf) >= lines_per_file:
            (LANDING / "orders" / f"orders_{file_no:03d}.jsonl").write_text("\n".join(buf) + "\n")
            buf, file_no = [], file_no + 1
    if buf:
        (LANDING / "orders" / f"orders_{file_no:03d}.jsonl").write_text("\n".join(buf) + "\n")
    print(f"Landing zone ready: {N_CUSTOMERS:,} customers, {N_PRODUCTS} products, "
          f"{N_ORDERS:,} orders in {file_no} files")


if __name__ == "__main__":
    main()
