import requests
import json
from datetime import datetime
from pathlib import Path

RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

# --- Source 1: Products from FakeStoreAPI ---
resp = requests.get("https://fakestoreapi.com/products")
products = resp.json()

with open(RAW_DIR / "products.json", "w") as f:
    json.dump(products, f, indent=2)

print(f"Saved {len(products)} products")

# --- Source 2: Exchange rates ---
resp = requests.get("https://open.er-api.com/v6/latest/USD")
rates = resp.json()

with open(RAW_DIR / "exchange_rates.json", "w") as f:
    json.dump({
        "fetched_at": datetime.utcnow().isoformat() + "Z",
        "base": "INR",
        "rates": rates["rates"]
    }, f, indent=2)

print("Saved exchange rates")