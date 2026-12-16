import csv
import os
import time

import requests
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("POLYGON_API_KEY")

BASE_URL = (
    "https://api.massive.com/v3/reference/tickers"
    "?market=stocks&active=true&order=asc&limit=1000&sort=ticker"
)

OUTPUT_DIR = "output"
CSV_FIELDS = [
    "ticker",
    "name",
    "market",
    "locale",
    "primary_exchange",
    "type",
    "active",
    "currency_name",
    "cik",
    "last_updated_utc",
]


def fetch(url):
    """Fetch one page, retrying with a delay if the request fails or the API rate-limits."""
    for _ in range(10):
        try:
            res = requests.get(url + f"&apiKey={API_KEY}")
            res.raise_for_status()
            data = res.json()
        except (requests.exceptions.RequestException, ValueError):
            # transient network/API issue (e.g., 429, connection reset) - wait and retry
            time.sleep(15)
            continue
        if "results" in data:
            return data
        # unexpected payload without results (e.g., rate-limit error) - wait and retry
        time.sleep(15)
    return None


tickers = []
data = fetch(BASE_URL)

while data is not None:
    tickers.extend(data["results"])
    if "next_url" not in data:
        break
    # stay under the request-per-minute limit
    time.sleep(15)
    data = fetch(data["next_url"])

os.makedirs(OUTPUT_DIR, exist_ok=True)
with open(os.path.join(OUTPUT_DIR, "tickers.csv"), "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
    writer.writeheader()
    for t in tickers:
        writer.writerow({k: t.get(k) for k in CSV_FIELDS})

print(f"Total Ticker {len(tickers)}")
