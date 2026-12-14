import requests
import os

from dotenv import load_dotenv

load_dotenv()

url =f"https://api.massive.com/v3/reference/tickers?market=stocks&active=true&order=asc&limit=100&sort=ticker&apiKey={os.getenv("POLYGON_API_KEY")}"

res = requests.get(url)

data=res.json()
print(data.keys())

for ticker in data['results']:
    print(ticker['ticker'],ticker['name'])

print(len(data['results']))