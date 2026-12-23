import requests
from bs4 import BeautifulSoup

url = "https://www.rekrute.com/offres.html?s=1&p=1&o=1&query=data&keyword=data"

headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

response = requests.get(url, headers=headers, timeout=20)
response.raise_for_status()

soup = BeautifulSoup(response.text, "html.parser")
offers = soup.find_all("li", class_="post-id")

for offer in offers:
    link = offer.find("a", class_="titreJob")
    print({
        "job_id": offer.get("id"),
        "title": link.get_text(strip=True) if link else None,
        "url": link.get("href") if link else None
    })
