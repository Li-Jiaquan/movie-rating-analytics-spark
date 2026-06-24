import csv
import random
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import List

import requests
from bs4 import BeautifulSoup


BASE_URL = "https://movie.douban.com/top250"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
}
OUTPUT_DIR = Path(__file__).resolve().parent / "output"
OUTPUT_FILE = OUTPUT_DIR / "douban_top250_movies.csv"


@dataclass
class MovieRecord:
    source: str
    rank: int
    title: str
    year: int
    region: str
    genres: str
    director_actor: str
    douban_rating: float
    rating_count: int
    detail_url: str
    fetched_at: str


def fetch_page(start: int) -> str:
    response = requests.get(
        BASE_URL,
        params={"start": start},
        headers=HEADERS,
        timeout=20,
    )
    response.raise_for_status()
    response.encoding = response.apparent_encoding or "utf-8"
    return response.text


def parse_page(html: str) -> List[MovieRecord]:
    soup = BeautifulSoup(html, "html.parser")
    items = soup.select("ol.grid_view li")
    results: List[MovieRecord] = []

    for item in items:
        title_tag = item.select_one("span.title")
        rating_tag = item.select_one("span.rating_num")
        # Douban Top250 currently renders rating count in the last span of the
        # first info block under div.bd, not in a div.star container.
        count_tag = item.select_one("div.bd > div span:last-child")
        rank_tag = item.select_one("em")
        info_ps = item.select("div.bd p")
        link_tag = item.select_one("div.hd a")

        if not title_tag or not rating_tag or not count_tag or not rank_tag or not info_ps or not link_tag:
            continue

        info_lines = [seg.strip() for seg in info_ps[0].get_text("\n", strip=True).split("\n") if seg.strip()]
        staff_line = info_lines[0] if info_lines else ""
        meta_line = info_lines[1] if len(info_lines) > 1 else ""

        meta_parts = [part.strip() for part in meta_line.split("/") if part.strip()]
        year = 0
        region = ""
        genres = ""
        if len(meta_parts) >= 1:
            year_digits = "".join(ch for ch in meta_parts[0] if ch.isdigit())
            year = int(year_digits[:4]) if len(year_digits) >= 4 else 0
        if len(meta_parts) >= 2:
            region = meta_parts[1]
        if len(meta_parts) >= 3:
            genres = "|".join(meta_parts[2:])

        count_text = count_tag.get_text(strip=True).replace("人评价", "").replace(",", "")
        count = int(count_text) if count_text.isdigit() else 0

        results.append(
            MovieRecord(
                source="douban_top250",
                rank=int(rank_tag.get_text(strip=True)),
                title=title_tag.get_text(strip=True),
                year=year,
                region=region,
                genres=genres,
                director_actor=staff_line,
                douban_rating=float(rating_tag.get_text(strip=True)),
                rating_count=count,
                detail_url=link_tag.get("href", "").strip(),
                fetched_at=time.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )

    return results


def save_csv(records: List[MovieRecord], output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    with output_file.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=list(asdict(records[0]).keys()))
        writer.writeheader()
        for record in records:
            writer.writerow(asdict(record))


def main() -> None:
    all_records: List[MovieRecord] = []
    for start in range(0, 250, 25):
        html = fetch_page(start)
        all_records.extend(parse_page(html))
        time.sleep(random.uniform(1.5, 3.0))

    if not all_records:
        raise RuntimeError("No records were fetched from Douban Top250.")

    save_csv(all_records, OUTPUT_FILE)
    print(f"Saved {len(all_records)} movies to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
