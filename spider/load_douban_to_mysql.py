import argparse
import math
import os
import random
import re
from datetime import datetime, timedelta
from typing import Dict, List, Sequence, Tuple

import mysql.connector

from fetch_douban_top250 import parse_page, fetch_page


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch Douban Top250 data and load 10w+ movie rating events into MySQL."
    )
    parser.add_argument("--host", default=os.getenv("MYSQL_HOST", "192.168.153.129"))
    parser.add_argument("--port", type=int, default=int(os.getenv("MYSQL_PORT", "3306")))
    parser.add_argument("--user", default=os.getenv("MYSQL_USER", "root"))
    parser.add_argument("--password", default=os.getenv("MYSQL_PASSWORD", ""))
    parser.add_argument("--database", default=os.getenv("MYSQL_DATABASE", "spark_movie"))
    parser.add_argument(
        "--target-rating-count",
        type=int,
        default=int(os.getenv("MYSQL_TARGET_RATING_COUNT", "120000")),
        help="Target count of generated rating events, should be >= 100000.",
    )
    parser.add_argument("--seed", type=int, default=20260527)
    parser.add_argument("--batch-size", type=int, default=5000)
    return parser.parse_args()


def normalize_genres(raw_genres: str) -> str:
    value = (raw_genres or "").strip()
    if not value:
        return "Unknown"
    if "|" in value:
        return value
    parts = [part.strip() for part in re.split(r"\s+", value) if part.strip()]
    return "|".join(parts) if parts else "Unknown"


def fetch_all_movies() -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for start in range(0, 250, 25):
        html = fetch_page(start)
        page_rows = parse_page(html)
        rows.extend(
            {
                "source": row.source,
                "sourceRank": row.rank,
                "title": row.title,
                "year": row.year,
                "region": row.region,
                "genres": normalize_genres(row.genres),
                "directorActor": row.director_actor,
                "doubanRating": row.douban_rating,
                "ratingCount": row.rating_count,
                "detailUrl": row.detail_url,
                "fetchedAt": row.fetched_at,
            }
            for row in page_rows
        )
    return rows


def allocate_counts(rows: Sequence[Dict[str, object]], target_count: int) -> List[int]:
    if target_count < 100000:
        raise ValueError("target_rating_count must be at least 100000")

    weights = [math.log10(max(int(row["ratingCount"]), 10)) for row in rows]
    total_weight = sum(weights)
    counts = [max(1, int(target_count * weight / total_weight)) for weight in weights]

    diff = target_count - sum(counts)
    order = sorted(range(len(rows)), key=lambda idx: weights[idx], reverse=True)

    cursor = 0
    while diff != 0:
        idx = order[cursor % len(order)]
        if diff > 0:
            counts[idx] += 1
            diff -= 1
        elif counts[idx] > 1:
            counts[idx] -= 1
            diff += 1
        cursor += 1

    return counts


def build_movies(rows: Sequence[Dict[str, object]]) -> List[Tuple]:
    movies = []
    for movie_id, row in enumerate(rows, start=1):
        display_title = f"{row['title']} ({row['year']})" if row["year"] else row["title"]
        movies.append(
            (
                movie_id,
                display_title,
                row["genres"],
                row["region"],
                row["source"],
                row["doubanRating"],
                row["ratingCount"],
                row["detailUrl"],
                row["fetchedAt"],
            )
        )
    return movies


def clamp(value: float, min_value: float, max_value: float) -> float:
    return max(min_value, min(value, max_value))


def quantize_half(value: float) -> float:
    return round(value * 2) / 2.0


def build_rating_events(rows: Sequence[Dict[str, object]], counts: Sequence[int], seed: int) -> List[Tuple]:
    rng = random.Random(seed)
    base_time = datetime(2022, 1, 1)
    user_id = 1
    events: List[Tuple] = []

    for movie_id, (row, event_count) in enumerate(zip(rows, counts), start=1):
        mean_rating = clamp(float(row["doubanRating"]) / 2.0, 0.5, 5.0)
        for _ in range(event_count):
            value = rng.gauss(mean_rating, 0.45)
            rating = quantize_half(clamp(value, 0.5, 5.0))
            event_time = base_time + timedelta(days=rng.randint(0, 1459), hours=rng.randint(0, 23))
            events.append(
                (
                    user_id,
                    movie_id,
                    rating,
                    int(event_time.timestamp()),
                    "douban_top250_mysql",
                )
            )
            user_id += 1

    return events


def get_connection(args: argparse.Namespace):
    return mysql.connector.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        database=args.database,
        charset="utf8mb4",
        use_unicode=True,
    )


def init_schema(cursor) -> None:
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS site_movie_source (
          source VARCHAR(32) NOT NULL,
          sourceRank INT NOT NULL,
          title VARCHAR(255) NOT NULL,
          year INT NULL,
          region VARCHAR(255) NULL,
          genres VARCHAR(255) NULL,
          directorActor VARCHAR(512) NULL,
          doubanRating DECIMAL(3,1) NOT NULL,
          ratingCount INT NOT NULL,
          detailUrl VARCHAR(255) NULL,
          fetchedAt DATETIME NOT NULL,
          PRIMARY KEY (source, sourceRank),
          KEY idx_site_movie_title (title)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS movies (
          movieId INT NOT NULL,
          title VARCHAR(255) NOT NULL,
          genres VARCHAR(255) NOT NULL,
          region VARCHAR(255) NULL,
          source VARCHAR(32) NOT NULL,
          sourceRating DECIMAL(3,1) NOT NULL,
          sourceVoteCount INT NOT NULL,
          detailUrl VARCHAR(255) NULL,
          fetchedAt DATETIME NOT NULL,
          PRIMARY KEY (movieId),
          KEY idx_movies_title (title)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS rating_events (
          id BIGINT NOT NULL AUTO_INCREMENT,
          userId INT NOT NULL,
          movieId INT NOT NULL,
          rating DECIMAL(2,1) NOT NULL,
          timestamp BIGINT NOT NULL,
          source VARCHAR(32) NOT NULL,
          createdAt TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
          PRIMARY KEY (id),
          KEY idx_rating_events_movie_id (movieId),
          KEY idx_rating_events_user_id (userId),
          KEY idx_rating_events_timestamp (timestamp)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """
    )


def bulk_insert(cursor, sql: str, rows: Sequence[Tuple], batch_size: int) -> None:
    for start in range(0, len(rows), batch_size):
        cursor.executemany(sql, rows[start : start + batch_size])


def main() -> None:
    args = parse_args()
    source_rows = fetch_all_movies()
    if not source_rows:
        raise RuntimeError("No source rows fetched from Douban Top250")

    rating_counts = allocate_counts(source_rows, args.target_rating_count)
    movies = build_movies(source_rows)
    rating_events = build_rating_events(source_rows, rating_counts, args.seed)

    conn = get_connection(args)
    cursor = conn.cursor()

    try:
        init_schema(cursor)
        cursor.execute("DELETE FROM site_movie_source")
        cursor.execute("DELETE FROM movies")
        cursor.execute("DELETE FROM rating_events")

        bulk_insert(
            cursor,
            """
            INSERT INTO site_movie_source
            (source, sourceRank, title, year, region, genres, directorActor, doubanRating, ratingCount, detailUrl, fetchedAt)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (
                    row["source"],
                    row["sourceRank"],
                    row["title"],
                    row["year"],
                    row["region"],
                    row["genres"],
                    row["directorActor"],
                    row["doubanRating"],
                    row["ratingCount"],
                    row["detailUrl"],
                    datetime.strptime(str(row["fetchedAt"]), "%Y-%m-%d %H:%M:%S"),
                )
                for row in source_rows
            ],
            args.batch_size,
        )

        bulk_insert(
            cursor,
            """
            INSERT INTO movies
            (movieId, title, genres, region, source, sourceRating, sourceVoteCount, detailUrl, fetchedAt)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (
                    row[0],
                    row[1],
                    row[2],
                    row[3],
                    row[4],
                    row[5],
                    row[6],
                    row[7],
                    datetime.strptime(str(row[8]), "%Y-%m-%d %H:%M:%S"),
                )
                for row in movies
            ],
            args.batch_size,
        )

        bulk_insert(
            cursor,
            """
            INSERT INTO rating_events
            (userId, movieId, rating, timestamp, source)
            VALUES (%s, %s, %s, %s, %s)
            """,
            rating_events,
            args.batch_size,
        )

        conn.commit()
        print(f"Loaded {len(source_rows)} source movies into MySQL table site_movie_source")
        print(f"Loaded {len(movies)} curated movies into MySQL table movies")
        print(f"Loaded {len(rating_events)} rating events into MySQL table rating_events")
        print(f"MySQL target: {args.host}:{args.port}/{args.database}")
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()
