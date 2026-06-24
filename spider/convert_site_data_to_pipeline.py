import argparse
import csv
import math
import random
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List


PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INPUT = PROJECT_ROOT / "spider" / "output" / "douban_top250_movies.csv"
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert site-level aggregate movie ratings into pipeline-friendly CSV files."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="Source aggregate CSV file.")
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help="Target directory for movies.csv and ratings.csv.",
    )
    parser.add_argument(
        "--max-ratings-per-movie",
        type=int,
        default=20,
        help="Upper bound for generated rating events per movie.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=20260527,
        help="Random seed so generated ratings stay reproducible.",
    )
    return parser.parse_args()


def load_rows(input_file: Path) -> List[Dict[str, str]]:
    with input_file.open("r", newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def clamp(value: float, min_value: float, max_value: float) -> float:
    return max(min_value, min(value, max_value))


def quantize_half(value: float) -> float:
    return round(value * 2) / 2.0


def normalize_genres(raw_genres: str) -> str:
    value = (raw_genres or "").strip()
    if not value:
        return "Unknown"
    if "|" in value:
        return value
    parts = [part.strip() for part in re.split(r"\s+", value) if part.strip()]
    return "|".join(parts) if parts else "Unknown"


def build_movies(rows: List[Dict[str, str]]) -> List[Dict[str, str]]:
    movies: List[Dict[str, str]] = []
    for index, row in enumerate(rows, start=1):
        year = row.get("year", "").strip()
        title = row.get("title", "").strip()
        display_title = f"{title} ({year})" if year else title
        genres = normalize_genres(row.get("genres", ""))
        movies.append(
            {
                "movieId": str(index),
                "title": display_title,
                "genres": genres,
            }
        )
    return movies


def estimate_event_count(vote_count: int, upper_bound: int) -> int:
    if vote_count <= 0:
        return 8
    scaled = int(math.log10(max(vote_count, 10)) * 5)
    return max(8, min(upper_bound, scaled))


def build_rating_rows(
    rows: List[Dict[str, str]],
    max_ratings_per_movie: int,
    seed: int,
) -> List[Dict[str, str]]:
    rng = random.Random(seed)
    ratings: List[Dict[str, str]] = []
    user_id = 1
    base_time = datetime(2022, 1, 1)

    for movie_id, row in enumerate(rows, start=1):
        source_rating = float(row.get("douban_rating", "0") or 0)
        pipeline_mean = clamp(source_rating / 2.0, 0.5, 5.0)
        vote_count = int(row.get("rating_count", "0") or 0)
        event_count = estimate_event_count(vote_count, max_ratings_per_movie)

        for _ in range(event_count):
            value = rng.gauss(pipeline_mean, 0.45)
            rating = quantize_half(clamp(value, 0.5, 5.0))
            timestamp = int(
                (base_time + timedelta(days=rng.randint(0, 1450), hours=rng.randint(0, 23))).timestamp()
            )
            ratings.append(
                {
                    "userId": str(user_id),
                    "movieId": str(movie_id),
                    "rating": f"{rating:.1f}".rstrip("0").rstrip("."),
                    "timestamp": str(timestamp),
                }
            )
            user_id += 1

    return ratings


def write_csv(output_file: Path, rows: List[Dict[str, str]], fieldnames: List[str]) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    with output_file.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    args = parse_args()
    rows = load_rows(args.input)
    if not rows:
        raise RuntimeError(f"No source rows found in {args.input}")

    movies = build_movies(rows)
    ratings = build_rating_rows(rows, args.max_ratings_per_movie, args.seed)

    movies_file = args.raw_dir / "movies.csv"
    ratings_file = args.raw_dir / "ratings.csv"
    source_copy_file = args.raw_dir / "site_movies_source.csv"

    write_csv(movies_file, movies, ["movieId", "title", "genres"])
    write_csv(ratings_file, ratings, ["userId", "movieId", "rating", "timestamp"])
    write_csv(source_copy_file, rows, list(rows[0].keys()))

    print(f"Wrote {len(movies)} movies to {movies_file}")
    print(f"Wrote {len(ratings)} rating events to {ratings_file}")
    print(f"Copied original aggregate source to {source_copy_file}")


if __name__ == "__main__":
    main()
