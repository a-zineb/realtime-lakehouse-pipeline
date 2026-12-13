"""Generate the static restaurants reference file for FastFood.ma.

Output: JSON Lines (one restaurant per line), 200 rows:
    restaurant_id, name, city, category, latitude, longitude

Deterministic: the same --seed always produces the same file (reproducible results).
Standard library only.

Usage:
    python generate_restaurants.py --out ../data/restaurants.json
"""
import argparse
import json
import random

# city -> (center latitude, center longitude, number of restaurants)  total = 200
CITIES = {
    "Casablanca": (33.5731, -7.5898, 80),
    "Rabat":      (34.0209, -6.8416, 45),
    "Marrakech":  (31.6295, -7.9811, 45),
    "Tanger":     (35.7595, -5.8340, 30),
}

CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "healthy"]

NAME_PREFIXES = ["Chez", "Le", "Dar", "La Maison du", "Snack", "Le Petit", "Bab"]
NAME_SUFFIXES = ["Atlas", "Medina", "Oasis", "Corniche", "Andalous",
                 "Sahara", "Riad", "Kasbah", "Marina", "Zellige"]

# ~0.05 degree ~ 5 km: spread restaurants around the city center
SPREAD_DEG = 0.05


def generate(seed: int) -> list[dict]:
    rng = random.Random(seed)          # local generator -> reproducible
    rows = []
    next_id = 1
    for city, (lat, lon, count) in CITIES.items():
        for _ in range(count):
            category = rng.choice(CATEGORIES)
            rows.append({
                "restaurant_id": f"R-{next_id:03d}",
                "name": f"{rng.choice(NAME_PREFIXES)} {rng.choice(NAME_SUFFIXES)} {category.capitalize()}",
                "city": city,
                "category": category,
                "latitude": round(lat + rng.uniform(-SPREAD_DEG, SPREAD_DEG), 6),
                "longitude": round(lon + rng.uniform(-SPREAD_DEG, SPREAD_DEG), 6),
            })
            next_id += 1
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate restaurants.json (JSON Lines)")
    parser.add_argument("--out", default="data/restaurants.json")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rows = generate(args.seed)
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")

    print(f"Wrote {len(rows)} restaurants to {args.out}")


if __name__ == "__main__":
    main()
