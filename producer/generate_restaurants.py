"""Generate the static restaurant reference file (restaurants.json).

One JSON object per line (JSON Lines, the format Spark's JSON reader expects),
200 restaurants spread over the 4 cities served by FastFood.ma.

    python producer/generate_restaurants.py --output data/restaurants.json
"""
import argparse
import json
import random
from pathlib import Path

CITIES = {
    # city: (latitude, longitude, number of restaurants, district names)
    "Casablanca": (33.5731, -7.5898, 70, ["Maarif", "Gauthier", "Ain Diab", "Bourgogne", "Sidi Maarouf",
                                          "Hay Hassani", "Oulfa", "Anfa", "Derb Sultan", "Ain Sebaa"]),
    "Rabat": (34.0209, -6.8416, 50, ["Agdal", "Hassan", "Hay Riad", "Souissi", "Ocean", "Yacoub El Mansour"]),
    "Marrakech": (31.6295, -7.9811, 45, ["Gueliz", "Hivernage", "Medina", "Daoudiate", "Targa", "Massira"]),
    "Tanger": (35.7595, -5.8340, 35, ["Malabata", "Marchan", "Iberia", "Boukhalef", "Centre Ville"]),
}

CATEGORIES = {
    # category: (weight, name prefixes)
    "pizza": (18, ["Pizza Napoli", "Pizzeria Roma", "Pizza Express", "Bella Pizza", "Pizza Fiorentina"]),
    "tacos": (16, ["Tacos de Lyon", "O'Tacos", "Tacos Factory", "French Tacos", "Tacos Avenue"]),
    "burger": (14, ["Burger House", "Smash Burger", "Big Bite", "Burger Lab", "Grill & Burger"]),
    "marocain": (18, ["Dar Tajine", "Chez Lalla", "Couscous Royal", "Riad Saveurs", "Tanjia Bladi"]),
    "sushi": (10, ["Sushi Box", "Tokyo Sushi", "Wasabi", "Sakura", "Maki Bar"]),
    "poulet": (14, ["Poulet Braise", "Chicken Grill", "Crispy Chicken", "Rotisserie Atlas", "Poulet d'Or"]),
    "healthy": (10, ["Green Bowl", "Fresh & Co", "Salad Bar", "Vita Bowl", "Healthy Corner"]),
}


def generate(seed: int = 42):
    rng = random.Random(seed)
    categories = list(CATEGORIES)
    weights = [CATEGORIES[c][0] for c in categories]
    restaurants = []
    used_names = set()
    rid = 0
    for city, (lat, lon, count, districts) in CITIES.items():
        for _ in range(count):
            rid += 1
            category = rng.choices(categories, weights=weights, k=1)[0]
            # names are unique: "<brand> <district>", with a number if every combination is taken
            candidates = [f"{p} {d}" for p in CATEGORIES[category][1] for d in districts]
            free = [n for n in candidates if n not in used_names]
            name = rng.choice(free) if free else f"{rng.choice(candidates)} {rid}"
            used_names.add(name)
            restaurants.append({
                "restaurant_id": f"R-{rid:03d}",
                "name": name,
                "city": city,
                "category": category,
                "latitude": round(lat + rng.uniform(-0.06, 0.06), 6),
                "longitude": round(lon + rng.uniform(-0.06, 0.06), 6),
            })
    return restaurants


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    default_output = Path(__file__).resolve().parent.parent / "data" / "restaurants.json"
    parser.add_argument("--output", default=str(default_output))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    restaurants = generate(args.seed)
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for r in restaurants:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"{len(restaurants)} restaurants written to {out}")


if __name__ == "__main__":
    main()
