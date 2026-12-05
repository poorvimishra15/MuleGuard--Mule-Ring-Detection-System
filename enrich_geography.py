"""
enrich_geography.py
===================
Adds a SYNTHETIC booking-country attribution to the Spark account baseline.

Read this before you present the geography page.
---------------------------------------------------------------------------
The source dataset has no location data of any kind. Across all 30 columns
there is no country, state, branch, IP address or phone prefix. So the map is
not measuring where laundering really happens - that fact is not in the data.

What this does instead: assign each account a booking country from a fixed,
weighted list using a seeded hash of its account key. The assignment is

  * deterministic  - the same account always lands in the same country, so
                     figures are stable across runs and machines
  * reproducible   - seeded, and written to a file you can open and check
  * independent of fraud - nothing about an account's dormancy, balance, fraud
                     count or ring membership influences its country

That last point is the one to say out loud. Because the assignment ignores
behaviour, any concentration on the map reflects where the ring hubs happened
to land. It is not evidence that a country launders more. The honest reading is
"transaction volume by booking country, with fraud overlaid", which shows the
pipeline can carry a geographic dimension - not a finding about the world.

Weights lean towards India and the Gulf/diaspora corridors because the bank
channels in the dataset (UPI, IMPS, NEFT, RTGS) are Indian domestic rails and
the mobile-money half is PaySim, modelled on an African mobile wallet. A real
cross-border story would need a dataset with correspondent-banking legs in it.

Run:
    python enrich_geography.py           # writes data/derived/account_regions.csv
    python enrich_geography.py --show    # print the distribution, write nothing
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DERIVED = os.path.join(BASE_DIR, "data", "derived")
ACCOUNTS_FILE = os.path.join(DERIVED, "account_baseline.csv")
OUTPUT_FILE = os.path.join(DERIVED, "account_regions.csv")

SEED = "muleguard-geography-v2"

DISCLAIMER = (
    "Country attribution is synthetic. The source dataset contains no location field "
    "of any kind, so each account was assigned a booking country by a seeded hash in "
    "enrich_geography.py. The assignment is independent of fraud, dormancy and ring "
    "membership, which means concentration on this map reflects where the ring hubs "
    "happened to land - it is not evidence that any country launders more."
)

# (country name as it appears in static/data/world_paths.json, weight, iso2)
COUNTRY_WEIGHTS: list[tuple[str, int, str]] = [
    ("India",                     300, "IN"),
    ("Kenya",                     120, "KE"),
    ("Nigeria",                   100, "NG"),
    ("United Arab Emirates",       85, "AE"),
    ("United States of America",   75, "US"),
    ("Tanzania",                   60, "TZ"),
    ("United Kingdom",             58, "GB"),
    ("Uganda",                     50, "UG"),
    ("Saudi Arabia",               48, "SA"),
    ("Bangladesh",                 44, "BD"),
    ("Ghana",                      40, "GH"),
    ("Malaysia",                   36, "MY"),
    ("South Africa",               34, "ZA"),
    ("Qatar",                      30, "QA"),
    ("Canada",                     28, "CA"),
    ("Australia",                  26, "AU"),
    ("Nepal",                      24, "NP"),
    ("Oman",                       22, "OM"),
    ("Kuwait",                     20, "KW"),
    ("Sri Lanka",                  18, "LK"),
    ("Philippines",                17, "PH"),
    ("Indonesia",                  16, "ID"),
    ("Thailand",                   14, "TH"),
    ("Germany",                    13, "DE"),
    ("Vietnam",                    11, "VN"),
    ("France",                     10, "FR"),
    ("Japan",                       9, "JP"),
    ("China",                       9, "CN"),
]

_TOTAL = sum(w for _n, w, _i in COUNTRY_WEIGHTS)


def country_for(account_key: str) -> tuple[str, str]:
    """
    Deterministic country for an account key.

    SHA-256 of seed + key gives a stable integer, mapped onto the weighted
    list. No randomness, no per-run state, nothing derived from behaviour.
    """
    digest = hashlib.sha256(f"{SEED}:{account_key}".encode()).digest()
    point = int.from_bytes(digest[:6], "big") % _TOTAL
    running = 0
    for name, weight, iso in COUNTRY_WEIGHTS:
        running += weight
        if point < running:
            return name, iso
    return COUNTRY_WEIGHTS[-1][0], COUNTRY_WEIGHTS[-1][2]


def build(write: bool = True) -> dict[str, tuple[str, str]]:
    if not os.path.exists(ACCOUNTS_FILE):
        raise FileNotFoundError(
            f"Missing {ACCOUNTS_FILE}\n"
            "Run the Spark batch layer first:\n"
            "    python pipeline/spark_batch.py"
        )

    mapping: dict[str, tuple[str, str]] = {}
    with open(ACCOUNTS_FILE, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            key = row["account_key"]
            mapping[key] = country_for(key)

    if write:
        os.makedirs(DERIVED, exist_ok=True)
        with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(["account_key", "country", "iso2", "source"])
            for key, (country, iso) in mapping.items():
                w.writerow([key, country, iso, "synthetic"])
    return mapping


def load() -> dict[str, tuple[str, str]]:
    """Read the enrichment, building it on first use if absent."""
    if not os.path.exists(OUTPUT_FILE):
        return build(write=True)
    mapping: dict[str, tuple[str, str]] = {}
    with open(OUTPUT_FILE, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            mapping[row["account_key"]] = (row["country"], row["iso2"])
    return mapping


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate the synthetic country attribution.")
    ap.add_argument("--show", action="store_true", help="print the distribution without writing")
    args = ap.parse_args()

    mapping = build(write=not args.show)
    counts: dict[str, int] = {}
    for country, _iso in mapping.values():
        counts[country] = counts.get(country, 0) + 1

    print(f"{len(mapping):,} accounts assigned across {len(counts)} countries")
    print("NOTE: synthetic attribution. The source data has no geography.\n")
    top = max(counts.values())
    for country, n in sorted(counts.items(), key=lambda kv: -kv[1]):
        bar = "#" * max(1, round(n / top * 40))
        print(f"  {country:<26} {n:>6}  {bar}")
    if not args.show:
        print(f"\nwritten to {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
