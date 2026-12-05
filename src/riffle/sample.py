"""Synthetic lead lists. Domains use the reserved .example TLD: nothing here is a real person or company."""

from __future__ import annotations

import csv
import random
from pathlib import Path

FIRST = ["Ava", "Liam", "Maya", "Noah", "Priya", "Arjun", "Sofia", "Mateo", "Chen", "Aisha", "Lucas", "Elena", "Omar",
         "Grace", "Ravi", "Hana", "Diego", "Zoe", "Ivan", "Nina", "Kofi", "Leah", "Sam", "Tara", "Felix", "Mei", "Yusuf",
         "Clara", "Jonas", "Anya", "Marco", "Isla", "Theo", "Lina", "Kai", "Rosa", "Eli", "Dev", "Sara", "Tomas"]
LAST = ["Patel", "Garcia", "Kim", "Nguyen", "Smith", "Okafor", "Rossi", "Mueller", "Sharma", "Cohen", "Silva", "Tanaka",
        "Novak", "Haddad", "Lopez", "Fischer", "Iyer", "Brown", "Dubois", "Kowalski", "Ali", "Moreau", "Larsen", "Costa",
        "Mehta", "Ward", "Reyes", "Berg", "Sato", "Quinn", "Abara", "Hughes", "Varga", "Lind", "Rao", "Ortiz"]
CO_A = ["North", "Blue", "Bright", "Quant", "Delta", "Atlas", "Signal", "Harbor", "Vertex", "Lumen", "Cobalt", "Pine",
        "Orbit", "Fable", "Nimbus", "Ember", "Granite", "Helix", "Kite", "Meridian"]
CO_B = ["Labs", "Metrics", "Cloud", "Health", "Robotics", "Pay", "Logistics", "AI", "Security", "Analytics", "Works",
        "Systems", "Bio", "Data", "Commerce"]


def generate(n: int = 500, dup_rate: float = 0.08, seed: int = 7) -> list[dict]:
    rng = random.Random(seed)
    companies = [(f"{a} {b}", f"{a}{b}".lower() + ".example") for a in CO_A for b in CO_B]
    rows: list[dict] = []
    seen: set[tuple] = set()
    while len(rows) < int(n * (1 - dup_rate)):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        company, domain = rng.choice(companies)
        if (first, last, domain) in seen:
            continue
        seen.add((first, last, domain))
        rows.append({
            "first_name": first, "last_name": last, "company_name": company,
            "company_domain": rng.choice([domain, f"https://www.{domain}/", f"www.{domain}", domain.upper()]),
            "linkedin_url": "",
        })
    originals = list(rows)
    while len(rows) < n:  # the same person again, formatted differently (re-imports, two reps, two lists)
        o = dict(rng.choice(originals))
        o["first_name"] = rng.choice([o["first_name"].upper(), f" {o['first_name']} ", o["first_name"].lower()])
        o["company_domain"] = "http://" + o["company_domain"].lower().replace("https://", "").replace("www.", "").strip("/")
        rows.append(o)
    rng.shuffle(rows)
    return rows


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8-sig") as f:
        return [dict(r) for r in csv.DictReader(f)]
