"""
End-to-End ETL Pipeline: Stats NZ International Migration — Estimated Migration by Age and Sex
Architecture: Data Sources -> ETL (Clean/Deduplicate Releases) -> SQLite Warehouse -> BI JSON Mart
"""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
import urllib.request
from pathlib import Path

SOURCE_URL = (
    "https://www.stats.govt.nz/assets/Uploads/International-migration/"
    "International-migration-September-2026/Download-data/"
    "international-migration-september-2026-estimated-migration-by-age-and-sex.csv"
)

ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = ROOT / "data" / "raw" / "stats_nz_migration_2026.csv"
DB_PATH = ROOT / "data" / "warehouse" / "nz_stats.db"
MART_PATH = ROOT / "src" / "data" / "nz_migration_mart.json"


def extract() -> Path:
    RAW_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not RAW_PATH.exists():
        req = urllib.request.Request(SOURCE_URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            RAW_PATH.write_bytes(resp.read())
    return RAW_PATH


def transform_and_load(csv_path: Path) -> dict:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript(
        """
        DROP TABLE IF EXISTS fact_migration;
        CREATE TABLE fact_migration (
            year INTEGER NOT NULL,
            month INTEGER NOT NULL,
            direction TEXT NOT NULL,
            sex TEXT NOT NULL,
            age_group TEXT NOT NULL,
            estimate INTEGER NOT NULL,
            status TEXT NOT NULL
        );
        CREATE INDEX idx_mig_year_dir ON fact_migration(year, direction);
        """
    )

    rows_read = 0
    rows_loaded = 0
    rows_skipped = 0

    with csv_path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        batch: list[tuple[int, int, str, str, str, int, str]] = []
        for row in reader:
            rows_read += 1
            ym = row["year_month"].strip()
            direction = row["direction"].strip()
            sex = row["sex"].strip()
            age = row["age"].strip()
            est_str = row["estimate"].strip()
            status = row["status"].strip()

            # Keep leaf age/sex rows (exclude 'TOTAL' rollups to avoid double-counting)
            if sex.upper() == "TOTAL" or age.upper() == "TOTAL":
                continue

            try:
                y_str, m_str = ym.split("-")
                year = int(y_str)
                month = int(m_str)
                est = int(round(float(est_str)))
            except (ValueError, KeyError):
                rows_skipped += 1
                continue

            batch.append((year, month, direction, sex, age, est, status))
            rows_loaded += 1

        cur.executemany(
            """
            INSERT INTO fact_migration (year, month, direction, sex, age_group, estimate, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            batch,
        )

    cur.executescript(
        """
        DROP VIEW IF EXISTS vw_migration_annual;
        CREATE VIEW vw_migration_annual AS
        SELECT
            year,
            SUM(CASE WHEN direction = 'Arrivals' THEN estimate ELSE 0 END) AS arrivals,
            SUM(CASE WHEN direction = 'Departures' THEN estimate ELSE 0 END) AS departures,
            SUM(CASE WHEN direction = 'Net' THEN estimate
                     WHEN direction = 'Arrivals' THEN estimate
                     WHEN direction = 'Departures' THEN -estimate
                     ELSE 0 END) AS net_migration,
            COUNT(DISTINCT month) AS months_covered
        FROM fact_migration
        WHERE direction IN ('Arrivals', 'Departures')
          AND year >= 2005
        GROUP BY year
        ORDER BY year;

        DROP VIEW IF EXISTS vw_migration_by_age_latest;
        CREATE VIEW vw_migration_by_age_latest AS
        SELECT
            age_group,
            SUM(CASE WHEN direction = 'Arrivals' THEN estimate ELSE 0 END) AS arrivals,
            SUM(CASE WHEN direction = 'Departures' THEN estimate ELSE 0 END) AS departures,
            SUM(CASE WHEN direction = 'Arrivals' THEN estimate
                     WHEN direction = 'Departures' THEN -estimate
                     ELSE 0 END) AS net_migration
        FROM fact_migration
        WHERE year = (SELECT MAX(year) FROM fact_migration WHERE direction IN ('Arrivals', 'Departures'))
          AND direction IN ('Arrivals', 'Departures')
        GROUP BY age_group
        ORDER BY net_migration DESC;
        """
    )
    conn.commit()

    annual = [
        {
            "year": y,
            "arrivals": arr,
            "departures": dep,
            "net": arr - dep,
            "months": m,
        }
        for y, arr, dep, _, m in cur.execute("SELECT * FROM vw_migration_annual").fetchall()
    ]

    latest_year = annual[-1]["year"] if annual else 2026
    by_age = [
        {
            "ageGroup": age,
            "arrivals": arr,
            "departures": dep,
            "net": net,
        }
        for age, arr, dep, net in cur.execute("SELECT * FROM vw_migration_by_age_latest").fetchall()
    ]

    conn.close()

    mart = {
        "metadata": {
            "source": "Stats NZ — International migration: September 2026 (estimated migration by age and sex)",
            "sourceUrl": SOURCE_URL,
            "rowsExtracted": rows_read,
            "rowsLoaded": rows_loaded,
            "rowsSkipped": rows_skipped,
            "minYear": annual[0]["year"] if annual else 2005,
            "maxYear": latest_year,
            "sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()[:12],
        },
        "annual": annual,
        "byAgeLatest": by_age,
    }
    MART_PATH.parent.mkdir(parents=True, exist_ok=True)
    MART_PATH.write_text(json.dumps(mart, indent=2), encoding="utf-8")
    return mart["metadata"]


if __name__ == "__main__":
    raw = extract()
    meta = transform_and_load(raw)
    print("Migration ETL complete:", json.dumps(meta, indent=2))
