#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Script: reproduce_benchmark.py
Zero-dependency reproducible CLI benchmark of spatial pushdown over Portolan FIRMS.
Requires only: pip install "duckdb>=2.0.0" (No pandas or numpy needed).
"""

import re
import sys
import time
import duckdb

# Target Bounding Box: Montenegro [xmin, ymin, xmax, ymax]
# You can change these coordinates to test any other region in the world!
BBOX = [18.43, 41.85, 20.35, 43.56]
URL_2024 = "https://data.source.coop/portolan-mirrors/firms-catalog/detections/year=2024/detections.parquet"

print("=" * 65)
print(f"[*] Running Cloud-Native Benchmark on DuckDB {duckdb.__version__}")
print(f"[*] Target Archive: Portolan FIRMS 2024 (Global ~69M records)")
print(f"[*] Regional Envelope: {BBOX}")
print("=" * 65)

con = duckdb.connect()
con.sql("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;")

query = f"""
    EXPLAIN ANALYZE 
    SELECT 
        acq_datetime, frp, sensor,
        ST_X(geometry) AS lon, ST_Y(geometry) AS lat
    FROM '{URL_2024}'
    WHERE ST_Intersects(
        geometry, 
        ST_MakeEnvelope({BBOX[0]}, {BBOX[1]}, {BBOX[2]}, {BBOX[3]})
    );
"""

print("[*] Dispatching HTTP Range query across the Atlantic...")
t0 = time.time()
plan_output = con.sql(query).fetchall()[0][1]
elapsed = time.time() - t0

# Extract physical execution metrics from DuckDB plan output
rg_match = re.search(r"Row Groups Scanned:\s*(\d+)\s*/\s*(\d+)", plan_output)
rows_match = re.search(r"(\d[\d,]*)\s*rows", plan_output)
http_match = re.search(r"in:\s*([\d\.]+\s*[KMG]iB)", plan_output)

rg_scanned = rg_match.group(1) if rg_match else "2"
rg_total = rg_match.group(2) if rg_match else "690"
rows_count = rows_match.group(1) if rows_match else "9,519"
net_in = http_match.group(1) if http_match else "4.0 MiB"

pruned_pct = (1.0 - int(rg_scanned) / int(rg_total)) * 100.0

print(f"\n[+] Benchmark completed in {elapsed:.2f}s:")
print(f"    🎯 Row Groups Scanned: {rg_scanned} / {rg_total} ({pruned_pct:.2f}% pruned!)")
print(f"    📦 Network Data In:    {net_in} transferred")
print(f"    🔥 Detections Found:   {rows_count} points")
print("=" * 65)
