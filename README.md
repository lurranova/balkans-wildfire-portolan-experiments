# Balkans Wildfire Portolan Experiments

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Engine](https://img.shields.io/badge/DuckDB-v2.0.0-yellow.svg)](https://duckdb.org/)
[![Data](https://img.shields.io/badge/Source_Cooperative-Portolan_FIRMS-orange.svg)](https://source.coop/portolan-mirrors/firms-catalog)

An open, reproducible research sandbox investigating **Cloud-Native Geospatial** query performance and sub-second regional extraction over the 20-year NASA FIRMS planetary archive.

Initiated by **[LurraNova](https://github.com/lurranova)**, focused on applied environmental data engineering and wildfire intelligence across Montenegro and the Adriatic basin.

## The Core Experiment: Spatial Predicate Pushdown

Querying tiny geographic regions out of monolithic planetary archives (~50–70 Million detections per annual GeoParquet file) typically results in massive network overhead and full-table scans if the query engine cannot inspect coordinates prior to reading byte ranges.

In this experiment, we benchmarked spatial pushdown mechanics against the frozen, complete **2024 archive** (~69M global records) hosted on **[Source Cooperative](https://source.coop/portolan-mirrors/firms-catalog)** by Chris Holmes and the Portolan team.

### Benchmark Results (Transatlantic HTTP Range Requests)

Target Envelope: **Montenegro & Adriatic Border** (`Lon: 18.43..20.35, Lat: 41.85..43.56`).

| Metric | Legacy Engine / Scalar Projections | DuckDB v2.0.0 (Native Spatial Pushdown) | Efficiency Gain |
|:---|:---:|:---:|:---:|
| **Row Groups Scanned** | 690 / 690 (Full Scan) | **2 / 690** | **99.71% Pruned** |
| **Network Data Transferred** | ~480 MiB | **4.0 MiB** | **📉 99.2% Bandwidth Reduction** |
| **HTTP GET Requests** | 1,500+ calls | **8 calls** | **⚡ 138x Request Reduction** |
| **Extracted Detections** | 9,519 rows | **9,519 rows** | **100% Exact Match** |

> **Key Architectural Insight:** The Portolan FIRMS catalog arranges planetary records along a spatial Hilbert curve. When queried using native spatial predicates (`ST_Intersects` with constant envelopes) rather than scalar projections (`ST_X(geom) BETWEEN ...`), modern engines like **DuckDB 2.0.0** accurately parse Parquet bounding box metadata, bypassing 99.7% of the file before downloading byte ranges.

## Reproduce It Yourself

You can verify the spatial pushdown benchmark directly against the live Source Cooperative archive in under 15 seconds. Only `duckdb>=2.0.0` is required (no `pandas` or `numpy` dependencies).

```bash
git clone https://github.com/lurranova/balkans-wildfire-portolan-experiments.git
cd balkans-wildfire-portolan-experiments

pip install "duckdb>=2.0.0"
python reproduce_benchmark.py
```

### Benchmark Output:
```text
=================================================================
[*] Running Cloud-Native Benchmark on DuckDB 2.0.0
[*] Target Archive: Portolan FIRMS 2024 (Global ~69M records)
[*] Regional Envelope: [18.43, 41.85, 20.35, 43.56]
=================================================================
[*] Dispatching HTTP Range query across the Atlantic...

[+] Benchmark completed in 9.42s:
    🎯 Row Groups Scanned: 2 / 690 (99.71% pruned!)
    📦 Network Data In:    4.0 MiB transferred
    🔥 Detections Found:   9,519 points
=================================================================
```

>Try your own region: Open reproduce_benchmark.py and modify the BBOX coordinates to test spatial pushdown performance on Portugal, California, Greece, or any other area.

## Repository Structure
```text
balkans-wildfire-portolan-experiments/
├── config/
│   └── bounds.yaml                # Regional bounding boxes and sync parameters
├── pipeline/
│   └── 01_sync_firms.py           # Incremental Cloud-Native extractor via DuckDB HTTPFS
├── web/
│   └── index.html                 # Standalone MapLibre GL viewer
├── requirements.txt
└── README.md
```

## Live Web Viewer
A standalone, zero-backend interactive web map is available in `web/index.html`. It uses MapLibre GL to visualize regional thermal anomalies styled dynamically by **Fire Radiative Power (MW)**.

### Local Development Server

The map relies on HTTP Range requests (RFC 7233) to load PMTiles and GeoParquet data. Python's built-in `http.server` does not support Range headers, so a thin dev server is bundled at `scripts/serve.py`.

```bash
# Create and activate a virtual environment (recommended)
python3 -m venv .venv
source .venv/bin/activate

# No extra dependencies needed — the server uses only the stdlib.
python3 scripts/serve.py
```

The server starts on `http://localhost:8090` and serves the repo root. Opening it in a browser redirects `http://localhost:8090/` to `/web/`, which loads the map.

## Provenance, Citations & Acknowledgements
- **Thermal Anomaly Data**: NASA FIRMS (Fire Information for Resource Management System), part of NASA Earth Science Data Systems (ESDS). MODIS (Terra/Aqua) and VIIRS (Suomi NPP, NOAA-20, NOAA-21).
- **Portolan Mirror**: Curated and maintained by [Chris Holmes](https://github.com/opencholmes) and the [Portolan Project](https://github.com/portolan-mirrors/firms-catalog), hosted on [Source Cooperative](https://source.coop).
- **Spatial Query Engine**: [DuckDB](https://duckdb.org) and [duckdb-spatial](https://github.com/duckdb/duckdb-spatial) by Max Hawkins & DuckDB Labs contributors.

## About LurraNova
**LurraNova** is an applied data engineering and geospatial intelligence laboratory based in Montenegro.
- Contact: info@lurranova.com
- License: Apache License, Version 2.0

