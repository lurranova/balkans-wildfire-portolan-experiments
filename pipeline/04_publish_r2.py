#!/usr/bin/env python3
"""
LurraNova - Balkans Wildfire Portolan Experiments
Module: 04_publish_r2.py

Publishes the built web/data artifacts to Cloudflare R2 (S3-compatible API).

Configuration is read from the environment:

    R2_ENDPOINT_URL        https://<account_id>.r2.cloudflarestorage.com
    R2_ACCESS_KEY_ID       R2 API token access key
    R2_SECRET_ACCESS_KEY   R2 API token secret
    R2_BUCKET              default: lurranova-geo-data
    R2_PREFIX              default: wildfires

Each artifact is uploaded to ``<R2_PREFIX>/<filename>`` with a fixed
Content-Type / Cache-Control.  ``timeline_stats.json`` and
``firms_mne_alltime.pmtiles`` are skipped when their local SHA256 matches the
value recorded in the existing object's custom metadata, so quiet days with no
new detections perform no R2 writes (override with ``--force``).
"""

import argparse
import hashlib
import json
import os
import sys

PROCESSED_DIR = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "data", "processed")
)

# (filename, ContentType, CacheControl)
ARTIFACTS = [
    ("firms_mne_alltime.pmtiles", "application/octet-stream", "public, max-age=3600"),
    ("timeline_stats.json", "application/json", "public, max-age=1800"),
    ("admin_stats.json", "application/json", "public, max-age=1800"),
    ("mne_admin_layers.geojson", "application/geo+json", "public, max-age=86400"),
    ("firms_montenegro_2000_2026_enriched.parquet", "application/vnd.apache.parquet", "public, max-age=3600"),
]

# Artifacts whose upload is skipped when the content hash is unchanged.
SMART_SKIP = {"firms_mne_alltime.pmtiles", "timeline_stats.json"}
HASH_METADATA_KEY = "sha256"

DEFAULT_BUCKET = "lurranova-geo-data"
DEFAULT_PREFIX = "wildfires"

CONFIG_PATH = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "config", "bounds.yaml")
)

# Rendered in the summary when a value (or its previous counterpart) is unknown.
EM_DASH = "—"


def sha256_file(path: str, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(chunk_size), b""):
            digest.update(block)
    return digest.hexdigest()


def collect_artifacts() -> list:
    """Validate that every required artifact exists and is non-empty."""
    entries = []
    problems = []
    for filename, content_type, cache_control in ARTIFACTS:
        path = os.path.join(PROCESSED_DIR, filename)
        if not os.path.exists(path):
            problems.append(f"missing: {path}")
            continue
        size = os.path.getsize(path)
        if size == 0:
            problems.append(f"empty:   {path}")
            continue
        entries.append({
            "filename": filename,
            "path": path,
            "size": size,
            "content_type": content_type,
            "cache_control": cache_control,
            "sha256": sha256_file(path) if filename in SMART_SKIP else None,
        })

    if problems:
        raise SystemExit(
            "[!] Cannot publish - required artifacts are missing or empty:\n  "
            + "\n  ".join(problems)
            + "\n    Run the pipeline (01 -> 02 -> 03) first."
        )
    return entries


def config_from_env() -> dict:
    cfg = {
        "endpoint": os.environ.get("R2_ENDPOINT_URL", "").strip(),
        "access_key": os.environ.get("R2_ACCESS_KEY_ID", "").strip(),
        "secret_key": os.environ.get("R2_SECRET_ACCESS_KEY", "").strip(),
        "bucket": os.environ.get("R2_BUCKET", "").strip() or DEFAULT_BUCKET,
        "prefix": os.environ.get("R2_PREFIX", "").strip().strip("/") or DEFAULT_PREFIX,
    }
    return cfg


def object_key(prefix: str, filename: str) -> str:
    return f"{prefix}/{filename}" if prefix else filename


def print_plan(entries: list, cfg: dict, mode: str):
    print(f"[*] Mode     : {mode}")
    print(f"[*] Bucket   : {cfg['bucket']}")
    print(f"[*] Prefix   : {cfg['prefix']}")
    if mode == "dry-run":
        endpoint = cfg["endpoint"] or "(R2_ENDPOINT_URL not set)"
        print(f"[*] Endpoint : {endpoint}")
    print()
    for e in entries:
        key = object_key(cfg["prefix"], e["filename"])
        skip_note = "  [smart-skip when unchanged]" if e["filename"] in SMART_SKIP else ""
        print(f"  {e['filename']}")
        print(f"      local      : {e['path']}")
        print(f"      size       : {e['size']:,} bytes ({e['size'] / 1024:.1f} KB)")
        print(f"      s3 key     : s3://{cfg['bucket']}/{key}")
        print(f"      ContentType: {e['content_type']}")
        print(f"      CacheControl: {e['cache_control']}{skip_note}")
        if e["sha256"]:
            print(f"      sha256     : {e['sha256']}")
    print()


def build_client(cfg: dict):
    try:
        import boto3
        from botocore.config import Config
    except ImportError:  # pragma: no cover
        raise SystemExit("[!] boto3 is required: pip install 'boto3>=1.34'")

    missing = [k for k in ("endpoint", "access_key", "secret_key") if not cfg[k]]
    if missing:
        raise SystemExit(
            "[!] Missing R2 configuration in environment: "
            + ", ".join({
                "endpoint": "R2_ENDPOINT_URL",
                "access_key": "R2_ACCESS_KEY_ID",
                "secret_key": "R2_SECRET_ACCESS_KEY",
            }[k] for k in missing)
        )

    return boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name="auto",
        config=Config(
            signature_version="s3v4",
            retries={"max_attempts": 4, "mode": "standard"},
        ),
    )


def remote_hash(client, bucket: str, key: str):
    """Return (sha256_metadata, content_length) for an existing object, or (None, None)."""
    from botocore.exceptions import ClientError

    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None, None
        raise
    return head.get("Metadata", {}).get(HASH_METADATA_KEY), head.get("ContentLength")


def fetch_remote_stats(client, bucket: str, key: str):
    """Return the deployed timeline_stats.json payload, or None if unavailable.

    A missing object (first-ever publish) is an expected state, not an error.
    Any other failure (network, permissions, corrupt JSON) is reported and
    treated as "previous state unknown" so that publishing is never blocked.
    """
    from botocore.exceptions import ClientError

    try:
        obj = client.get_object(Bucket=bucket, Key=key)
        return json.loads(obj["Body"].read())
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        print(
            f"[!] Warning: cannot read previous stats from s3://{bucket}/{key} "
            f"({code or 'ClientError'}) - deltas unavailable.",
            file=sys.stderr,
        )
        return None
    except Exception as exc:  # network error, JSON decode, ...
        print(
            f"[!] Warning: cannot parse previous stats from s3://{bucket}/{key}: "
            f"{exc} - deltas unavailable.",
            file=sys.stderr,
        )
        return None


def active_year_from_config():
    """`source.current_year` from config/bounds.yaml, or None if unreadable."""
    try:
        import yaml

        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
        return int(cfg["source"]["current_year"])
    except Exception:
        return None


def load_local_stats():
    """The freshly built timeline_stats.json payload, or {} if unreadable."""
    path = os.path.join(PROCESSED_DIR, "timeline_stats.json")
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError) as exc:
        print(f"[!] Warning: cannot read local timeline_stats.json: {exc}", file=sys.stderr)
        return {}


def stats_metrics(payload: dict, active_year) -> dict:
    """Comparable metrics extracted from a timeline_stats.json payload."""
    years = [y for y in (payload.get("years_summary") or []) if isinstance(y, dict)]
    years_sorted = sorted(years, key=lambda y: y.get("year") or 0)

    year = active_year
    if year is None and years_sorted:
        year = years_sorted[-1].get("year")

    return {
        "in_montenegro": sum(int(y.get("detections") or 0) for y in years),
        "buffer_5km": sum(int(y.get("buffer_detections") or 0) for y in years),
        "active_year": year,
        "active_year_detections": next(
            (int(y.get("detections") or 0) for y in years if y.get("year") == year), 0
        ),
        "latest_detection_date": payload.get("latest_detection_date"),
    }


def _fmt_count(value) -> str:
    return f"{value:,}" if isinstance(value, int) else EM_DASH


def _delta_count(current: int, previous) -> str:
    if not isinstance(previous, int):
        return EM_DASH
    diff = current - previous
    return f"+{diff:,}" if diff > 0 else f"{diff:,}"


def build_summary_markdown(current: dict, previous, outcomes: list) -> str:
    """Concise Markdown run summary (metrics deltas + per-artifact status)."""
    year = current.get("active_year")
    year_label = f"{year} detections" if year is not None else "Active-year detections"

    prev_in = previous.get("in_montenegro") if previous else None
    prev_buf = previous.get("buffer_5km") if previous else None
    prev_act = previous.get("active_year_detections") if previous else None
    prev_date = previous.get("latest_detection_date") if previous else None
    cur_date = current.get("latest_detection_date")

    if prev_date and cur_date:
        date_delta = "no change" if prev_date == cur_date else f"{prev_date} -> {cur_date}"
    else:
        date_delta = EM_DASH

    lines = [
        "## Pipeline summary — R2 publish",
        "",
        "| Metric | Previous | Current | Delta |",
        "|:---|---:|---:|---:|",
        f"| Detections in Montenegro | {_fmt_count(prev_in)} | "
        f"{_fmt_count(current.get('in_montenegro'))} | "
        f"{_delta_count(current.get('in_montenegro', 0), prev_in)} |",
        f"| Buffer band (5 km) | {_fmt_count(prev_buf)} | "
        f"{_fmt_count(current.get('buffer_5km'))} | "
        f"{_delta_count(current.get('buffer_5km', 0), prev_buf)} |",
        f"| {year_label} | {_fmt_count(prev_act)} | "
        f"{_fmt_count(current.get('active_year_detections'))} | "
        f"{_delta_count(current.get('active_year_detections', 0), prev_act)} |",
        f"| Latest detection date | {prev_date or EM_DASH} | "
        f"{cur_date or EM_DASH} | {date_delta} |",
        "",
        "| Artifact | Upload status |",
        "|:---|:---|",
    ]
    lines += [f"| {name} | {status} |" for name, status in outcomes]
    return "\n".join(lines)


def emit_summary(markdown: str) -> None:
    """Print the summary and append it to $GITHUB_STEP_SUMMARY when set."""
    print("\n" + markdown)
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    if not summary_path:
        return
    try:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write("\n" + markdown + "\n")
        print(f"[+] Appended run summary to {summary_path}")
    except OSError as exc:
        print(f"[!] Warning: cannot append to GITHUB_STEP_SUMMARY: {exc}", file=sys.stderr)


def publish(entries: list, cfg: dict, force: bool) -> int:
    client = build_client(cfg)
    bucket, prefix = cfg["bucket"], cfg["prefix"]
    uploaded = skipped = 0
    outcomes = []

    # Observability: capture the currently deployed stats before overwriting it.
    stats_key = object_key(prefix, "timeline_stats.json")
    previous_stats = fetch_remote_stats(client, bucket, stats_key)
    if previous_stats is None:
        print("[i] No previous timeline_stats.json on R2 (first publish or unreadable).")

    for e in entries:
        key = object_key(prefix, e["filename"])
        if e["filename"] in SMART_SKIP and not force:
            remote_sha, remote_size = remote_hash(client, bucket, key)
            if remote_sha is not None and remote_sha == e["sha256"] and remote_size == e["size"]:
                print(f"[=] Skipped (unchanged): s3://{bucket}/{key}")
                skipped += 1
                outcomes.append((e["filename"], "Smart-skipped (unchanged)"))
                continue

        extra = {"ContentType": e["content_type"], "CacheControl": e["cache_control"]}
        if e["filename"] in SMART_SKIP:
            extra["Metadata"] = {HASH_METADATA_KEY: e["sha256"]}
        client.upload_file(e["path"], bucket, key, ExtraArgs=extra)
        print(f"[+] Uploaded: s3://{bucket}/{key} ({e['size'] / 1024:.1f} KB, {e['content_type']})")
        uploaded += 1
        outcomes.append((e["filename"], "Uploaded"))

    print(f"\n[✓] Published: {uploaded} uploaded, {skipped} skipped (unchanged)")

    current = stats_metrics(load_local_stats(), active_year_from_config())
    emit_summary(build_summary_markdown(current, previous_stats, outcomes))
    return 0


def main():
    parser = argparse.ArgumentParser(description="Publish web/data artifacts to Cloudflare R2")
    parser.add_argument("--dry-run", action="store_true",
                        help="Validate local artifacts and print target keys/headers without uploading")
    parser.add_argument("--force", action="store_true",
                        help="Upload everything, ignoring smart-skip hash comparison")
    args = parser.parse_args()

    entries = collect_artifacts()
    cfg = config_from_env()

    if args.dry_run:
        print_plan(entries, cfg, mode="dry-run")
        total = sum(e["size"] for e in entries)
        print(f"[✓] Dry run OK: {len(entries)} artifacts validated, {total:,} bytes total.")
        print("    No credentials required and nothing was uploaded.")
        current = stats_metrics(load_local_stats(), active_year_from_config())
        outcomes = [(e["filename"], "Dry-run (not uploaded)") for e in entries]
        emit_summary(build_summary_markdown(current, None, outcomes))
        return 0

    print_plan(entries, cfg, mode="publish" + (" (--force)" if args.force else ""))
    return publish(entries, cfg, force=args.force)


if __name__ == "__main__":
    sys.exit(main())
