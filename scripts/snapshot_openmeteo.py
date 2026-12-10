"""Snapshot tạm dự báo Open-Meteo (CAMS air quality + thời tiết) vào raw.raw_payloads.

Chạy mỗi giờ để giữ lại dự báo *as-issued* (Open-Meteo không cho lấy lại dự báo cũ).
Đây là job tạm trước khi connectors chính thức xong; nó chỉ ghi JSON gốc, không xử lý gì.

    python scripts/snapshot_openmeteo.py            # gọi API + ghi DB
    python scripts/snapshot_openmeteo.py --dry-run  # gọi API, in tóm tắt, không đụng DB

Trạm lấy từ configs/config.yaml (key `stations`: list có id/lat/lon); nếu chưa có thì
đọc lat/lon của các trạm DEFAULT_STATION_IDS từ file probe mới nhất trong data/probe/.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "configs" / "config.yaml"
PROBE_DIR = ROOT / "data" / "probe"

DEFAULT_STATION_IDS = ["4946812", "6123215"]  # Nhân Chính, Dragon (OpenAQ)

COMMON_PARAMS = {"timezone": "UTC", "past_days": 1, "forecast_days": 2}
REQUESTS = [
    {
        "source": "openmeteo_aq",
        "endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "params": {
            "hourly": "pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone",
        },
    },
    {
        "source": "openmeteo_weather",
        "endpoint": "https://api.open-meteo.com/v1/forecast",
        "params": {
            "hourly": "temperature_2m,relative_humidity_2m,precipitation,"
            "wind_speed_10m,wind_direction_10m,boundary_layer_height",
            "wind_speed_unit": "ms",
        },
    },
]

MAX_ATTEMPTS = 3
TIMEOUT_S = 30


# --------------------------------------------------------------------------- #
# Danh sách trạm
# --------------------------------------------------------------------------- #
def load_stations() -> list[dict]:
    """Trả về [{'id': str, 'lat': float, 'lon': float}, ...]."""
    if CONFIG_PATH.exists():
        cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
        stations = cfg.get("stations") or []
        if stations:
            return [
                {"id": str(s["id"]), "lat": float(s["lat"]), "lon": float(s["lon"])}
                for s in stations
            ]

    probes = sorted(PROBE_DIR.glob("probe_*.json"))
    if not probes:
        raise SystemExit("Không có stations trong config.yaml và không có file probe trong data/probe/")
    probe = json.loads(probes[-1].read_text(encoding="utf-8"))
    by_id = {
        str(s["station_id"]): s
        for s in probe.get("openaq", [])
        if isinstance(s, dict) and "station_id" in s
    }
    missing = [sid for sid in DEFAULT_STATION_IDS if sid not in by_id]
    if missing:
        raise SystemExit(f"File probe {probes[-1].name} thiếu trạm: {missing}")
    print(f"[info] config.yaml chưa có stations -> lấy toạ độ từ {probes[-1].name}")
    return [
        {"id": sid, "lat": float(by_id[sid]["lat"]), "lon": float(by_id[sid]["lon"])}
        for sid in DEFAULT_STATION_IDS
    ]


# --------------------------------------------------------------------------- #
# Gọi API
# --------------------------------------------------------------------------- #
def fetch(client: httpx.Client, endpoint: str, params: dict) -> dict:
    """Gọi 1 request, retry khi lỗi mạng / 429 / 5xx. Không bao giờ raise.

    Trả về dict sẵn để insert: fetched_at_utc, http_status, payload, ok.
    """
    last: dict = {}
    for attempt in range(1, MAX_ATTEMPTS + 1):
        fetched_at = datetime.now(timezone.utc)
        try:
            r = client.get(endpoint, params=params)
            try:
                payload = r.json()
            except ValueError:
                payload = {"_error": "non-json body", "_text": r.text[:2000]}
            last = {
                "fetched_at_utc": fetched_at,
                "http_status": r.status_code,
                "payload": payload,
                "ok": r.status_code == 200,
            }
            if r.status_code == 429 or r.status_code >= 500:
                pass  # thử lại
            else:
                return last
        except httpx.HTTPError as e:
            last = {
                "fetched_at_utc": fetched_at,
                "http_status": None,
                "payload": {"_error": f"{type(e).__name__}: {e}"},
                "ok": False,
            }
        if attempt < MAX_ATTEMPTS:
            time.sleep(2**attempt)
    return last


def summarize(res: dict) -> str:
    if not res["ok"]:
        return f"FAIL status={res['http_status']} {json.dumps(res['payload'], ensure_ascii=False)[:200]}"
    hourly = res["payload"].get("hourly", {})
    times = hourly.get("time", [])
    span = f"{times[0]} -> {times[-1]}" if times else "no hourly.time"
    return f"OK {len(times)} giờ ({span})"


# --------------------------------------------------------------------------- #
# Ghi DB
# --------------------------------------------------------------------------- #
INSERT_SQL = """
INSERT INTO raw.raw_payloads
    (source, station_id, endpoint, request_params, fetched_at_utc, http_status, payload)
VALUES (%s, %s, %s, %s, %s, %s, %s)
"""


def write_rows(dsn: str, rows: list[tuple]) -> None:
    import psycopg
    from psycopg.types.json import Jsonb

    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        for source, sid, endpoint, params, res in rows:
            cur.execute(
                INSERT_SQL,
                (source, sid, endpoint, Jsonb(params), res["fetched_at_utc"],
                 res["http_status"], Jsonb(res["payload"])),
            )
        # commit tự động khi thoát khối `with conn` không lỗi


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true", help="không ghi DB")
    args = ap.parse_args()

    load_dotenv(ROOT / ".env")
    dsn = os.environ.get("DATABASE_URL", "")
    if not args.dry_run and not dsn:
        print("[error] thiếu biến môi trường DATABASE_URL", file=sys.stderr)
        return 2

    stations = load_stations()
    rows: list[tuple] = []
    n_ok = 0
    with httpx.Client(timeout=TIMEOUT_S) as client:
        for st in stations:
            for req in REQUESTS:
                params = {"latitude": st["lat"], "longitude": st["lon"], **COMMON_PARAMS, **req["params"]}
                res = fetch(client, req["endpoint"], params)
                n_ok += res["ok"]
                rows.append((req["source"], st["id"], req["endpoint"], params, res))
                print(f"[{req['source']:<17}] trạm {st['id']}: {summarize(res)}")

    if args.dry_run:
        print(f"[dry-run] {n_ok}/{len(rows)} request OK, không ghi DB")
    else:
        try:
            write_rows(dsn, rows)
        except Exception as e:  # noqa: BLE001 — che DSN nếu lỡ lọt vào message
            msg = str(e).replace(dsn, "***") if dsn else str(e)
            print(f"[error] ghi DB thất bại: {type(e).__name__}: {msg}", file=sys.stderr)
            return 1
        print(f"[done] ghi {len(rows)} dòng vào raw.raw_payloads ({n_ok} OK)")

    return 0 if n_ok > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
