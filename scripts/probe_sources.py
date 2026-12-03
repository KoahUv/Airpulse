"""Probe các nguồn dữ liệu ở Hà Nội để chọn trạm cho AirPulse (Tuần 0).

Chạy từ thư mục gốc repo:
    python scripts/probe_sources.py                          # quét cả 3 nguồn quanh Hà Nội
    python scripts/probe_sources.py --sources openaq --days 60
    python scripts/probe_sources.py --sources waqi openmeteo --dump-raw

    # Soi kỹ các trạm đã chốt + watchlist (bảng theo tháng + top 5 lỗ hổng):
    python scripts/probe_sources.py --sources openaq --days 540 \\
        --locations 4946812 6123215 4946813 2161292

Cần: pip install httpx python-dotenv
Key đọc từ .env: OPENAQ_API_KEY, WAQI_TOKEN. Nguồn nào thiếu key thì bỏ qua,
không làm hỏng các nguồn còn lại. Open-Meteo không cần key.

Tiêu chí chọn trạm (CLAUDE.md, Tuần 0):
  - độ phủ PM2.5 theo giờ >= 85% trên cửa sổ hiệu dụng
    [max(N ngày trước, ngày trạm bắt đầu), hiện tại) -> trạm mới lắp không bị trừ điểm oan
  - lỗ hổng nội bộ dài nhất < 72h (đuôi chết được bắt bởi tiêu chí độ tươi)
  - số đo mới nhất cách hiện tại <= 3h
  - ưu tiên trạm chính phủ / reference monitor

Mỗi nguồn kiểm được gì:
  - OpenAQ v3: có lịch sử theo giờ -> tính được cả 4 tiêu chí.
  - WAQI (free): chỉ real-time -> chỉ kiểm được độ tươi + danh sách chất đo.
    Giá trị iaqi là AQI con, KHÔNG phải µg/m³.
  - Open-Meteo: không phải ground truth, chỉ kiểm feature (CAMS + thời tiết)
    có trả về cho toạ độ trạm không, và các trạm rơi vào bao nhiêu ô lưới.

Đã chạy thật với key ngày 3/12/2026 (OpenAQ locations + sensors/{id}/hours, WAQI
map/bounds + feed). Nếu API đổi và gặp 404/422/KeyError, chạy lại với --dump-raw
rồi xem JSON gốc trong data/probe/raw/ để sửa parser.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]

HANOI_CENTER = (21.0285, 105.8542)  # Hồ Hoàn Kiếm

OPENAQ_BASE = "https://api.openaq.org/v3"
WAQI_BASE = "https://api.waqi.info"
OPENMETEO_AQ_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
OPENMETEO_WEATHER_URL = "https://api.open-meteo.com/v1/forecast"

WAQI_POLLUTANTS = {"pm25", "pm10", "o3", "no2", "so2", "co"}
OPENMETEO_AQ_VARS = "pm2_5,pm10,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,ozone"
OPENMETEO_WX_VARS = (
    "temperature_2m,relative_humidity_2m,precipitation,"
    "wind_speed_10m,wind_direction_10m,boundary_layer_height"
)

HOUR = timedelta(hours=1)


# --------------------------------------------------------------------------- #
# Tiện ích chung
# --------------------------------------------------------------------------- #
class ApiError(Exception):
    pass


class Http:
    """httpx.Client + giãn cách request + retry khi 429/5xx.

    Không bao giờ in URL kèm query string (WAQI để token trong query).
    """

    def __init__(self, min_interval: float, dump_dir: Path | None):
        self.client = httpx.Client(timeout=30, headers={"User-Agent": "airpulse-probe/0.1"})
        self.min_interval = min_interval
        self.dump_dir = dump_dir
        self._last = 0.0
        self.n_requests = 0

    def get_json(self, url, *, params=None, headers=None, label: str, max_retries: int = 4):
        for attempt in range(max_retries + 1):
            wait = self.min_interval - (time.monotonic() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            self.n_requests += 1
            try:
                resp = self.client.get(url, params=params, headers=headers)
            except httpx.HTTPError as e:
                raise ApiError(f"{label}: lỗi mạng {type(e).__name__}") from None

            if resp.status_code == 429 or resp.status_code >= 500:
                if attempt == max_retries:
                    raise ApiError(f"{label}: HTTP {resp.status_code} sau {max_retries} lần thử")
                reset = resp.headers.get("x-ratelimit-reset", "")
                delay = float(reset) if reset.isdigit() else 5 * 2**attempt
                delay = min(max(delay, 1.0), 90.0)
                print(f"    HTTP {resp.status_code} ở {label} -> chờ {delay:.0f}s rồi thử lại")
                time.sleep(delay)
                continue

            if resp.status_code >= 400:
                raise ApiError(f"{label}: HTTP {resp.status_code} – {resp.text[:300]}")

            try:
                data = resp.json()
            except ValueError:
                raise ApiError(f"{label}: response không phải JSON – {resp.text[:200]}") from None
            if self.dump_dir:
                self.dump_dir.mkdir(parents=True, exist_ok=True)
                (self.dump_dir / f"{label}.json").write_text(
                    json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
                )
            return data
        raise AssertionError("unreachable")


def parse_utc(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def floor_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def bbox_around(center: tuple[float, float], radius_km: float) -> tuple[float, float, float, float]:
    """(lat_min, lon_min, lat_max, lon_max) bao quanh hình tròn bán kính radius_km."""
    lat, lon = center
    dlat = radius_km / 111.0
    dlon = radius_km / (111.0 * math.cos(math.radians(lat)))
    return lat - dlat, lon - dlon, lat + dlat, lon + dlon


def n_hours(a: datetime, b: datetime) -> int:
    """Số giờ trên lưới [a, b)."""
    return max(int((b - a) / HOUR), 0)


def month_starts(a: datetime, b: datetime) -> list[datetime]:
    """Đầu các tháng (UTC) giao với [a, b)."""
    m = a.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    out = []
    while m < b:
        out.append(m)
        m = m.replace(year=m.year + 1, month=1) if m.month == 12 else m.replace(month=m.month + 1)
    return out


def hourly_stats(
    hours: set[datetime],
    window_start: datetime,
    window_end: datetime,
    station_first: datetime | None,
    top_k: int = 5,
) -> dict:
    """Thống kê độ phủ của một chuỗi giờ trên lưới giờ liên tục.

    Cửa sổ hiệu dụng bắt đầu từ max(window_start, giờ trạm bắt đầu hoạt động), nên
    trạm mới lắp không bị trừ điểm vì những giờ nó chưa tồn tại. Nếu không biết
    giờ bắt đầu thì lấy giờ đầu tiên có dữ liệu.

    - coverage_eff:    số giờ có / [eff_start, window_end)  -> dùng cho tiêu chí, có tính đuôi chết
    - coverage_active: số giờ có / [eff_start, giờ cuối có dữ liệu]  -> chất lượng lúc còn chạy
    - coverage_window: số giờ có / cả cửa sổ  -> chỉ để so với lần probe cũ
    - lỗ hổng nội bộ:  khoảng thiếu nằm giữa eff_start và giờ cuối có dữ liệu (không tính đuôi)
    - tail_gap_h:      số giờ từ sau giờ cuối có dữ liệu tới hiện tại (trạm chết / trễ)
    """
    present = sorted(h for h in hours if window_start <= h < window_end)
    if not present:
        return {}
    first, last = present[0], present[-1]
    eff_start = window_start
    if station_first is not None:
        eff_start = max(window_start, min(floor_hour(station_first), first))
    else:
        eff_start = max(window_start, first)

    gaps = []  # (số giờ thiếu, giờ thiếu đầu tiên, giờ có dữ liệu kế tiếp)
    prev = eff_start - HOUR
    for h in present:
        missing = n_hours(prev, h) - 1
        if missing > 0:
            gaps.append((missing, prev + HOUR, h))
        prev = h
    gaps.sort(key=lambda g: (-g[0], g[1]))

    present_set = set(present)
    monthly = []
    for m in month_starts(eff_start, window_end):
        m_next = m.replace(year=m.year + 1, month=1) if m.month == 12 else m.replace(month=m.month + 1)
        lo, hi = max(m, eff_start), min(m_next, window_end)
        expected = n_hours(lo, hi)
        observed = sum(1 for i in range(expected) if lo + i * HOUR in present_set)
        monthly.append({"month": m.strftime("%Y-%m"), "expected": expected, "observed": observed,
                        "coverage": round(observed / expected, 3) if expected else None})

    n = len(present)
    return {
        "eff_start_utc": iso(eff_start),
        "first_hour_utc": iso(first),
        "last_hour_utc": iso(last),
        "n_hours": n,
        "coverage_eff": round(n / n_hours(eff_start, window_end), 3),
        "coverage_active": round(n / n_hours(eff_start, last + HOUR), 3),
        "coverage_window": round(n / n_hours(window_start, window_end), 3),
        "max_gap_h": gaps[0][0] if gaps else 0,
        "n_gaps": len(gaps),
        "missing_internal_h": sum(g[0] for g in gaps),
        "tail_gap_h": n_hours(last + HOUR, window_end),
        "top_gaps": [{"from_utc": iso(a), "to_utc": iso(b), "hours": m} for m, a, b in gaps[:top_k]],
        "monthly": monthly,
    }


@dataclass
class StationReport:
    source: str
    station_id: str
    name: str
    lat: float | None
    lon: float | None
    distance_km: float | None
    owner: str | None = None
    provider: str | None = None
    is_monitor: bool | None = None
    pollutants: list[str] = field(default_factory=list)
    weather_vars: list[str] = field(default_factory=list)
    first_seen_utc: str | None = None
    last_seen_utc: str | None = None
    staleness_h: float | None = None
    pm25_sensor_id: int | None = None
    n_hours: int | None = None
    eff_start_utc: str | None = None
    coverage: float | None = None  # = coverage_eff, dùng cho tiêu chí
    coverage_active: float | None = None
    coverage_window: float | None = None
    max_gap_h: int | None = None  # lỗ hổng nội bộ dài nhất
    missing_internal_h: int | None = None
    tail_gap_h: int | None = None
    top_gaps: list[dict] = field(default_factory=list)
    monthly: list[dict] = field(default_factory=list)
    checks: dict[str, bool | None] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def passes_hard_checks(self) -> bool:
        hard = [self.checks.get(k) for k in ("coverage", "max_gap", "fresh")]
        return all(v is True for v in hard)


# --------------------------------------------------------------------------- #
# OpenAQ v3
# --------------------------------------------------------------------------- #
def _openaq_paged(http: Http, url: str, params: dict, headers: dict, label: str, limit: int = 1000) -> list[dict]:
    out: list[dict] = []
    for page in range(1, 21):
        data = http.get_json(url, params={**params, "limit": limit, "page": page}, headers=headers, label=f"{label}_p{page}")
        results = data.get("results") or []
        out.extend(results)
        if len(results) < limit:
            break
    return out


def _openaq_pm25_hours(http: Http, sensor_id: int, start: datetime, end: datetime, headers: dict):
    hours: set[datetime] = set()
    negatives = 0
    limit = 1000
    max_pages = math.ceil((end - start) / HOUR / limit) + 2
    for page in range(1, max_pages + 1):
        data = http.get_json(
            f"{OPENAQ_BASE}/sensors/{sensor_id}/hours",
            params={"datetime_from": iso(start), "datetime_to": iso(end), "limit": limit, "page": page},
            headers=headers,
            label=f"openaq_sensor_{sensor_id}_hours_p{page}",
        )
        results = data.get("results") or []
        for r in results:
            value = r.get("value")
            ts = ((r.get("period") or {}).get("datetimeFrom") or {}).get("utc")
            if value is None or ts is None:
                continue
            if value < 0:  # QA sẽ loại -> không tính vào độ phủ
                negatives += 1
                continue
            hours.add(floor_hour(parse_utc(ts)))
        if len(results) < limit:
            break
    return hours, negatives


def _openaq_location_report(loc: dict, now: datetime, window_start: datetime, days: int) -> StationReport:
    coords = loc.get("coordinates") or {}
    lat, lon = coords.get("latitude"), coords.get("longitude")
    dist = haversine_km(HANOI_CENTER, (lat, lon)) if lat is not None and lon is not None else None
    sensors = loc.get("sensors") or []
    params = sorted({(s.get("parameter") or {}).get("name") for s in sensors} - {None})
    pm25 = next((s for s in sensors if (s.get("parameter") or {}).get("name") == "pm25"), None)
    last = (loc.get("datetimeLast") or {}).get("utc")
    first = (loc.get("datetimeFirst") or {}).get("utc")

    rep = StationReport(
        source="openaq",
        station_id=str(loc.get("id")),
        name=loc.get("name") or "?",
        lat=lat,
        lon=lon,
        distance_km=round(dist, 1) if dist is not None else None,
        owner=(loc.get("owner") or {}).get("name"),
        provider=(loc.get("provider") or {}).get("name"),
        is_monitor=loc.get("isMonitor"),
        pollutants=params,
        first_seen_utc=first,
        last_seen_utc=last,
        staleness_h=round((now - parse_utc(last)) / HOUR, 1) if last else None,
        pm25_sensor_id=pm25.get("id") if pm25 else None,
    )
    if pm25 is None:
        rep.notes.append("không có sensor PM2.5")
    elif last and parse_utc(last) < window_start:
        rep.notes.append(f"ngừng cập nhật trước cửa sổ {days} ngày")
    return rep


def probe_openaq(http: Http, api_key: str, args, now: datetime) -> list[StationReport]:
    headers = {"X-API-Key": api_key}
    window_end = floor_hour(now)
    window_start = window_end - timedelta(days=args.days)

    if args.locations:
        # Chế độ soi trạm cụ thể: không lọc bán kính, không giới hạn --max-stations.
        print(f"  Lấy {len(args.locations)} location theo id: {', '.join(map(str, args.locations))}")
        locations = []
        for loc_id in args.locations:
            try:
                data = http.get_json(f"{OPENAQ_BASE}/locations/{loc_id}", headers=headers, label=f"openaq_location_{loc_id}")
            except ApiError as e:
                print(f"  LỖI location {loc_id}: {e}")
                continue
            locations.extend(data.get("results") or [])
        reports = [_openaq_location_report(loc, now, window_start, args.days) for loc in locations]
        to_probe = [r for r in reports if r.pm25_sensor_id is not None]
    else:
        lat_min, lon_min, lat_max, lon_max = bbox_around(HANOI_CENTER, args.radius_km)
        print("  Lấy danh sách location trong bbox Hà Nội...")
        locations = _openaq_paged(
            http,
            f"{OPENAQ_BASE}/locations",
            {"bbox": f"{lon_min:.4f},{lat_min:.4f},{lon_max:.4f},{lat_max:.4f}"},
            headers,
            "openaq_locations_bbox",
        )
        if not locations:
            print("  bbox không trả location nào -> thử iso=VN rồi lọc theo khoảng cách")
            locations = _openaq_paged(http, f"{OPENAQ_BASE}/locations", {"iso": "VN"}, headers, "openaq_locations_vn")
        print(f"  -> {len(locations)} location")
        reports = [
            _openaq_location_report(loc, now, window_start, args.days)
            for loc in locations
            if not loc.get("isMobile")
        ]
        reports = [r for r in reports if r.distance_km is None or r.distance_km <= args.radius_km]
        reports.sort(key=lambda r: (r.distance_km is None, r.distance_km or 0))
        candidates = [r for r in reports if r.pm25_sensor_id is not None and not r.notes]
        to_probe = candidates[: args.max_stations]
        if len(candidates) > len(to_probe):
            print(f"  (bỏ qua {len(candidates) - len(to_probe)} trạm xa hơn, tăng --max-stations nếu cần)")

    for i, rep in enumerate(to_probe, 1):
        print(f"  [{i}/{len(to_probe)}] PM2.5 theo giờ: {rep.name} (sensor {rep.pm25_sensor_id})")
        try:
            hours, negatives = _openaq_pm25_hours(http, rep.pm25_sensor_id, window_start, window_end, headers)
        except ApiError as e:
            rep.notes.append(str(e))
            continue
        if negatives:
            rep.notes.append(f"{negatives} giá trị âm (đã loại)")
        station_first = parse_utc(rep.first_seen_utc) if rep.first_seen_utc else None
        stats = hourly_stats(hours, window_start, window_end, station_first)
        if not stats:
            rep.n_hours = 0
            rep.notes.append("không có giờ nào có dữ liệu trong cửa sổ")
            continue
        rep.n_hours = stats["n_hours"]
        rep.eff_start_utc = stats["eff_start_utc"]
        rep.coverage = stats["coverage_eff"]
        rep.coverage_active = stats["coverage_active"]
        rep.coverage_window = stats["coverage_window"]
        rep.max_gap_h = stats["max_gap_h"]
        rep.missing_internal_h = stats["missing_internal_h"]
        rep.tail_gap_h = stats["tail_gap_h"]
        rep.top_gaps = stats["top_gaps"]
        rep.monthly = stats["monthly"]

    for rep in reports:
        rep.checks = {
            "coverage": None if rep.coverage is None else rep.coverage >= args.min_coverage,
            "max_gap": None if rep.max_gap_h is None else rep.max_gap_h < args.max_gap_h,
            "fresh": None if rep.staleness_h is None else rep.staleness_h <= args.max_staleness_h,
            "monitor": rep.is_monitor,
        }
    return reports


# --------------------------------------------------------------------------- #
# WAQI
# --------------------------------------------------------------------------- #
def probe_waqi(http: Http, token: str, args, now: datetime) -> list[StationReport]:
    lat_min, lon_min, lat_max, lon_max = bbox_around(HANOI_CENTER, args.radius_km)
    print("  Lấy danh sách trạm trong bbox Hà Nội (map/bounds)...")
    data = http.get_json(
        f"{WAQI_BASE}/map/bounds/",
        params={"latlng": f"{lat_min:.4f},{lon_min:.4f},{lat_max:.4f},{lon_max:.4f}", "token": token},
        label="waqi_map_bounds",
    )
    if data.get("status") != "ok":
        raise ApiError(f"WAQI map/bounds trả status={data.get('status')}: {data.get('data')}")

    stations = []
    for st in data.get("data") or []:
        lat, lon = st.get("lat"), st.get("lon")
        dist = haversine_km(HANOI_CENTER, (lat, lon)) if lat is not None and lon is not None else None
        if dist is not None and dist > args.radius_km:
            continue
        stations.append((dist, st))
    stations.sort(key=lambda x: (x[0] is None, x[0] or 0))
    print(f"  -> {len(stations)} trạm")
    if len(stations) > args.max_stations:
        print(f"  (chỉ lấy feed {args.max_stations} trạm gần nhất, tăng --max-stations nếu cần)")

    reports: list[StationReport] = []
    for i, (dist, st) in enumerate(stations[: args.max_stations], 1):
        uid = st.get("uid")
        name = (st.get("station") or {}).get("name") or "?"
        print(f"  [{i}/{min(len(stations), args.max_stations)}] feed @{uid}: {name}")
        rep = StationReport(
            source="waqi",
            station_id=str(uid),
            name=name,
            lat=st.get("lat"),
            lon=st.get("lon"),
            distance_km=round(dist, 1) if dist is not None else None,
            provider="WAQI",
        )
        reports.append(rep)
        try:
            feed = http.get_json(f"{WAQI_BASE}/feed/@{uid}/", params={"token": token}, label=f"waqi_feed_{uid}")
        except ApiError as e:
            rep.notes.append(str(e))
            continue
        if feed.get("status") != "ok":
            rep.notes.append(f"feed status={feed.get('status')}: {feed.get('data')}")
            continue

        d = feed.get("data") or {}
        iaqi = d.get("iaqi") or {}
        rep.pollutants = sorted(k for k in iaqi if k in WAQI_POLLUTANTS)
        rep.weather_vars = sorted(k for k in iaqi if k not in WAQI_POLLUTANTS)
        attributions = [a.get("name") for a in d.get("attributions") or [] if a.get("name")]
        rep.owner = "; ".join(attributions) or None

        # Dùng time.iso (có offset); time.v của WAQI là giờ địa phương giả làm epoch, dễ lệch 7h.
        t_iso = (d.get("time") or {}).get("iso")
        if t_iso:
            last = parse_utc(t_iso)
            rep.last_seen_utc = iso(last)
            rep.staleness_h = round((now - last) / HOUR, 1)
        else:
            rep.notes.append("không có time.iso")
        if "pm25" not in iaqi:
            rep.notes.append("không có PM2.5")

    for rep in reports:
        rep.checks = {
            "coverage": None,  # free API không có lịch sử
            "max_gap": None,
            "fresh": None if rep.staleness_h is None else rep.staleness_h <= args.max_staleness_h,
            "monitor": None,  # tự đọc cột owner (attributions)
        }
    return reports


# --------------------------------------------------------------------------- #
# Open-Meteo (feature, không phải ground truth)
# --------------------------------------------------------------------------- #
def _first_last_non_null(times: list[str], values: list) -> tuple[str | None, str | None, int]:
    idx = [i for i, v in enumerate(values) if v is not None]
    if not idx:
        return None, None, 0
    return times[idx[0]], times[idx[-1]], len(idx)


def probe_openmeteo(http: Http, points: list[tuple[str, float, float]], now: datetime) -> list[dict]:
    rows = []
    for name, lat, lon in points:
        row: dict = {"point": name, "lat": lat, "lon": lon}
        common = {"latitude": lat, "longitude": lon, "past_days": 1, "forecast_days": 2, "timezone": "UTC"}
        key = f"{lat:.3f}_{lon:.3f}"
        try:
            aq = http.get_json(OPENMETEO_AQ_URL, params={**common, "hourly": OPENMETEO_AQ_VARS}, label=f"openmeteo_aq_{key}")
            h = aq.get("hourly") or {}
            first, last, n = _first_last_non_null(h.get("time") or [], h.get("pm2_5") or [])
            row["aq_grid"] = (aq.get("latitude"), aq.get("longitude"))
            row["aq_pm25_hours"] = n
            row["aq_pm25_last_utc"] = last
            row["aq_horizon_h"] = (
                round((parse_utc(last + "Z") - now) / HOUR) if last else None
            )
            row["aq_vars_missing"] = [v for v in OPENMETEO_AQ_VARS.split(",") if v not in h]
        except ApiError as e:
            row["aq_error"] = str(e)
        try:
            wx = http.get_json(
                OPENMETEO_WEATHER_URL, params={**common, "hourly": OPENMETEO_WX_VARS}, label=f"openmeteo_wx_{key}"
            )
            h = wx.get("hourly") or {}
            row["wx_grid"] = (wx.get("latitude"), wx.get("longitude"))
            row["wx_vars_missing"] = [v for v in OPENMETEO_WX_VARS.split(",") if v not in h]
        except ApiError as e:
            row["wx_error"] = str(e)
        rows.append(row)
    return rows


# --------------------------------------------------------------------------- #
# In kết quả
# --------------------------------------------------------------------------- #
def _yn(v: bool | None) -> str:
    return "-" if v is None else ("Y" if v else "N")


def _num(v, fmt: str) -> str:
    return "-" if v is None else format(v, fmt)


def _cut(s: str | None, n: int) -> str:
    s = s or "-"
    return s if len(s) <= n else s[: n - 1] + "…"


def print_table(headers: list[str], rows: list[list[str]]) -> None:
    if not rows:
        print("  (không có dòng nào)")
        return
    widths = [max(len(h), *(len(r[i]) for r in rows)) for i, h in enumerate(headers)]
    line = "  " + "  ".join(h.ljust(w) for h, w in zip(headers, widths))
    print(line)
    print("  " + "  ".join("-" * w for w in widths))
    for r in rows:
        print("  " + "  ".join(c.ljust(w) for c, w in zip(r, widths)))


def print_station_reports(reports: list[StationReport]) -> None:
    rows = [
        [
            r.station_id,
            _cut(r.name, 30),
            _num(r.distance_km, ".1f"),
            _cut(r.owner or r.provider, 28),
            _yn(r.is_monitor),
            (r.eff_start_utc or "-")[:10],
            _num(None if r.coverage is None else r.coverage * 100, ".1f"),
            _num(None if r.coverage_active is None else r.coverage_active * 100, ".1f"),
            _num(r.max_gap_h, "d"),
            _num(r.staleness_h, ".1f"),
            _yn(r.checks.get("coverage")) + _yn(r.checks.get("max_gap")) + _yn(r.checks.get("fresh")),
            _cut(",".join(r.pollutants), 26),
            _cut("; ".join(r.notes), 40),
        ]
        for r in reports
    ]
    print_table(
        ["id", "tên", "km", "chủ sở hữu", "mon", "từ", "phủ%", "phủ_chạy%", "gap_h", "trễ_h", "C/G/F", "chất đo", "ghi chú"],
        rows,
    )
    print("  từ = đầu cửa sổ hiệu dụng (max(đầu cửa sổ, ngày trạm bắt đầu)); phủ% tính trên [từ, hiện tại),")
    print("  phủ_chạy% tính trên [từ, giờ cuối có dữ liệu]; gap_h = lỗ hổng nội bộ dài nhất (không tính đuôi).")
    print("  C/G/F = độ phủ / lỗ hổng / độ tươi đạt ngưỡng (Y/N, '-' = không kiểm được)")


def print_monthly_matrix(reports: list[StationReport]) -> None:
    """Bảng tháng × trạm, ô = % giờ có dữ liệu trong phần tháng nằm trong cửa sổ hiệu dụng."""
    months = sorted({m["month"] for r in reports for m in r.monthly})
    if not months:
        print("  (không có dữ liệu)")
        return
    by_station = [{m["month"]: m for m in r.monthly} for r in reports]
    rows = []
    for month in months:
        row = [month]
        for d in by_station:
            m = d.get(month)
            if m is None:
                row.append("")
            else:
                pct = f"{m['coverage'] * 100:.0f}" if m["coverage"] is not None else "-"
                row.append(f"{pct} ({m['expected'] - m['observed']}h)")
        rows.append(row)
    print_table(["tháng UTC"] + [f"{r.station_id} {_cut(r.name, 14)}" for r in reports], rows)
    print("  ô = % giờ có dữ liệu (số giờ thiếu); trống = trước khi trạm hoạt động / ngoài cửa sổ")


def print_top_gaps(reports: list[StationReport]) -> None:
    for r in reports:
        print(f"  {r.station_id} {r.name}: {r.missing_internal_h}h thiếu nội bộ, đuôi {r.tail_gap_h}h")
        for g in r.top_gaps:
            print(f"    {g['from_utc'][:16]} -> {g['to_utc'][:16]} UTC  {g['hours']:>5}h  (~{g['hours'] / 24:.1f} ngày)")
        if not r.top_gaps:
            print("    (không có lỗ hổng nội bộ)")


def cross_match(openaq: list[StationReport], waqi: list[StationReport], max_km: float = 2.0) -> list[tuple]:
    pairs = []
    for a in openaq:
        if a.lat is None or a.lon is None:
            continue
        best = None
        for w in waqi:
            if w.lat is None or w.lon is None:
                continue
            d = haversine_km((a.lat, a.lon), (w.lat, w.lon))
            if best is None or d < best[0]:
                best = (d, w)
        if best and best[0] <= max_km:
            pairs.append((a, best[1], round(best[0], 2)))
    return pairs


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Probe nguồn dữ liệu chất lượng không khí Hà Nội.")
    p.add_argument("--sources", nargs="+", choices=["openaq", "waqi", "openmeteo"], default=["openaq", "waqi", "openmeteo"])
    p.add_argument("--days", type=int, default=90, help="cửa sổ tính độ phủ (ngày)")
    p.add_argument("--radius-km", type=float, default=30.0, help="bán kính quanh Hồ Hoàn Kiếm")
    p.add_argument("--max-stations", type=int, default=15, help="số trạm tối đa probe sâu mỗi nguồn")
    p.add_argument(
        "--locations", type=int, nargs="+", default=None,
        help="chỉ soi các OpenAQ location id này (bỏ qua tìm theo bán kính), vd: 4946812 6123215",
    )
    p.add_argument("--min-coverage", type=float, default=0.85)
    p.add_argument("--max-gap-h", type=int, default=72)
    p.add_argument("--max-staleness-h", type=float, default=3.0)
    p.add_argument("--min-interval", type=float, default=1.1, help="giây giữa 2 request (OpenAQ ~60 req/phút)")
    p.add_argument("--dump-raw", action="store_true", help="lưu JSON gốc vào data/probe/raw/")
    p.add_argument("--out", type=Path, default=None, help="file JSON báo cáo (mặc định data/probe/probe_<giờ>.json)")
    return p.parse_args()


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    load_dotenv(ROOT / ".env")
    args = parse_args()
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%MZ")
    out_dir = ROOT / "data" / "probe"
    http = Http(args.min_interval, out_dir / "raw" / stamp if args.dump_raw else None)

    print(f"AirPulse probe – {iso(now)} – bán kính {args.radius_km:g} km, cửa sổ {args.days} ngày")
    report: dict = {"run_at_utc": iso(now), "args": {k: str(v) for k, v in vars(args).items()}, "errors": []}
    openaq_reports: list[StationReport] = []
    waqi_reports: list[StationReport] = []

    if "openaq" in args.sources:
        print("\n== OpenAQ v3 ==")
        key = os.getenv("OPENAQ_API_KEY")
        if not key:
            print("  Bỏ qua: thiếu OPENAQ_API_KEY trong .env (đăng ký ở explore.openaq.org)")
        else:
            try:
                openaq_reports = probe_openaq(http, key, args, now)
                print()
                print_station_reports(openaq_reports)
                detailed = [r for r in openaq_reports if r.monthly]
                if detailed:
                    print("\n== OpenAQ: độ phủ PM2.5 theo tháng ==")
                    print_monthly_matrix(detailed)
                    print("\n== OpenAQ: top 5 lỗ hổng nội bộ ==")
                    print_top_gaps(detailed)
            except ApiError as e:
                print(f"  LỖI: {e}")
                report["errors"].append(str(e))

    if "waqi" in args.sources:
        print("\n== WAQI (real-time) ==")
        token = os.getenv("WAQI_TOKEN")
        if not token:
            print("  Bỏ qua: thiếu WAQI_TOKEN trong .env (xin token ở aqicn.org/data-platform/token)")
        else:
            try:
                waqi_reports = probe_waqi(http, token, args, now)
                print()
                print_station_reports(waqi_reports)
                print("  Lưu ý: WAQI free chỉ có real-time -> độ phủ/lỗ hổng phải đo bằng cách thu vài ngày,")
                print("  hoặc xin lịch sử qua form data-platform. Giá trị là AQI con, không phải µg/m³.")
            except ApiError as e:
                print(f"  LỖI: {e}")
                report["errors"].append(str(e))

    if "openmeteo" in args.sources:
        print("\n== Open-Meteo (feature: CAMS + thời tiết) ==")
        candidates = [r for r in openaq_reports + waqi_reports if r.lat is not None and r.lon is not None and r.passes_hard_checks()]
        if not candidates:  # không ai đạt đủ -> vẫn thử ô lưới cho các trạm có dữ liệu / còn tươi
            candidates = [r for r in openaq_reports if r.lat is not None and r.n_hours] + [
                r for r in waqi_reports if r.lat is not None and r.checks.get("fresh")
            ]
        points = [("Hồ Hoàn Kiếm", *HANOI_CENTER)] + [
            (f"{r.source}:{r.station_id} {r.name}", r.lat, r.lon) for r in candidates[:8]
        ]
        rows = probe_openmeteo(http, points, now)
        report["openmeteo"] = rows
        print_table(
            ["điểm", "ô lưới CAMS", "giờ PM2.5", "dự báo tới (h)", "ô lưới thời tiết", "biến thiếu / lỗi"],
            [
                [
                    _cut(r["point"], 36),
                    str(r.get("aq_grid", "-")),
                    _num(r.get("aq_pm25_hours"), "d"),
                    _num(r.get("aq_horizon_h"), "d"),
                    str(r.get("wx_grid", "-")),
                    _cut(
                        r.get("aq_error") or r.get("wx_error")
                        or ",".join(r.get("aq_vars_missing", []) + r.get("wx_vars_missing", [])),
                        50,
                    ),
                ]
                for r in rows
            ],
        )
        cells = {r["aq_grid"] for r in rows if r.get("aq_grid")}
        print(f"  -> {len(rows)} điểm rơi vào {len(cells)} ô lưới CAMS khác nhau")

    if openaq_reports and waqi_reports:
        print("\n== Trạm trùng nhau giữa OpenAQ và WAQI (<= 2 km) ==")
        pairs = cross_match(openaq_reports, waqi_reports)
        print_table(
            ["openaq", "waqi", "km"],
            [[f"{a.station_id} {_cut(a.name, 28)}", f"{w.station_id} {_cut(w.name, 28)}", str(d)] for a, w, d in pairs],
        )
        report["cross_match"] = [{"openaq": a.station_id, "waqi": w.station_id, "km": d} for a, w, d in pairs]

    print("\n== Ứng viên đạt đủ 3 tiêu chí cứng (OpenAQ) ==")
    winners = sorted(
        (r for r in openaq_reports if r.passes_hard_checks()),
        key=lambda r: (not r.is_monitor, -(r.coverage or 0), r.distance_km or 0),
    )
    if winners:
        for r in winners:
            tag = "monitor" if r.is_monitor else "sensor"
            print(
                f"  - {r.station_id} {r.name} [{tag}] từ {r.eff_start_utc[:10]}, phủ {r.coverage * 100:.1f}%, "
                f"gap {r.max_gap_h}h, chủ: {r.owner}"
            )
    elif not openaq_reports:
        print("  Không có kết quả OpenAQ (thiếu key hoặc lỗi API, xem phía trên).")
    else:
        print("  Không trạm nào đạt đủ. Trạm có dữ liệu trượt tiêu chí nào:")
        for r in openaq_reports:
            if not r.n_hours:
                continue
            fails = []
            if r.checks.get("coverage") is False:
                fails.append(f"phủ {r.coverage * 100:.1f}% < {args.min_coverage * 100:.0f}%")
            if r.checks.get("max_gap") is False:
                fails.append(f"gap {r.max_gap_h}h >= {args.max_gap_h}h")
            if r.checks.get("fresh") is False:
                fails.append(f"trễ {r.staleness_h}h > {args.max_staleness_h:g}h")
            print(f"  - {r.station_id} {r.name}: {'; '.join(fails)}")

    report["openaq"] = [asdict(r) for r in openaq_reports]
    report["waqi"] = [asdict(r) for r in waqi_reports]
    out = args.out or out_dir / f"probe_{stamp}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"\nĐã ghi báo cáo: {out.relative_to(ROOT) if out.is_relative_to(ROOT) else out} ({http.n_requests} request)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
