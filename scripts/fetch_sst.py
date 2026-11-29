#!/usr/bin/env python3
"""
原発近海 海水温モニター - 自動データ取得・静的JSON生成スクリプト

NOAA ERDDAP (coastwatch.pfeg.noaa.gov) から
  - NOAA OISST v2.1 (0.25度グリッド, 1981-09-01〜)
  - GHRSST MUR (0.01度=約1kmグリッド, 2002-06-01〜)
の日次海水温データを取得し、GitHub Pages 向けの静的 JSON ファイルを生成します。

特徴:
  - 確定済みの過去データ (history.json) と直近データ (recent.json) に分離
  - 毎日の自動更新では直近21日分のみ差分取得して recent.json だけを更新
  - recent.json は 1日1行フォーマットで Git 履歴の肥大化を最小限に抑制
  - 新規地点が plants.json に追加された場合は自動で全期間を取得
  - Python 3 標準ライブラリのみで動作（追加パッケージ不要）

使い方:
  python scripts/fetch_sst.py                       # 全ソース・全地点を差分更新
  python scripts/fetch_sst.py --source oisst        # OISST のみ更新
  python scripts/fetch_sst.py --plant tomari,genkai # 指定地点のみ更新
  python scripts/fetch_sst.py --full                # 全期間を再取得
  python scripts/fetch_sst.py --migrate-cache sst_cache  # 旧ローカルキャッシュから移行
"""

import argparse
import json
import math
import os
import socket
import sys
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone

socket.setdefaulttimeout(90)

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PLANTS_PATH = os.path.join(ROOT_DIR, "plants.json")
DATA_DIR = os.path.join(ROOT_DIR, "docs", "data")
MANIFEST_PATH = os.path.join(DATA_DIR, "manifest.json")

RECENT_REFRESH_DAYS = 21  # 直近21日分はNRT→確定版への上書きのため毎回再取得
ROLLOVER_JAN_DAY = 20     # 1月20日以降になったら前年分を確定済み history.json に統合

DATA_SOURCES = {
    "oisst": {
        "label": "NOAA OISST v2.1（0.25度グリッド, 1981年9月〜）",
        "short_label": "NOAA OISST v2.1",
        "resolution_deg": 0.25,
        "search_step_deg": 0.25,
        "search_max_ring": 6,
        "dataset_start": "1981-09-01",
        "sst_var": "sst",
        "has_zlev": True,
        "units": "celsius",
        "endpoints": [
            {
                "name": "CoastWatch ERDDAP（経度 ±180表記, final）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/ncdcOisst21Agg_LonPM180.csv",
                "lon_mode": "pm180",
            },
            {
                "name": "CoastWatch ERDDAP（経度 0-360表記, final）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/ncdcOisst21Agg.csv",
                "lon_mode": "0-360",
            },
            {
                "name": "CoastWatch ERDDAP（NRT/準リアルタイム版）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/ncdcOisst21NrtAgg.csv",
                "lon_mode": "pm180",
            },
        ],
    },
    "mur": {
        "label": "GHRSST MUR（0.01度=約1kmグリッド, 2002年6月〜）",
        "short_label": "GHRSST MUR",
        "resolution_deg": 0.01,
        "search_step_deg": 0.02,
        "search_max_ring": 10,
        "dataset_start": "2002-06-01",
        "sst_var": "analysed_sst",
        "has_zlev": False,
        "units": "celsius",
        "endpoints": [
            {
                "name": "CoastWatch ERDDAP（MUR, 経度 ±180表記）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/jplMURSST41.csv",
                "lon_mode": "pm180",
            },
        ],
    },
}


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def to360(lon):
    return lon + 360.0 if lon < 0 else lon


def load_plants():
    with open(PLANTS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def rollover_cutoff_iso(today=None):
    """確定済み history.json に含める最大日付（YYYY-MM-DD）を返す。"""
    if today is None:
        today = date.today()
    if (today.month, today.day) >= (1, ROLLOVER_JAN_DAY):
        return f"{today.year - 1}-12-31"
    return f"{today.year - 2}-12-31"


def build_url(endpoint, source, lat, lon, start_iso, end_iso, use_last_for_end=False):
    use_lon = to360(lon) if endpoint["lon_mode"] == "0-360" else lon
    end_part = "(last)" if use_last_for_end else f"({end_iso}T00:00:00Z)"
    sst_var = source["sst_var"]
    zlev_part = "[(0.0)]" if source.get("has_zlev") else ""
    return (
        f"{endpoint['base']}?{sst_var}"
        f"[({start_iso}T00:00:00Z):1:{end_part}]"
        f"{zlev_part}"
        f"[({lat:.4f}):1:({lat:.4f})]"
        f"[({use_lon:.4f}):1:({use_lon:.4f})]"
    )


def parse_erddap_csv(text, sst_var="sst", units="celsius"):
    lines = text.strip().split("\n")
    if len(lines) < 3:
        return [], None, None

    header = [h.strip().strip('"') for h in lines[0].split(",")]
    try:
        time_idx = header.index("time")
    except ValueError:
        time_idx = 0
    try:
        sst_idx = header.index(sst_var)
    except ValueError:
        sst_idx = len(header) - 1
    try:
        lat_idx = header.index("latitude")
    except ValueError:
        lat_idx = None
    try:
        lon_idx = header.index("longitude")
    except ValueError:
        lon_idx = None

    out = []
    actual_lat = None
    actual_lon = None
    for line in lines[2:]:
        if not line.strip():
            continue
        parts = line.split(",")
        if len(parts) <= max(time_idx, sst_idx):
            continue
        time_str = parts[time_idx].strip().strip('"')
        raw_val = parts[sst_idx].strip().strip('"')

        if actual_lat is None and lat_idx is not None and len(parts) > lat_idx:
            try:
                actual_lat = float(parts[lat_idx].strip().strip('"'))
            except ValueError:
                pass
        if actual_lon is None and lon_idx is not None and len(parts) > lon_idx:
            try:
                actual_lon = float(parts[lon_idx].strip().strip('"'))
            except ValueError:
                pass

        if raw_val == "" or raw_val.lower() in ("nan", "inf", "-inf", "infinity", "-infinity"):
            continue
        try:
            sst = float(raw_val)
        except ValueError:
            continue
        if math.isnan(sst) or math.isinf(sst):
            continue
        if units == "kelvin":
            sst = sst - 273.15
        out.append([time_str[:10], round(sst, 3)])

    return out, actual_lat, actual_lon


def fetch_chunk(lat, lon, start_iso, end_iso, source, retries=3, use_last_for_end=False):
    attempts = []
    for endpoint in source["endpoints"]:
        for try_last in ([use_last_for_end] if use_last_for_end else [False, True]):
            url = build_url(endpoint, source, lat, lon, start_iso, end_iso, use_last_for_end=try_last)
            for attempt_num in range(retries + 1):
                try:
                    req = urllib.request.Request(
                        url,
                        headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"},
                    )
                    with urllib.request.urlopen(req, timeout=90) as resp:
                        text = resp.read().decode("utf-8", errors="replace")
                        data, actual_lat, actual_lon = parse_erddap_csv(
                            text, sst_var=source["sst_var"], units=source["units"]
                        )
                        return data, endpoint["name"], actual_lat, actual_lon
                except urllib.error.HTTPError as e:
                    body = e.read().decode("utf-8", errors="replace")[:300]
                    attempts.append(
                        f"[{endpoint['name']}{' (last)' if try_last else ''}] HTTP {e.code} {e.reason}: {body}"
                    )
                    if "Currently unknown datasetID" in body:
                        break
                    if "axis minimum" in body or "axis maximum" in body:
                        break
                    if e.code in (429, 503, 502, 504) and attempt_num < retries:
                        time.sleep(3 * (attempt_num + 1))
                        continue
                    break
                except Exception as e:
                    attempts.append(
                        f"[{endpoint['name']}{' (last)' if try_last else ''}] {type(e).__name__}: {e}"
                    )
                    if attempt_num < retries:
                        time.sleep(2 * (attempt_num + 1))
                        continue
                    break
    raise RuntimeError("\n".join(attempts))


def build_date_chunks(start_iso, end_iso, dataset_start, max_years=2):
    anchor_y, anchor_m, anchor_d = map(int, dataset_start.split("-"))
    anchor = date(anchor_y, anchor_m, anchor_d)

    y0, m0, d0 = map(int, start_iso.split("-"))
    y1, m1, d1 = map(int, end_iso.split("-"))
    start = date(y0, m0, d0)
    end = date(y1, m1, d1)

    grid_start = anchor
    chunks = []
    while grid_start <= end:
        try:
            grid_end = grid_start.replace(year=grid_start.year + max_years) - timedelta(days=1)
        except ValueError:
            grid_end = grid_start.replace(year=grid_start.year + max_years, day=28) - timedelta(days=1)

        if grid_end >= start:
            chunk_start = max(grid_start, start)
            chunk_end = min(grid_end, end)
            chunks.append((chunk_start.isoformat(), chunk_end.isoformat()))

        grid_start = grid_end + timedelta(days=1)

    return chunks


def probe_has_data(lat, lon, source):
    end = date.today() - timedelta(days=370)
    start = end - timedelta(days=20)
    try:
        data, _, f_lat, f_lon = fetch_chunk(
            lat, lon, start.isoformat(), end.isoformat(), source=source, retries=1
        )
        return len(data) > 0, f_lat, f_lon
    except RuntimeError:
        return False, None, None


def find_nearby_ocean_point(lat, lon, source):
    step = source.get("search_step_deg", source.get("resolution_deg", 0.25))
    max_ring = source.get("search_max_ring", 6)
    log(f"  陸地判定: ({lat:.4f}, {lon:.4f}) は欠測のみのため近隣の海上格子点を探索中...")
    offsets = []
    for dlat in range(-max_ring, max_ring + 1):
        for dlon in range(-max_ring, max_ring + 1):
            if dlat == 0 and dlon == 0:
                continue
            offsets.append((dlat, dlon))

    lon_scale = math.cos(math.radians(lat))
    offsets.sort(key=lambda o: (o[0] ** 2) + ((o[1] * lon_scale) ** 2))

    for dlat, dlon in offsets:
        try_lat = lat + dlat * step
        try_lon = lon + dlon * step
        has_data, f_lat, f_lon = probe_has_data(try_lat, try_lon, source=source)
        if has_data:
            res_lat = f_lat if f_lat is not None else try_lat
            res_lon = f_lon if f_lon is not None else try_lon
            log(f"  -> 近隣の海上格子点を発見: ({res_lat:.4f}, {res_lon:.4f})")
            return res_lat, res_lon
    log(f"  -> 近隣探索失敗（{len(offsets)}候補すべて欠測）")
    return None, None


def plant_data_dir(source_id, plant_id):
    return os.path.join(DATA_DIR, source_id, plant_id)


def load_json_if_exists(path):
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return None


def serialize_compact_payload(payload):
    """history.json 用: 容量最小のコンパクト JSON"""
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"


def serialize_line_friendly_payload(payload):
    """recent.json 用: data 配列を 1日1行 で書き出し Git 差分を最小化"""
    meta = {k: v for k, v in payload.items() if k != "data"}
    lines = ["{"]
    for k, v in meta.items():
        lines.append(f'  {json.dumps(k, ensure_ascii=False)}: {json.dumps(v, ensure_ascii=False)},')
    data = payload.get("data", [])
    if not data:
        lines.append('  "data": []')
    else:
        lines.append('  "data": [')
        last_idx = len(data) - 1
        for i, row in enumerate(data):
            comma = "," if i < last_idx else ""
            lines.append(f'    [{json.dumps(row[0])},{row[1]}]{comma}')
        lines.append("  ]")
    lines.append("}")
    return "\n".join(lines) + "\n"


def write_if_changed(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                if f.read() == content:
                    return False
        except OSError:
            pass
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    return True


def load_existing_series(source_id, plant):
    """既存の history.json / recent.json を読み込んで統合する。座標が変わっていたらリセット。"""
    pdir = plant_data_dir(source_id, plant["id"])
    hist = load_json_if_exists(os.path.join(pdir, "history.json"))
    rec = load_json_if_exists(os.path.join(pdir, "recent.json"))

    records = {}
    actual_lat = None
    actual_lon = None
    used_endpoint = None

    for part in (hist, rec):
        if not part:
            continue
        req_lat = part.get("requestedLat")
        req_lon = part.get("requestedLon")
        if req_lat is not None and req_lon is not None:
            if abs(req_lat - plant["lat"]) > 0.0005 or abs(req_lon - plant["lon"]) > 0.0005:
                log(f"  座標変更を検出 ({req_lat},{req_lon}) -> ({plant['lat']},{plant['lon']})。全期間を再取得します。")
                return {}, None, None, None
        if part.get("actualLat") is not None:
            actual_lat = part["actualLat"]
        if part.get("actualLon") is not None:
            actual_lon = part["actualLon"]
        if part.get("usedEndpoint"):
            used_endpoint = part["usedEndpoint"]
        for row in part.get("data", []):
            if isinstance(row, list) and len(row) == 2:
                records[row[0]] = row[1]
            elif isinstance(row, dict) and "date" in row and "value" in row:
                records[row["date"]] = round(float(row["value"]), 3)

    return records, actual_lat, actual_lon, used_endpoint


def save_split_series(source_id, plant, records, actual_lat, actual_lon, used_endpoint, today=None):
    """records (dict[date -> value]) を history.json と recent.json に分割保存する。変更有無を返す。"""
    cutoff = rollover_cutoff_iso(today)
    sorted_items = sorted(records.items(), key=lambda kv: kv[0])
    hist_data = [[d, v] for d, v in sorted_items if d <= cutoff]
    rec_data = [[d, v] for d, v in sorted_items if d > cutoff]

    pdir = plant_data_dir(source_id, plant["id"])
    base_meta = {
        "source": source_id,
        "plantId": plant["id"],
        "requestedLat": plant["lat"],
        "requestedLon": plant["lon"],
        "actualLat": actual_lat,
        "actualLon": actual_lon,
        "usedEndpoint": used_endpoint,
    }

    changed = False
    if hist_data:
        hist_payload = {**base_meta, "data": hist_data}
        if write_if_changed(os.path.join(pdir, "history.json"), serialize_compact_payload(hist_payload)):
            changed = True

    rec_payload = {**base_meta, "data": rec_data}
    if write_if_changed(os.path.join(pdir, "recent.json"), serialize_line_friendly_payload(rec_payload)):
        changed = True

    return changed


def compute_relocated_note(source, req_lat, req_lon, actual_lat, actual_lon):
    if actual_lat is None or actual_lon is None:
        return None
    grid = source.get("resolution_deg", 0.25)
    displacement = math.hypot(actual_lat - req_lat, actual_lon - req_lon)
    if displacement > grid * 2:
        return (
            f"指定地点（{req_lat:.4f}, {req_lon:.4f}）は海洋データが常に欠測（陸地や内湾に近いため）"
            f"でしたので、近隣の海上地点（{actual_lat:.4f}, {actual_lon:.4f}）のデータを代わりに使用しています。"
        )
    return None


def fetch_range_for_plant(source_id, plant, start_iso, end_iso, query_lat, query_lon, delay=0.4, allow_relocate=True):
    source = DATA_SOURCES[source_id]
    chunks = build_date_chunks(start_iso, end_iso, source["dataset_start"], max_years=2)
    today = date.today()
    y1, m1, d1 = map(int, end_iso.split("-"))
    end_is_recent = (today - date(y1, m1, d1)).days <= 30

    fetched = {}
    actual_lat = None
    actual_lon = None
    used_endpoint = None
    failed_chunks = []

    for i, (cs, ce) in enumerate(chunks):
        use_last = (i == len(chunks) - 1) and end_is_recent
        try:
            rows, ep_name, f_lat, f_lon = fetch_chunk(
                query_lat, query_lon, cs, ce, source=source, use_last_for_end=use_last
            )
            if i == 0 and len(rows) == 0 and allow_relocate:
                new_lat, new_lon = find_nearby_ocean_point(query_lat, query_lon, source=source)
                if new_lat is not None:
                    return fetch_range_for_plant(
                        source_id, plant, start_iso, end_iso, new_lat, new_lon,
                        delay=delay, allow_relocate=False,
                    )
            if f_lat is not None:
                actual_lat = f_lat
            if f_lon is not None:
                actual_lon = f_lon
            used_endpoint = ep_name
            for d, v in rows:
                fetched[d] = v
        except RuntimeError as e:
            log(f"  [WARN] チャンク {cs}〜{ce} 取得失敗: {e}")
            failed_chunks.append((cs, ce))
        if delay > 0 and i < len(chunks) - 1:
            time.sleep(delay)

    return fetched, actual_lat, actual_lon, used_endpoint, failed_chunks


def update_one(source_id, plant, force_full=False, delay=0.4):
    source = DATA_SOURCES[source_id]
    today = date.today()
    end_iso = today.isoformat()

    if force_full:
        records, actual_lat, actual_lon, used_endpoint = {}, None, None, None
    else:
        records, actual_lat, actual_lon, used_endpoint = load_existing_series(source_id, plant)

    if records:
        sorted_dates = sorted(records.keys())
        earliest_date = sorted_dates[0]
        latest_date = sorted_dates[-1]
        # 履歴がデータセット開始年付近から揃っているか確認（途中欠けが無ければ差分取得）
        ds_start_year = int(source["dataset_start"][:4])
        earliest_year = int(earliest_date[:4])
        if earliest_year <= ds_start_year + 2:
            y, m, d = map(int, latest_date.split("-"))
            latest_dt = date(y, m, d)
            inc_start_dt = min(latest_dt - timedelta(days=RECENT_REFRESH_DAYS), today - timedelta(days=RECENT_REFRESH_DAYS))
            ds_y, ds_m, ds_d = map(int, source["dataset_start"].split("-"))
            inc_start_dt = max(inc_start_dt, date(ds_y, ds_m, ds_d))
            start_iso = inc_start_dt.isoformat()
            mode = "差分"
        else:
            start_iso = source["dataset_start"]
            mode = "全期間補完"
    else:
        start_iso = source["dataset_start"]
        mode = "初回全期間"

    query_lat = actual_lat if actual_lat is not None else plant["lat"]
    query_lon = actual_lon if actual_lon is not None else plant["lon"]
    allow_relocate = actual_lat is None

    log(f"[{source_id}] {plant['name']} ({plant['id']}) {mode}取得: {start_iso} 〜 {end_iso}")
    new_rows, f_lat, f_lon, ep_name, failed = fetch_range_for_plant(
        source_id, plant, start_iso, end_iso, query_lat, query_lon,
        delay=delay, allow_relocate=allow_relocate,
    )

    if not new_rows and not records:
        log(f"  [ERROR] {plant['name']} ({source_id}) のデータを1件も取得できませんでした。")
        return False, False

    if new_rows:
        records.update(new_rows)
        if f_lat is not None:
            actual_lat = f_lat
        if f_lon is not None:
            actual_lon = f_lon
        if ep_name:
            used_endpoint = ep_name

    changed = save_split_series(source_id, plant, records, actual_lat, actual_lon, used_endpoint, today=today)
    latest_after = max(records.keys()) if records else "-"
    log(
        f"  -> 完了: 今回取得 {len(new_rows)}日 / 累計 {len(records)}日 (最新: {latest_after})"
        f"{' [更新あり]' if changed else ' [変更なし]'}"
        f"{f' [一部失敗: {len(failed)}チャンク]' if failed else ''}"
    )
    return True, changed


def build_manifest(plants, force_update_timestamp=False):
    existing_manifest = load_json_if_exists(MANIFEST_PATH) or {}

    sources_meta = [
        {
            "id": sid,
            "label": cfg["label"],
            "shortLabel": cfg["short_label"],
            "datasetStart": cfg["dataset_start"],
            "resolutionDeg": cfg["resolution_deg"],
        }
        for sid, cfg in DATA_SOURCES.items()
    ]

    plants_meta = []
    latest_by_source = {}

    for plant in plants:
        entry = {
            "id": plant["id"],
            "name": plant["name"],
            "en": plant.get("en", ""),
            "lat": plant["lat"],
            "lon": plant["lon"],
            "color": plant.get("color", "#3fc1c9"),
            "sources": {},
        }
        for sid, cfg in DATA_SOURCES.items():
            pdir = plant_data_dir(sid, plant["id"])
            hist = load_json_if_exists(os.path.join(pdir, "history.json"))
            rec = load_json_if_exists(os.path.join(pdir, "recent.json"))

            dates = []
            actual_lat = None
            actual_lon = None
            used_endpoint = None
            has_history = bool(hist and hist.get("data"))
            has_recent = bool(rec and rec.get("data"))

            for part in (hist, rec):
                if not part:
                    continue
                if part.get("actualLat") is not None:
                    actual_lat = part["actualLat"]
                if part.get("actualLon") is not None:
                    actual_lon = part["actualLon"]
                if part.get("usedEndpoint"):
                    used_endpoint = part["usedEndpoint"]
                for row in part.get("data", []):
                    dates.append(row[0])

            if not dates:
                continue

            dates.sort()
            start_d, end_d = dates[0], dates[-1]
            if sid not in latest_by_source or end_d > latest_by_source[sid]:
                latest_by_source[sid] = end_d

            relocated_note = compute_relocated_note(cfg, plant["lat"], plant["lon"], actual_lat, actual_lon)
            src_info = {
                "startDate": start_d,
                "endDate": end_d,
                "count": len(dates),
                "hasHistory": has_history,
                "hasRecent": has_recent,
                "actualLat": actual_lat,
                "actualLon": actual_lon,
                "usedEndpoint": used_endpoint,
            }
            if relocated_note:
                src_info["relocatedNote"] = relocated_note
            entry["sources"][sid] = src_info

        plants_meta.append(entry)

    # 内容に変更がなければ generatedAt を据え置いて不要なコミットを防ぐ
    old_core = {
        "sources": existing_manifest.get("sources"),
        "latestBySource": existing_manifest.get("latestBySource"),
        "plants": existing_manifest.get("plants"),
    }
    new_core = {
        "sources": sources_meta,
        "latestBySource": latest_by_source,
        "plants": plants_meta,
    }

    if old_core == new_core and not force_update_timestamp and existing_manifest.get("generatedAt"):
        generated_at = existing_manifest["generatedAt"]
        generated_at_jst = existing_manifest.get("generatedAtJst", "")
    else:
        now_utc = datetime.now(timezone.utc)
        now_jst = now_utc.astimezone(timezone(timedelta(hours=9)))
        generated_at = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        generated_at_jst = now_jst.strftime("%Y-%m-%d %H:%M JST")

    manifest = {
        "generatedAt": generated_at,
        "generatedAtJst": generated_at_jst,
        "defaultSource": "oisst",
        "sources": sources_meta,
        "latestBySource": latest_by_source,
        "plants": plants_meta,
    }
    content = json.dumps(manifest, ensure_ascii=False, indent=2) + "\n"
    changed = write_if_changed(MANIFEST_PATH, content)
    log(f"manifest.json を生成しました ({'更新あり' if changed else '変更なし'})")
    return changed


def migrate_legacy_cache(cache_dir, plants):
    """旧ローカル版 server.py の sst_cache/*.json を docs/data/ に一括移行する。"""
    if not os.path.isdir(cache_dir):
        log(f"[ERROR] キャッシュフォルダが見つかりません: {cache_dir}")
        return

    # (source_id, lat, lon) ごとにファイルをグループ化
    groups = {}
    for fname in sorted(os.listdir(cache_dir)):
        if not fname.endswith(".json"):
            continue
        parts = fname[:-5].split("_")
        if len(parts) < 5:
            continue
        src = parts[0]
        if src not in DATA_SOURCES:
            continue
        try:
            clat = float(parts[1].replace("p", "."))
            clon = float(parts[2].replace("p", "."))
        except ValueError:
            continue
        groups.setdefault((src, clat, clon), []).append(os.path.join(cache_dir, fname))

    # 各ソースごとに (cache座標, plant) の距離を計算し、1対1で最も近いペアを割り当てる
    max_dist = {"oisst": 0.30, "mur": 0.12}
    for sid in DATA_SOURCES:
        candidates = []
        for (src, clat, clon), fpaths in groups.items():
            if src != sid:
                continue
            for plant in plants:
                lon_scale = math.cos(math.radians(plant["lat"]))
                dist = math.hypot(clat - plant["lat"], (clon - plant["lon"]) * lon_scale)
                if dist <= max_dist[sid]:
                    candidates.append((dist, (clat, clon), plant, fpaths))

        candidates.sort(key=lambda x: x[0])
        used_coords = set()
        used_plants = set()

        for dist, coord, plant, fpaths in candidates:
            if coord in used_coords or plant["id"] in used_plants:
                continue
            # 大間(41.2867,140.9250) と 東通(41.1875,141.3839) のような曖昧ケースを除外しつつ最良マッチ採用
            used_coords.add(coord)
            used_plants.add(plant["id"])

            records = {}
            actual_lat = None
            actual_lon = None
            used_endpoint = None
            for fp in fpaths:
                payload = load_json_if_exists(fp)
                if not payload:
                    continue
                if payload.get("actualLat") is not None:
                    actual_lat = payload["actualLat"]
                if payload.get("actualLon") is not None:
                    actual_lon = payload["actualLon"]
                if payload.get("usedEndpoint"):
                    used_endpoint = payload["usedEndpoint"]
                for row in payload.get("data", []):
                    if isinstance(row, dict) and "date" in row and "value" in row:
                        records[row["date"]] = round(float(row["value"]), 3)

            if not records:
                continue
            save_split_series(sid, plant, records, actual_lat, actual_lon, used_endpoint)
            dates = sorted(records.keys())
            log(
                f"  [移行] {sid:5s} {plant['name']:10s} <- ({coord[0]:.4f},{coord[1]:.4f}) "
                f"dist={dist:.4f} 件数={len(records)} ({dates[0]} 〜 {dates[-1]})"
            )

    build_manifest(plants, force_update_timestamp=True)


def main():
    parser = argparse.ArgumentParser(description="原発近海 海水温モニター 自動データ取得スクリプト")
    parser.add_argument("--source", default="all", choices=["all", "oisst", "mur"], help="取得するデータソース")
    parser.add_argument("--plant", default="", help="対象地点ID（カンマ区切り、省略時は全地点）")
    parser.add_argument("--full", action="store_true", help="既存データを無視して全期間を再取得")
    parser.add_argument("--delay", type=float, default=0.4, help="リクエスト間の待機秒数")
    parser.add_argument("--migrate-cache", default="", help="旧 sst_cache フォルダから docs/data へ移行する")
    parser.add_argument("--manifest-only", action="store_true", help="manifest.json のみ再生成する")
    args = parser.parse_args()

    plants = load_plants()

    if args.migrate_cache:
        log(f"旧キャッシュ {args.migrate_cache} からの移行を開始します...")
        migrate_legacy_cache(args.migrate_cache, plants)
        return

    if args.manifest_only:
        build_manifest(plants)
        return

    if args.plant:
        wanted = {x.strip() for x in args.plant.split(",") if x.strip()}
        target_plants = [p for p in plants if p["id"] in wanted or p["name"] in wanted]
    else:
        target_plants = plants

    target_sources = list(DATA_SOURCES.keys()) if args.source == "all" else [args.source]

    ok_count = 0
    fail_count = 0
    any_changed = False

    for sid in target_sources:
        for plant in target_plants:
            ok, changed = update_one(sid, plant, force_full=args.full, delay=args.delay)
            if ok:
                ok_count += 1
            else:
                fail_count += 1
            if changed:
                any_changed = True
            if args.delay > 0:
                time.sleep(args.delay)

    build_manifest(plants, force_update_timestamp=any_changed)
    log(f"全処理完了: 成功={ok_count}, 失敗={fail_count}")

    if ok_count == 0 and fail_count > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
