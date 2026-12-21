#!/usr/bin/env python3
"""
原発近海 海水温モニター - 自動データ取得・静的JSON生成スクリプト

NOAA ERDDAP (coastwatch.pfeg.noaa.gov / upwell.pfeg.noaa.gov / www.ncei.noaa.gov) から
  - NOAA OISST v2.1 (0.25度グリッド, 1981-09-01〜, 確定版 + 直近NRT準リアルタイム補完)
  - GHRSST MUR (0.01度=約1kmグリッド, 2002-06-01〜)
の日次海水温データを取得し、GitHub Pages 向けの静的 JSON ファイルを生成します。

特徴:
  - 確定済みの過去データ (history.json) と直近データ (recent.json) に分離
  - history.json / recent.json は実データ・座標が変わらない限り書き換えず Git 肥大化を防止
  - recent.json は 1日1行フォーマットで日次差分を最小化
  - MUR は 4 ヶ月チャンク + タイムアウト時の自動2分割再試行 + 内部欠損穴の自動修復
  - manifest.json に全地点の最新水温・7日変化・平年値・平年差(アノマリー)を事前集計
  - 最新データが 10 日以上停滞している場合は GitHub Actions の ::warning:: アノテーションを出力
  - Python 3 標準ライブラリのみで動作（追加パッケージ不要）
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import math
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

socket.setdefaulttimeout(45)

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PLANTS_PATH = os.path.join(ROOT_DIR, "plants.json")
DATA_DIR = os.path.join(ROOT_DIR, "docs", "data")
MANIFEST_PATH = os.path.join(DATA_DIR, "manifest.json")

ROLLOVER_JAN_DAY = 20     # 1月20日以降になったら前年分を確定済み history.json に統合
SUSPECT_BELOW_C = 0.0     # 監視地点の海域で現実的でない低温値（MURの海氷誤判定など）。統計から除外する
STALE_ALERT_DAYS = 10     # 最新日がこれ以上古い場合に Actions 警告を出す

_LOG_LOCK = threading.Lock()
_SOURCE_SEMAPHORES = {
    "sst": threading.Semaphore(3),           # OISST は3並列まで
    "analysed_sst": threading.Semaphore(1),  # MUR はNOAA側の503同時接続制限回避のため1並列で確実に取得
}
_DEFAULT_SEMAPHORE = threading.Semaphore(2)

DATA_SOURCES = {
    "oisst": {
        "label": "NOAA OISST v2.1（0.25度グリッド, 1981年9月〜）",
        "short_label": "NOAA OISST v2.1",
        "resolution_deg": 0.25,
        "search_radius_deg": 0.80,
        "clim_base": (1991, 2020),  # 平年値の基準期間
        "gap_fill_opendap": "https://psl.noaa.gov/thredds/dodsC/Datasets/noaa.oisst.v2.highres/sst.day.mean.{year}.nc",
        "relocate_note_deg": 0.125,  # 指定座標が格子セル（±0.125度）の外なら注記を出す
        "chunk_years": 2,
        "refresh_days": 45,  # final確定版が2〜4週間遅れで追いついた際にNRT速報値を確定値で上書き
        "max_concurrent": 3,
        "dataset_start": "1981-09-01",
        "sst_var": "sst",
        "has_zlev": True,
        "units": "celsius",
        "endpoints": [
            {
                "name": "NOAA NCEI ERDDAP（OISST v2.1, 0-360）",
                "base": "https://www.ncei.noaa.gov/erddap/griddap/ncdc_oisst_v2_avhrr_by_time_zlev_lat_lon.csv",
                "lon_mode": "0-360",
            },
            {
                "name": "Upwell ERDDAP（OISST v2.1, ±180）",
                "base": "https://upwell.pfeg.noaa.gov/erddap/griddap/ncdcOisst21Agg_LonPM180.csv",
                "lon_mode": "pm180",
            },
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
        ],
        "nrt_endpoints": [
            {
                "name": "CoastWatch ERDDAP（OISST v2.1 NRT速報版）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/ncdcOisst21NrtAgg.csv",
                "lon_mode": "pm180",
            },
            {
                "name": "Upwell ERDDAP（OISST v2.1 NRT速報版）",
                "base": "https://upwell.pfeg.noaa.gov/erddap/griddap/ncdcOisst21NrtAgg.csv",
                "lon_mode": "pm180",
            },
        ],
    },
    "mur": {
        "label": "GHRSST MUR（0.01度=約1kmグリッド, 2002年6月〜）",
        "short_label": "GHRSST MUR",
        "resolution_deg": 0.01,
        "search_radius_deg": 0.06,
        "clim_base": (2003, 2020),  # 2002年6月開始のため、通年データが揃う2003年から
        "relocate_note_deg": 0.02,
        "chunk_years": 1,
        "max_chunk_days": 120,  # MURは4ヶ月単位で取得（2023年以降のタイムアウト防止・高速安定化）
        "refresh_days": 21,
        "max_concurrent": 1,
        "dataset_start": "2002-06-01",
        "sst_var": "analysed_sst",
        "has_zlev": False,
        "units": "celsius",
        "endpoints": [
            {
                "name": "Upwell ERDDAP（MUR, ±180）",
                "base": "https://upwell.pfeg.noaa.gov/erddap/griddap/jplMURSST41.csv",
                "lon_mode": "pm180",
            },
            {
                "name": "CoastWatch ERDDAP（MUR, 経度 ±180表記）",
                "base": "https://coastwatch.pfeg.noaa.gov/erddap/griddap/jplMURSST41.csv",
                "lon_mode": "pm180",
            },
            {
                "name": "PacIOOS ERDDAP（MUR, ±180）",
                "base": "https://pae-paha.pacioos.hawaii.edu/erddap/griddap/jplMURSST41.csv",
                "lon_mode": "pm180",
            },
        ],
    },
}


def log(msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    with _LOG_LOCK:
        print(f"[{ts}] {msg}", flush=True)


def to360(lon):
    return lon + 360.0 if lon < 0 else lon


def load_plants():
    with open(PLANTS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def grid_point_override(source_id, plant):
    """plants.json の gridPoint で格子点が明示指定されていれば (lat, lon) を返す。

    最近傍探索では半島の反対側など別の海域の格子点が選ばれうるため、その場合に使う。
    """
    point = (plant.get("gridPoint") or {}).get(source_id)
    return (point[0], point[1]) if point else None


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
    query = (
        f"{sst_var}"
        f"[({start_iso}T00:00:00Z):1:{end_part}]"
        f"{zlev_part}"
        f"[({lat:.4f}):1:({lat:.4f})]"
        f"[({use_lon:.4f}):1:({use_lon:.4f})]"
    )
    return f"{endpoint['base']}?{urllib.parse.quote(query, safe='(),:')}"


def build_bbox_url(endpoint, source, lat, lon, radius_deg, probe_iso):
    use_lon = to360(lon) if endpoint["lon_mode"] == "0-360" else lon
    sst_var = source["sst_var"]
    zlev_part = "[(0.0)]" if source.get("has_zlev") else ""
    query = (
        f"{sst_var}"
        f"[({probe_iso}T00:00:00Z):1:({probe_iso}T00:00:00Z)]"
        f"{zlev_part}"
        f"[({lat - radius_deg:.4f}):1:({lat + radius_deg:.4f})]"
        f"[({use_lon - radius_deg:.4f}):1:({use_lon + radius_deg:.4f})]"
    )
    return f"{endpoint['base']}?{urllib.parse.quote(query, safe='(),:')}"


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
                v_lon = float(parts[lon_idx].strip().strip('"'))
                actual_lon = v_lon - 360.0 if v_lon > 180.0 else v_lon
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


def fetch_chunk(lat, lon, start_iso, end_iso, source, retries=3, use_last_for_end=False, timeout=75, endpoints=None):
    """ERDDAP から1チャンクを取得する。"""
    ep_list = endpoints if endpoints is not None else source["endpoints"]
    attempts = []
    for endpoint in ep_list:
        try_last_modes = [True] if use_last_for_end else [False]
        for try_last in try_last_modes:
            url = build_url(endpoint, source, lat, lon, start_iso, end_iso, use_last_for_end=try_last)
            for attempt_num in range(retries + 1):
                try:
                    req = urllib.request.Request(
                        url,
                        headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"},
                    )
                    sem = _SOURCE_SEMAPHORES.get(source.get("sst_var"), _DEFAULT_SEMAPHORE)
                    with sem:
                        with urllib.request.urlopen(req, timeout=timeout) as resp:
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
                    if e.code in (429, 502, 503, 504) and attempt_num < retries:
                        time.sleep(5 * (2 ** attempt_num))
                        continue
                    break
                except Exception as e:
                    attempts.append(
                        f"[{endpoint['name']}{' (last)' if try_last else ''}] {type(e).__name__}: {e}"
                    )
                    if attempt_num < retries:
                        time.sleep(4 * (attempt_num + 1))
                        continue
                    break
    raise RuntimeError("\n".join(attempts))


def build_date_chunks(start_iso, end_iso, dataset_start, max_years=2, max_chunk_days=None):
    if max_chunk_days:
        start = date.fromisoformat(start_iso)
        end = date.fromisoformat(end_iso)
        chunks = []
        cur = start
        step = timedelta(days=max_chunk_days - 1)
        while cur <= end:
            ce = min(cur + step, end)
            chunks.append((cur.isoformat(), ce.isoformat()))
            cur = ce + timedelta(days=1)
        return chunks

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
    """5日間の小ウィンドウで海上格子点かどうかを高速判定する。"""
    end = date.today() - timedelta(days=370)
    start = end - timedelta(days=5)
    try:
        data, _, f_lat, f_lon = fetch_chunk(
            lat, lon, start.isoformat(), end.isoformat(),
            source=source, retries=1, use_last_for_end=False, timeout=25,
        )
        if len(data) > 0:
            return "ocean", f_lat, f_lon
        return "land", f_lat, f_lon
    except RuntimeError:
        return "error", None, None


def find_nearby_ocean_point(lat, lon, source, deadline=None):
    """周囲の2D海陸マスクを1回のERDDAPリクエストで一括取得し、地理的に最も近い海上格子点を返す。"""
    radius = source.get("search_radius_deg", source.get("resolution_deg", 0.25) * 3)
    probe_iso = (date.today() - timedelta(days=45)).isoformat()
    log(f"  陸地判定: ({lat:.4f}, {lon:.4f}) 周辺 ±{radius}度 の海上格子点を2D一括探索中...")
    lon_scale = math.cos(math.radians(lat))

    for endpoint in source["endpoints"]:
        if deadline is not None and time.monotonic() >= deadline:
            log("  -> タイムバジェット到達のため近隣探索を中断")
            return None, None
        url = build_bbox_url(endpoint, source, lat, lon, radius, probe_iso)
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                text = resp.read().decode("utf-8", errors="replace")
            lines = text.strip().split("\n")
            if len(lines) < 3:
                continue
            header = [h.strip().strip('"') for h in lines[0].split(",")]
            lat_idx = header.index("latitude")
            lon_idx = header.index("longitude")
            sst_idx = header.index(source["sst_var"]) if source["sst_var"] in header else len(header) - 1

            candidates = []
            for line in lines[2:]:
                parts = line.split(",")
                if len(parts) <= max(lat_idx, lon_idx, sst_idx):
                    continue
                raw_val = parts[sst_idx].strip().strip('"')
                if raw_val == "" or raw_val.lower() in ("nan", "inf", "-inf", "infinity", "-infinity"):
                    continue
                try:
                    val = float(raw_val)
                    if math.isnan(val) or math.isinf(val):
                        continue
                    la = float(parts[lat_idx].strip().strip('"'))
                    lo = float(parts[lon_idx].strip().strip('"'))
                    if lo > 180.0:
                        lo -= 360.0
                except ValueError:
                    continue
                dist = math.hypot(la - lat, (lo - lon) * lon_scale)
                candidates.append((dist, la, lo))

            if candidates:
                candidates.sort(key=lambda x: x[0])
                _, best_lat, best_lon = candidates[0]
                log(f"  -> 最近傍の海上格子点を発見 ({endpoint['name']}): ({best_lat:.4f}, {best_lon:.4f})")
                return best_lat, best_lon
            log(f"  -> ±{radius}度 範囲内に海上格子点が見つかりませんでした ({endpoint['name']})")
            return None, None
        except Exception as e:
            log(f"  [WARN] 2D探索失敗 ({endpoint['name']}): {type(e).__name__}: {e}")
            continue

    log("  -> 全エンドポイントで2D探索に失敗しました")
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


def payload_content_equal(existing, new_payload):
    """usedEndpoint 以外の本質データ・座標が完全一致するかを判定（不要な書き換え防止）。"""
    if not existing or not isinstance(existing, dict):
        return False
    for k in ("source", "plantId", "requestedLat", "requestedLon", "actualLat", "actualLon", "data"):
        if existing.get(k) != new_payload.get(k):
            return False
    return True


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


def same_oisst_cell(req_lat, req_lon, new_lat, new_lon, actual_lat, actual_lon):
    """OISST(0.25度グリッド)で新旧座標が同じ格子点に対応する場合は再取得を省略できる。"""
    def snap(v):
        return round((v - 0.125) / 0.25) * 0.25 + 0.125

    old_snap = (snap(req_lat), snap(req_lon))
    new_snap = (snap(new_lat), snap(new_lon))
    if actual_lat is not None and actual_lon is not None:
        if abs(actual_lat - new_snap[0]) < 1e-4 and abs(actual_lon - new_snap[1]) < 1e-4:
            return True
    if old_snap == new_snap and math.hypot(new_lat - req_lat, new_lon - req_lon) < 0.05:
        return True
    return False


def load_existing_series(source_id, plant, ignore_override=False):
    """既存の history.json / recent.json を読み込んで統合する。格子点が変わる座標変更時はリセット。"""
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
        if part.get("actualLat") is not None:
            actual_lat = part["actualLat"]
        if part.get("actualLon") is not None:
            actual_lon = part["actualLon"]

    override = None if ignore_override else grid_point_override(source_id, plant)
    if override and actual_lat is not None and actual_lon is not None:
        if abs(actual_lat - override[0]) > 1e-3 or abs(actual_lon - override[1]) > 1e-3:
            log(f"  [{source_id}] {plant['name']} 格子点の指定変更を検出 ({actual_lat},{actual_lon}) -> {override}。新しい格子点で再取得します。")
            return {}, None, None, None

    for part in (hist, rec):
        if not part:
            continue
        req_lat = part.get("requestedLat")
        req_lon = part.get("requestedLon")
        if req_lat is not None and req_lon is not None:
            if abs(req_lat - plant["lat"]) > 0.0005 or abs(req_lon - plant["lon"]) > 0.0005:
                if source_id == "oisst" and same_oisst_cell(req_lat, req_lon, plant["lat"], plant["lon"], actual_lat, actual_lon):
                    pass
                else:
                    log(f"  [{source_id}] {plant['name']} 座標変更を検出 ({req_lat},{req_lon}) -> ({plant['lat']},{plant['lon']})。新地点で再取得します。")
                    return {}, None, None, None
        if part.get("usedEndpoint"):
            used_endpoint = part["usedEndpoint"]
        for row in part.get("data", []):
            if isinstance(row, list) and len(row) == 2:
                records[row[0]] = row[1]
            elif isinstance(row, dict) and "date" in row and "value" in row:
                records[row["date"]] = round(float(row["value"]), 3)

    return records, actual_lat, actual_lon, used_endpoint


def save_split_series(source_id, plant, records, actual_lat, actual_lon, used_endpoint, today=None):
    """records (dict[date -> value]) を history.json と recent.json に分割保存する。
    usedEndpoint 名の揺れだけで既存ファイルが書き換わらないよう本質データ一致時はスキップする。
    """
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
        hist_path = os.path.join(pdir, "history.json")
        hist_payload = {**base_meta, "data": hist_data}
        existing_hist = load_json_if_exists(hist_path)
        if not payload_content_equal(existing_hist, hist_payload):
            if write_if_changed(hist_path, serialize_compact_payload(hist_payload)):
                changed = True

    rec_path = os.path.join(pdir, "recent.json")
    rec_payload = {**base_meta, "data": rec_data}
    existing_rec = load_json_if_exists(rec_path)
    if not payload_content_equal(existing_rec, rec_payload):
        if write_if_changed(rec_path, serialize_line_friendly_payload(rec_payload)):
            changed = True

    return changed


def compute_relocated_note(source, req_lat, req_lon, actual_lat, actual_lon, overridden=False):
    if actual_lat is None or actual_lon is None:
        return None
    displacement = max(abs(actual_lat - req_lat), abs(actual_lon - req_lon))
    if displacement > source["relocate_note_deg"] + 1e-6:
        if overridden:
            return (
                f"指定地点（{req_lat:.4f}, {req_lon:.4f}）の格子点には海洋データがないため、"
                f"同じ海域に面した格子点（{actual_lat:.4f}, {actual_lon:.4f}）を指定して使用しています。"
            )
        return (
            f"指定地点（{req_lat:.4f}, {req_lon:.4f}）は海洋データが常に欠測（陸地や内湾に近いため）"
            f"でしたので、近隣の海上地点（{actual_lat:.4f}, {actual_lon:.4f}）のデータを代わりに使用しています。"
        )
    return None


def fetch_chunk_adaptive(lat, lon, start_iso, end_iso, source, use_last_for_end=False, deadline=None):
    """1チャンクを取得する。タイムアウト等で失敗し区間が45日以上ある場合は
    自動的に半分に再分割して再試行し、特定年の高負荷による欠落を防ぐ。
    """
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError("deadline")
    d0 = date.fromisoformat(start_iso)
    d1 = date.fromisoformat(end_iso)
    span_days = (d1 - d0).days
    retries = 0 if span_days >= 60 else 2
    timeout = 35 if span_days >= 60 else 45
    try:
        return fetch_chunk(
            lat, lon, start_iso, end_iso,
            source=source, retries=retries, use_last_for_end=use_last_for_end, timeout=timeout,
        )
    except RuntimeError:
        if span_days < 45:
            raise
        mid = d0 + timedelta(days=span_days // 2)
        left_end = mid.isoformat()
        right_start = (mid + timedelta(days=1)).isoformat()
        log(f"  [SPLIT] {start_iso}〜{end_iso} ({span_days+1}日) を2分割して再試行します ({start_iso}〜{left_end} / {right_start}〜{end_iso})")
        rows1, ep1, lat1, lon1 = fetch_chunk_adaptive(
            lat, lon, start_iso, left_end, source, use_last_for_end=False, deadline=deadline
        )
        rows2, ep2, lat2, lon2 = fetch_chunk_adaptive(
            lat, lon, right_start, end_iso, source, use_last_for_end=use_last_for_end, deadline=deadline
        )
        return rows1 + rows2, (ep2 or ep1), (lat2 if lat2 is not None else lat1), (lon2 if lon2 is not None else lon1)


def find_internal_gaps(records, min_gap_days=60):
    """既存レコード内部に min_gap_days 日を超える欠落穴があれば (start_iso, end_iso) のリストで返す。"""
    if len(records) < 2:
        return []
    sd = sorted(records.keys())
    gaps = []
    for i in range(1, len(sd)):
        d0 = date.fromisoformat(sd[i - 1])
        d1 = date.fromisoformat(sd[i])
        if (d1 - d0).days > min_gap_days:
            gaps.append(((d0 + timedelta(days=1)).isoformat(), (d1 - timedelta(days=1)).isoformat()))
    return gaps


def fetch_range_for_plant(
    source_id, plant, start_iso, end_iso, query_lat, query_lon,
    delay=0.3, allow_relocate=True, deadline=None,
):
    source = DATA_SOURCES[source_id]
    chunk_years = source.get("chunk_years", 2)
    max_chunk_days = source.get("max_chunk_days")
    chunks = build_date_chunks(
        start_iso, end_iso, source["dataset_start"],
        max_years=chunk_years, max_chunk_days=max_chunk_days,
    )
    today = date.today()
    y1, m1, d1 = map(int, end_iso.split("-"))
    end_is_recent = (today - date(y1, m1, d1)).days <= 30

    if allow_relocate and len(chunks) > 1:
        status, f_lat, f_lon = probe_has_data(query_lat, query_lon, source=source)
        if status == "land":
            new_lat, new_lon = find_nearby_ocean_point(query_lat, query_lon, source=source, deadline=deadline)
            if new_lat is None:
                return {}, None, None, None, [("probe", "land")], False
            query_lat, query_lon = new_lat, new_lon
            allow_relocate = False
        elif status == "error":
            log(f"  [WARN] {plant['name']} ({source_id}) 事前プローブで通信エラー。今回はスキップします。")
            return {}, None, None, None, [("probe", "error")], False

    fetched = {}
    actual_lat = None
    actual_lon = None
    used_endpoint = None
    failed_chunks = []
    hit_deadline = False
    consecutive_failures = 0

    for i, (cs, ce) in enumerate(chunks):
        if deadline is not None and time.monotonic() >= deadline:
            log(f"  [TIME] {plant['name']} ({source_id}): タイムバジェット到達（{i}/{len(chunks)}チャンク完了で途中保存）")
            hit_deadline = True
            break

        use_last = (i == len(chunks) - 1) and end_is_recent
        try:
            rows, ep_name, f_lat, f_lon = fetch_chunk_adaptive(
                query_lat, query_lon, cs, ce, source=source, use_last_for_end=use_last, deadline=deadline
            )
            consecutive_failures = 0
            if i == 0 and len(rows) == 0 and allow_relocate:
                new_lat, new_lon = find_nearby_ocean_point(query_lat, query_lon, source=source, deadline=deadline)
                if new_lat is not None:
                    return fetch_range_for_plant(
                        source_id, plant, start_iso, end_iso, new_lat, new_lon,
                        delay=delay, allow_relocate=False, deadline=deadline,
                    )
            if f_lat is not None:
                actual_lat = f_lat
            if f_lon is not None:
                actual_lon = f_lon
            used_endpoint = ep_name
            for d, v in rows:
                fetched[d] = v
        except TimeoutError:
            log(f"  [TIME] {plant['name']} ({source_id}): タイムバジェット到達（{i}/{len(chunks)}チャンク完了で途中保存）")
            hit_deadline = True
            break
        except RuntimeError as e:
            log(f"  [WARN] {plant['name']} ({source_id}) チャンク {cs}〜{ce} 取得失敗: {str(e).splitlines()[0]}")
            failed_chunks.append((cs, ce))
            consecutive_failures += 1
            if consecutive_failures >= 2:
                log(f"  [WARN] {plant['name']} ({source_id}): 連続エラー回避のため残りのチャンクを次回に繰り越します。")
                break
        if delay > 0 and i < len(chunks) - 1:
            time.sleep(delay)

    return fetched, actual_lat, actual_lon, used_endpoint, failed_chunks, hit_deadline


def fetch_nrt_overlay(source_id, plant, query_lat, query_lon, after_date_iso, today):
    """確定版 (final) より新しい直近期間のみ NRT 準リアルタイム版で補完する。"""
    source = DATA_SOURCES[source_id]
    nrt_eps = source.get("nrt_endpoints")
    if not nrt_eps:
        return {}
    if after_date_iso:
        after_dt = date.fromisoformat(after_date_iso)
        if (today - after_dt).days <= 2:
            return {}
        nrt_start = max(after_dt + timedelta(days=1), today - timedelta(days=60))
    else:
        nrt_start = today - timedelta(days=30)

    try:
        rows, _, _, _ = fetch_chunk(
            query_lat, query_lon, nrt_start.isoformat(), today.isoformat(),
            source=source, retries=2, use_last_for_end=True, timeout=30, endpoints=nrt_eps,
        )
        return {d: v for d, v in rows if (not after_date_iso or d > after_date_iso)}
    except RuntimeError as e:
        log(f"  [WARN] {plant['name']} ({source_id}) NRT補完スキップ: {str(e).splitlines()[0]}")
        return {}


def find_missing_days(records, until_iso):
    """最初の観測日から until_iso までの欠測日（ISO文字列）を返す。"""
    if not records:
        return []
    cur = date.fromisoformat(min(records))
    end = min(date.fromisoformat(max(records)), date.fromisoformat(until_iso))
    out = []
    while cur <= end:
        iso = cur.isoformat()
        if iso not in records:
            out.append(iso)
        cur += timedelta(days=1)
    return out


_OPENDAP_CACHE = {}


def open_text(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_opendap_series(text):
    """THREDDS の .ascii 応答（1格子点の時系列）を (rows, lat, lon) に変換する。"""
    def numbers_after(marker):
        body = text.split(marker, 1)[1].split("\n", 1)[1].split("\n\n", 1)[0]
        return [float(v) for v in body.replace("\n", ",").split(",") if v.strip()]

    values = [
        float(line.split(",", 1)[1])
        for line in text.split("sst.sst[", 1)[1].split("\n\n", 1)[0].split("\n")[1:]
        if "," in line
    ]
    times = numbers_after("sst.time[")
    if len(values) != len(times):
        raise ValueError("OPeNDAP 応答の件数が一致しません")
    epoch = date(1800, 1, 1)
    rows = [
        [(epoch + timedelta(days=int(t))).isoformat(), round(v, 2)]
        for t, v in zip(times, values) if -5.0 < v < 50.0
    ]
    return rows, numbers_after("sst.lat[")[0], numbers_after("sst.lon[")[0]


def fill_missing_days(source_id, plant, records, lat, lon, today, deadline=None):
    """ERDDAP 側に存在しない日を NOAA PSL の年別ファイル（同じ OISST v2.1）で補う。

    既存の値は上書きしない。補えなかった日はそのまま欠測として残す。
    """
    template = DATA_SOURCES[source_id].get("gap_fill_opendap")
    if not template or lat is None or lon is None:
        return {}
    by_year = {}
    for d in find_missing_days(records, (today - timedelta(days=60)).isoformat()):
        by_year.setdefault(int(d[:4]), set()).add(d)
    lat_idx = round((lat + 89.875) / 0.25)
    lon_idx = round((to360(lon) - 0.125) / 0.25)
    filled = {}
    for year, days in sorted(by_year.items()):
        if deadline is not None and time.monotonic() >= deadline:
            break
        base = template.format(year=year)
        try:
            with _SOURCE_SEMAPHORES["sst"]:
                if year not in _OPENDAP_CACHE:
                    dds = open_text(f"{base}.dds")
                    _OPENDAP_CACHE[year] = int(dds.split("time[time = ", 1)[1].split("]", 1)[0])
                last = _OPENDAP_CACHE[year] - 1
                query = f"sst[0:1:{last}][{lat_idx}:1:{lat_idx}][{lon_idx}:1:{lon_idx}]"
                rows, got_lat, got_lon = parse_opendap_series(open_text(f"{base}.ascii?{query}"))
            if abs(got_lat - lat) > 1e-3 or abs(got_lon - to360(lon)) > 1e-3:
                raise ValueError(f"格子点が一致しません ({got_lat}, {got_lon})")
            filled.update({d: v for d, v in rows if d in days})
        except Exception as e:
            log(f"  [WARN] {plant['name']} ({source_id}) {year}年の欠測補完に失敗: {type(e).__name__}: {str(e)[:120]}")
    if filled:
        log(f"  [{source_id}] {plant['name']} 欠測 {len(filled)}日 を NOAA PSL で補完しました")
    return filled


def plan_plant_task(source_id, plant, force_full=False):
    """既存データの有無を調べ、差分更新(priority=0) か 初回全期間(priority=1/2) かを判定する。"""
    source = DATA_SOURCES[source_id]
    today = date.today()
    refresh_days = source.get("refresh_days", 21)
    if force_full:
        return 1, "全期間再取得", source["dataset_start"], {}, None, None, None

    records, actual_lat, actual_lon, used_endpoint = load_existing_series(source_id, plant)
    if records:
        sorted_dates = sorted(records.keys())
        earliest_date = sorted_dates[0]
        latest_date = sorted_dates[-1]
        ds_start_year = int(source["dataset_start"][:4])
        earliest_year = int(earliest_date[:4])
        if earliest_year <= ds_start_year + 2:
            latest_dt = date.fromisoformat(latest_date)
            inc_start_dt = min(
                latest_dt - timedelta(days=refresh_days),
                today - timedelta(days=refresh_days),
            )
            ds_start_dt = date.fromisoformat(source["dataset_start"])
            inc_start_dt = max(inc_start_dt, ds_start_dt)
            gap_days = (today - inc_start_dt).days
            prio = 0 if gap_days <= 600 else 1
            return prio, "差分", inc_start_dt.isoformat(), records, actual_lat, actual_lon, used_endpoint
        return 1, "全期間補完", source["dataset_start"], records, actual_lat, actual_lon, used_endpoint

    return 2, "初回全期間", source["dataset_start"], {}, None, None, None


def update_one(source_id, plant, force_full=False, delay=0.3, deadline=None):
    """1地点を更新し (ok, changed, hit_deadline) を返す。

    ok は「今回データを取得でき、かつ失敗したチャンクがない」場合のみ True。
    既存データが残っているだけでは成功とみなさない。
    """
    if deadline is not None and time.monotonic() >= deadline:
        return False, False, True

    today = date.today()
    end_iso = today.isoformat()
    _, mode, start_iso, records, actual_lat, actual_lon, used_endpoint = plan_plant_task(
        source_id, plant, force_full=force_full
    )

    override = grid_point_override(source_id, plant)
    if override:
        query_lat, query_lon = override
    else:
        query_lat = actual_lat if actual_lat is not None else plant["lat"]
        query_lon = actual_lon if actual_lon is not None else plant["lon"]
    allow_relocate = actual_lat is None and override is None

    total_new = 0
    all_failed = []
    hit_deadline = False

    # 1. 既存データ内部の欠落穴（60日超の空白）があれば優先的に自動修復する
    internal_gaps = find_internal_gaps(records) if records else []
    for gs, ge in internal_gaps:
        if deadline is not None and time.monotonic() >= deadline:
            hit_deadline = True
            break
        log(f"[{source_id}] {plant['name']} ({plant['id']}) 欠損穴を自動修復: {gs} 〜 {ge}")
        gap_rows, g_lat, g_lon, g_ep, g_failed, g_hit = fetch_range_for_plant(
            source_id, plant, gs, ge, query_lat, query_lon,
            delay=delay, allow_relocate=False, deadline=deadline,
        )
        if gap_rows:
            records.update(gap_rows)
            total_new += len(gap_rows)
            if g_lat is not None:
                actual_lat = g_lat
            if g_lon is not None:
                actual_lon = g_lon
            if g_ep:
                used_endpoint = g_ep
        all_failed.extend(g_failed)
        if g_hit:
            hit_deadline = True
            break

    # 2. 通常の差分更新または初回全期間取得（確定版）
    latest_final_iso = None
    if not hit_deadline:
        log(f"[{source_id}] {plant['name']} ({plant['id']}) {mode}取得: {start_iso} 〜 {end_iso}")
        new_rows, f_lat, f_lon, ep_name, failed, tail_hit = fetch_range_for_plant(
            source_id, plant, start_iso, end_iso, query_lat, query_lon,
            delay=delay, allow_relocate=allow_relocate, deadline=deadline,
        )
        if new_rows:
            records.update(new_rows)
            total_new += len(new_rows)
            latest_final_iso = max(new_rows.keys())
            if f_lat is not None:
                actual_lat = f_lat
            if f_lon is not None:
                actual_lon = f_lon
            if ep_name:
                used_endpoint = ep_name
        all_failed.extend(failed)
        if tail_hit:
            hit_deadline = True

    # --full や gridPoint 変更時は既存データを引き継がずに取得するため、保存前に突き合わせる。
    # 途中で失敗しても、取得できなかった期間の既存データを失わないようにする。
    if (force_full or override) and records:
        old_records, old_lat, old_lon, _ = load_existing_series(source_id, plant, ignore_override=True)
        same_cell = (
            old_lat is not None and old_lon is not None
            and actual_lat is not None and actual_lon is not None
            and abs(old_lat - actual_lat) < 1e-3 and abs(old_lon - actual_lon) < 1e-3
        )
        if same_cell:
            records = {**old_records, **records}
        elif old_records and (all_failed or hit_deadline):
            log(f"  [WARN] {plant['name']} ({source_id}): 新しい格子点の全期間取得が未完了のため、既存データを維持します。")
            return False, False, hit_deadline

    # ERDDAP に存在しない過去の欠測日を別サーバーで補う（失敗しても通常更新の成否には影響させない）
    if not hit_deadline and records:
        records.update(fill_missing_days(source_id, plant, records, actual_lat, actual_lon, today, deadline))

    # 3. OISST等、確定版に遅延があるデータソースは直近のみ NRT 速報版で補完（確定値は上書きしない）
    if not hit_deadline and records and DATA_SOURCES[source_id].get("nrt_endpoints"):
        nrt_lat = actual_lat if actual_lat is not None else query_lat
        nrt_lon = actual_lon if actual_lon is not None else query_lon
        anchor_final = latest_final_iso or max(records.keys())
        nrt_rows = fetch_nrt_overlay(source_id, plant, nrt_lat, nrt_lon, anchor_final, today)
        if nrt_rows:
            records.update(nrt_rows)
            total_new += len(nrt_rows)

    if total_new == 0 and not records:
        log(f"  [WARN] {plant['name']} ({source_id}) は今回データを取得できませんでした。")
        return False, False, hit_deadline

    changed = save_split_series(source_id, plant, records, actual_lat, actual_lon, used_endpoint, today=today)
    latest_after = max(records.keys()) if records else "-"
    log(
        f"  -> 完了: [{source_id}] {plant['name']} 今回+{total_new}日 / 累計{len(records)}日 (最新: {latest_after})"
        f"{' [更新あり]' if changed else ' [変更なし]'}"
        f"{f' [一部繰り越し: {len(all_failed)}件]' if all_failed else ''}"
    )
    return total_new > 0 and not all_failed, changed, hit_deadline


def compute_summary_stats(records, clim_base):
    """全地点サマリー一覧・平年差表示用の統計値を事前計算する。
    平年値は「基準期間 clim_base の各年・同じ通日の前後3日（7日間窓）」の平均で算出する。
    """
    records = {d: v for d, v in records.items() if v >= SUSPECT_BELOW_C}
    if not records:
        return {}
    sorted_dates = sorted(records.keys())
    latest_iso = sorted_dates[-1]
    latest_val = records[latest_iso]
    latest_dt = date.fromisoformat(latest_iso)

    # 7日変化（5〜9日前のうち7日前に最も近い観測日と比較）
    delta7 = None
    best_diff = 999
    target_dt = latest_dt - timedelta(days=7)
    for d_iso in reversed(sorted_dates[:-1]):
        d_dt = date.fromisoformat(d_iso)
        lag = (latest_dt - d_dt).days
        if lag > 9:
            break
        if 5 <= lag <= 9 and abs((d_dt - target_dt).days) < best_diff:
            best_diff = abs((d_dt - target_dt).days)
            delta7 = round(latest_val - records[d_iso], 2)

    # 平年値（基準期間の同じ通日 ±3日平均）
    latest_doy = latest_dt.timetuple().tm_yday
    clim_vals = []
    clim_years = set()
    for d_iso, val in records.items():
        y = int(d_iso[:4])
        if not clim_base[0] <= y <= clim_base[1]:
            continue
        doy = date.fromisoformat(d_iso).timetuple().tm_yday
        diff = abs(doy - latest_doy)
        diff = min(diff, 366 - diff)
        if diff <= 3:
            clim_vals.append(val)
            clim_years.add(y)

    summary = {
        "latestDate": latest_iso,
        "latestValue": round(latest_val, 2),
        "delta7": delta7,
    }
    if clim_vals:
        clim_avg = sum(clim_vals) / len(clim_vals)
        summary["climatology"] = round(clim_avg, 2)
        summary["anomaly"] = round(latest_val - clim_avg, 2)
        summary["climPeriod"] = f"{min(clim_years)}-{max(clim_years)}"
    return summary


def build_manifest(plants, force_update_timestamp=False):
    existing_manifest = load_json_if_exists(MANIFEST_PATH) or {}

    sources_meta = [
        {
            "id": sid,
            "label": cfg["label"],
            "shortLabel": cfg["short_label"],
            "datasetStart": cfg["dataset_start"],
            "resolutionDeg": cfg["resolution_deg"],
            "climBase": list(cfg["clim_base"]),
            "suspectBelow": SUSPECT_BELOW_C,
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

            records = {}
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
                    records[row[0]] = row[1]

            if not records:
                continue

            dates = sorted(records.keys())
            start_d, end_d = dates[0], dates[-1]
            if sid not in latest_by_source or end_d > latest_by_source[sid]:
                latest_by_source[sid] = end_d

            relocated_note = compute_relocated_note(
                cfg, plant["lat"], plant["lon"], actual_lat, actual_lon,
                overridden=grid_point_override(sid, plant) == (actual_lat, actual_lon),
            )
            summary = compute_summary_stats(records, cfg["clim_base"])
            src_info = {
                "startDate": start_d,
                "endDate": end_d,
                "count": len(dates),
                "hasHistory": has_history,
                "hasRecent": has_recent,
                "actualLat": actual_lat,
                "actualLon": actual_lon,
                "usedEndpoint": used_endpoint,
                **summary,
            }
            if relocated_note:
                src_info["relocatedNote"] = relocated_note
            entry["sources"][sid] = src_info

        plants_meta.append(entry)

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
    return manifest, changed


def check_data_health_warnings(manifest):
    """データの停滞や欠損地点を検知し、GitHub Actions の ::warning:: アノテーションを出す。"""
    today = date.today()
    latest_by_source = manifest.get("latestBySource", {})
    for sid in DATA_SOURCES:
        latest_iso = latest_by_source.get(sid)
        if not latest_iso:
            print(f"::warning title=Missing SST Data ({sid})::{sid} のデータが1件も存在しません。", flush=True)
            continue
        lag = (today - date.fromisoformat(latest_iso)).days
        if lag > STALE_ALERT_DAYS:
            print(
                f"::warning title=Stale SST Data ({sid})::{sid} の最新データが {latest_iso}（{lag}日前）で停滞しています。",
                flush=True,
            )

        # 全体の最新日だけでは1地点の停滞に気づけないため、地点ごとにも判定する
        stale = [
            f"{p['name']}({p['sources'][sid]['endDate']})"
            for p in manifest.get("plants", [])
            if sid in p.get("sources", {})
            and (today - date.fromisoformat(p["sources"][sid]["endDate"])).days > STALE_ALERT_DAYS
        ]
        if stale and lag <= STALE_ALERT_DAYS:
            print(f"::warning title=Stale Plants ({sid})::停滞している地点: {', '.join(stale)}", flush=True)

    for p in manifest.get("plants", []):
        for sid in DATA_SOURCES:
            if sid not in p.get("sources", {}):
                print(
                    f"::warning title=Missing Plant Data ({sid}/{p['id']})::{p['name']} ({sid}) のデータが未取得です。",
                    flush=True,
                )


def probe_and_prioritize_endpoints(target_sources):
    """開始時に各ミラーへ軽量な2日間テストを行い、疎通できたエンドポイントを優先・絞り込む。"""
    probe_end = (date.today() - timedelta(days=30)).isoformat()
    probe_start = (date.today() - timedelta(days=32)).isoformat()
    sample_coord = {"oisst": (38.375, 141.625), "mur": (38.40, 141.51)}

    for sid in target_sources:
        source = DATA_SOURCES[sid]
        lat, lon = sample_coord.get(sid, (38.375, 141.625))
        working = []
        for ep in source["endpoints"]:
            url = build_url(ep, source, lat, lon, probe_start, probe_end, use_last_for_end=False)
            t0 = time.monotonic()
            try:
                req = urllib.request.Request(
                    url,
                    headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"},
                )
                with urllib.request.urlopen(req, timeout=20) as resp:
                    txt = resp.read().decode("utf-8", errors="replace")
                    rows, _, _ = parse_erddap_csv(txt, sst_var=source["sst_var"], units=source["units"])
                    dt = time.monotonic() - t0
                    if rows:
                        log(f"  [PROBE OK] {sid:5s} {ep['name']} ({dt:.1f}s, {len(rows)}件)")
                        working.append((dt, ep))
                    else:
                        log(f"  [PROBE EMPTY] {sid:5s} {ep['name']} ({dt:.1f}s)")
            except Exception as e:
                dt = time.monotonic() - t0
                log(f"  [PROBE NG] {sid:5s} {ep['name']} ({dt:.1f}s): {type(e).__name__}: {e}")
        if working:
            working.sort(key=lambda x: x[0])
            source["endpoints"] = [ep for _, ep in working]
        else:
            log(f"  [WARN] {sid}: 全エンドポイントの事前疎通に失敗しました（通常設定で試行します）")

        if source.get("nrt_endpoints"):
            nrt_start = (date.today() - timedelta(days=7)).isoformat()
            nrt_working = []
            for ep in source["nrt_endpoints"]:
                url = build_url(ep, source, lat, lon, nrt_start, date.today().isoformat(), use_last_for_end=True)
                t0 = time.monotonic()
                try:
                    req = urllib.request.Request(
                        url,
                        headers={"User-Agent": "Mozilla/5.0 (SST-monitor-gh-actions)"},
                    )
                    with urllib.request.urlopen(req, timeout=20) as resp:
                        txt = resp.read().decode("utf-8", errors="replace")
                        rows, _, _ = parse_erddap_csv(txt, sst_var=source["sst_var"], units=source["units"])
                        dt = time.monotonic() - t0
                        if rows:
                            log(f"  [PROBE OK] {sid:5s} {ep['name']} ({dt:.1f}s, 最新={rows[-1][0]})")
                            nrt_working.append((dt, ep))
                except Exception as e:
                    dt = time.monotonic() - t0
                    log(f"  [PROBE NG] {sid:5s} {ep['name']} ({dt:.1f}s): {type(e).__name__}: {e}")
            if nrt_working:
                nrt_working.sort(key=lambda x: x[0])
                source["nrt_endpoints"] = [ep for _, ep in nrt_working]


def main():
    parser = argparse.ArgumentParser(description="原発近海 海水温モニター 自動データ取得スクリプト")
    parser.add_argument("--source", default="all", choices=["all", "oisst", "mur"], help="取得するデータソース")
    parser.add_argument("--plant", default="", help="対象地点ID（カンマ区切り、省略時は全地点）")
    parser.add_argument("--full", action="store_true", help="全期間を再取得（取得できなかった日は既存データを維持）")
    parser.add_argument("--delay", type=float, default=0.3, help="リクエスト間の待機秒数")
    parser.add_argument("--workers", type=int, default=3, help="同時取得ワーカー数（デフォルト: 3）")
    parser.add_argument("--max-minutes", type=float, default=25.0, help="タイムバジェット（分）。到達時は安全に途中保存して終了（0で無制限）")
    parser.add_argument("--manifest-only", action="store_true", help="manifest.json のみ再生成する")
    args = parser.parse_args()

    plants = load_plants()

    if args.manifest_only:
        manifest, _ = build_manifest(plants)
        check_data_health_warnings(manifest)
        return

    if args.plant:
        wanted = {x.strip() for x in args.plant.split(",") if x.strip()}
        target_plants = [p for p in plants if p["id"] in wanted or p["name"] in wanted]
    else:
        target_plants = plants

    target_sources = list(DATA_SOURCES.keys()) if args.source == "all" else [args.source]

    log("エンドポイント疎通確認を実行中...")
    probe_and_prioritize_endpoints(target_sources)

    tasks = []
    for sid in target_sources:
        for plant in target_plants:
            prio, _, _, _, _, _, _ = plan_plant_task(sid, plant, force_full=args.full)
            tasks.append((prio, sid, plant))
    tasks.sort(key=lambda t: (t[0], 0 if t[1] == "oisst" else 1))

    deadline = (time.monotonic() + args.max_minutes * 60.0) if args.max_minutes > 0 else None
    workers = max(1, min(args.workers, 6))
    log(f"取得開始: 全{len(tasks)}タスク / workers={workers} / max_minutes={args.max_minutes}")

    ok_by_source = {sid: 0 for sid in target_sources}
    failed_by_source = {sid: [] for sid in target_sources}
    any_changed = False
    stopped_by_deadline = False

    for prio in sorted({t[0] for t in tasks}):
        group = [(sid, plant) for p, sid, plant in tasks if p == prio]
        if deadline is not None and time.monotonic() >= deadline:
            stopped_by_deadline = True
            for sid, plant in group:
                failed_by_source[sid].append(plant["name"])
            continue

        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = {
                ex.submit(update_one, sid, plant, args.full, args.delay, deadline): (sid, plant)
                for sid, plant in group
            }
            for fut in as_completed(futs):
                sid, plant = futs[fut]
                ok, changed, hit_dl = fut.result()
                if ok:
                    ok_by_source[sid] += 1
                else:
                    failed_by_source[sid].append(plant["name"])
                if changed:
                    any_changed = True
                if hit_dl:
                    stopped_by_deadline = True

    manifest, _ = build_manifest(plants, force_update_timestamp=any_changed)
    check_data_health_warnings(manifest)
    ok_count = sum(ok_by_source.values())
    fail_count = sum(len(v) for v in failed_by_source.values())
    log(
        f"全処理完了: 成功={ok_count}, 未完了={fail_count}"
        f"{' (タイムバジェット到達のため残りは次回に繰り越し)' if stopped_by_deadline else ''}"
    )

    dead_sources = []
    for sid in target_sources:
        failed = failed_by_source[sid]
        if not failed:
            continue
        if ok_by_source[sid] == 0:
            dead_sources.append(sid)
            print(f"::error title=SST Fetch Failed ({sid})::{sid} は全{len(failed)}地点で取得を完了できませんでした。", flush=True)
        else:
            print(f"::warning title=SST Fetch Incomplete ({sid})::取得を完了できなかった地点: {', '.join(failed)}", flush=True)

    # データソースが丸ごと取得できなかった場合は異常終了し、Actions の失敗通知で気づけるようにする
    if dead_sources:
        sys.exit(1)


if __name__ == "__main__":
    main()
