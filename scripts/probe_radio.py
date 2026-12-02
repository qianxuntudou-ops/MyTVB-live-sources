#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""网络电台全量线路音质巡检。

每日拉取云听 / 央广网 / 蜻蜓全部电台目录，逐条线路用 ffprobe 探测音频编码、
采样率、声道与码率，按音质排序产出 output/radio_ranks.json，供 app 端默认优先播放
音质最高的线路。

与 app 端对齐依据（MyBLBL 只读参考）：
- 云听签名算法与 KEY：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/YuntingSign.kt:5-29
- 云听地区列表（provinceCode / provinceName）：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/RadioApi.kt:40-53
- 云听电台 stationKey("yt_" + contentId)、provider("云听")、四条流顺序与 URL 去重：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/RadioApi.kt:55-96,209-226
- 央广网接口、data.categories[].detail[] 去重与 other_info11[] 解析、免签裸链：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/RadioApi.kt:98-132,245-253
- 蜻蜓 stationKey("qt_" + content_id)、provider("蜻蜓")、category("online") 与两条流：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/RadioApi.kt:134-173
- 云听请求头（platformCode / equipmentId / timestamp / sign / User-Agent）：
  E:/MyTool/MyBLBL/app/src/main/java/com/mytvb/feature/radio/data/RadioApi.kt:239-244,328-363
"""
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_OUTPUT = os.path.join(BASE_DIR, "output", "radio_ranks.json")

HTTP_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)

# 云听配置
YUNTING_HOST = "https://ytmsout.radio.cn"
YUNTING_PROVINCES_PATH = "/web/appProvince/list/all"
YUNTING_BROADCAST_PATH = "/web/appBroadcast/list"
YUNTING_SIGN_KEY = "f0fc4c668392f9f9a447e48584c214ee"
YUNTING_SLOTS = ("mp3PlayUrlHigh", "playUrlMulti", "mp3PlayUrlLow", "playUrlLow")
YUNTING_REQ_INTERVAL_S = 0.55  # 目录请求间隔 >= 0.5 秒
YUNTING_503_RETRIES = 3
YUNTING_503_BACKOFF_S = 2.0

# 央广网配置
CNR_NATIONAL_URL = "https://apppc.cnr.cn/national"
CNR_RESOLUTION_PRIORITY = {"H": 0, "M": 1, "L": 2}
CNR_FREE_URLS = (
    ("中国之声", "https://ngcdn001.cnr.cn/live/zgzs/index.m3u8"),
    ("经济之声", "https://ngcdn002.cnr.cn/live/jjzs/index.m3u8"),
)

# 蜻蜓配置
QINGTING_URL = "https://rapi.qtfm.cn/categories/407/channels"

# 探测配置
HTTP_TIMEOUT_S = 15
FFPROBE_RW_TIMEOUT_US = 15_000_000
FFPROBE_SUBPROCESS_TIMEOUT_S = 20
MAX_SEGMENT_BYTES = 10 * 1024 * 1024


# ---------- 通用工具 ----------

def clean_str(val) -> str:
    if val is None:
        return ""
    s = str(val).strip()
    return "" if s.lower() == "null" else s


def fix_url(raw) -> str:
    return clean_str(raw).replace("&amp;", "&")


def norm_name_key(name: str) -> str:
    """去掉所有空白符，用于央广网与云听国家台按台名归并。"""
    return re.sub(r"\s+", "", name or "")


def strip_url_query(url: str) -> str:
    return url.split("#", 1)[0].split("?", 1)[0].lower()


def is_m3u8_url(url: str) -> bool:
    return strip_url_query(url).endswith(".m3u8")


def is_ts_url(url: str) -> bool:
    return strip_url_query(url).endswith(".ts")


def parse_positive_int(val) -> int:
    if val is None:
        return 0
    s = str(val).strip()
    if not s or s.upper() == "N/A":
        return 0
    try:
        n = int(float(s))
        return n if n > 0 else 0
    except (ValueError, TypeError):
        return 0


def short_error(msg: str, limit: int = 120) -> str:
    if not msg:
        return ""
    lines = [ln.strip() for ln in msg.splitlines() if ln.strip()]
    first = lines[0] if lines else msg.strip()
    return first[:limit]


def ffprobe_ok() -> bool:
    try:
        subprocess.run(["ffprobe", "-version"], capture_output=True, timeout=10, check=True)
        return True
    except Exception:
        return False


# ---------- 云听签名与目录拉取 ----------

def yunting_sign(query: dict, timestamp_ms: int) -> str:
    """按 YuntingSign.kt:16-29 生成 MD5 大写签名。"""
    parts = [f"{k}={query[k]}" for k in sorted(query.keys())]
    parts.append(f"timestamp={timestamp_ms}")
    parts.append(f"key={YUNTING_SIGN_KEY}")
    payload = "&".join(parts)
    return hashlib.md5(payload.encode("utf-8")).hexdigest().upper()


class YuntingClient:
    """云听目录 HTTP 客户端：控制请求间隔 >=0.5s，遇 HTTP 503 退避 2s 最多重试 3 次。"""

    def __init__(self):
        self._last_req_ts = 0.0

    def _throttle(self):
        now = time.monotonic()
        wait = YUNTING_REQ_INTERVAL_S - (now - self._last_req_ts)
        if self._last_req_ts > 0 and wait > 0:
            time.sleep(wait)
        self._last_req_ts = time.monotonic()

    def get_json(self, path: str, query: dict, context: str) -> dict:
        qs = "&".join(
            f"{urllib.parse.quote(str(k), safe='')}={urllib.parse.quote(str(query[k]), safe='')}"
            for k in sorted(query.keys())
        )
        url = YUNTING_HOST + path + (("?" + qs) if qs else "")

        for attempt in range(YUNTING_503_RETRIES + 1):
            self._throttle()
            ts = int(time.time() * 1000)
            sign = yunting_sign(query, ts)
            headers = {
                "platformCode": "WEB",
                "equipmentId": "0000",
                "timestamp": str(ts),
                "sign": sign,
                "User-Agent": HTTP_UA,
            }
            req = urllib.request.Request(url, headers=headers, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
                    raw = resp.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as e:
                if e.code == 503:
                    if attempt < YUNTING_503_RETRIES:
                        print(
                            f"WARN: {context} HTTP 503，{YUNTING_503_BACKOFF_S:.0f}s 后重试 "
                            f"({attempt + 1}/{YUNTING_503_RETRIES})",
                            file=sys.stderr,
                        )
                        time.sleep(YUNTING_503_BACKOFF_S)
                        continue
                    raise RuntimeError(f"{context} HTTP 503 after {YUNTING_503_RETRIES} retries") from e
                raise RuntimeError(f"{context} HTTP {e.code}") from e
            except Exception as e:
                raise RuntimeError(f"{context} {short_error(str(e))}") from e

            try:
                body = json.loads(raw)
            except Exception as e:
                raise RuntimeError(f"{context} invalid JSON: {short_error(str(e))}") from e

            code = body.get("code")
            if code is not None:
                try:
                    code_int = int(code)
                except (ValueError, TypeError):
                    code_int = -1
                if code_int != 0:
                    msg = clean_str(body.get("message"))
                    raise RuntimeError(f"{context} code={code_int} {msg}".strip())
            return body

        raise RuntimeError(f"{context} failed")


def fetch_yunting_provinces(client: YuntingClient) -> list:
    body = client.get_json(YUNTING_PROVINCES_PATH, {}, "yunting: provinces")
    items = body.get("data")
    if not isinstance(items, list):
        raise RuntimeError("yunting: provinces missing data list")

    seen = set()
    provinces = []
    has_national = False
    for item in items:
        if not isinstance(item, dict):
            continue
        code = clean_str(item.get("provinceCode"))
        name = clean_str(item.get("provinceName"))
        if not code or not name or code in seen:
            continue
        seen.add(code)
        if code == "0":
            has_national = True
            provinces.insert(0, ("0", "国家"))
        else:
            provinces.append((code, name))

    if not has_national:
        provinces.insert(0, ("0", "国家"))
    return provinces


def fetch_yunting_province_stations(
    client: YuntingClient,
    province_code: str,
    province_name: str,
    limit_stations: int,
) -> list:
    query = {"categoryId": "0", "provinceCode": province_code}
    body = client.get_json(YUNTING_BROADCAST_PATH, query, f"yunting: province {province_code}")
    items = body.get("data")
    if not isinstance(items, list):
        raise RuntimeError(f"yunting: province {province_code} missing data list")

    is_national = province_code == "0"
    category = "national" if is_national else "local"
    display_province = "国家" if is_national else province_name

    stations = []
    for item in items:
        if not isinstance(item, dict):
            continue
        content_id = clean_str(item.get("contentId"))
        title = clean_str(item.get("title"))
        if not content_id or not title:
            continue

        seen_urls = set()
        candidates = []
        for slot in YUNTING_SLOTS:
            url = fix_url(item.get(slot))
            if not url or url in seen_urls:
                continue
            seen_urls.add(url)
            candidates.append({"provider": "云听", "slot": slot, "url": url})

        if not candidates:
            continue

        stations.append({
            "key": f"yt_{content_id}",
            "name": title,
            "category": category,
            "province": display_province,
            "candidates": candidates,
        })
        if limit_stations > 0 and len(stations) >= limit_stations:
            break

    return stations


# ---------- 央广网与蜻蜓目录拉取 ----------

def fetch_cnr_channels(limit_stations: int) -> list:
    req = urllib.request.Request(
        CNR_NATIONAL_URL,
        data=b"{}",
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": HTTP_UA,
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            body = json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"cnr: HTTP {e.code}") from e
    except Exception as e:
        raise RuntimeError(f"cnr: {short_error(str(e))}") from e

    data = body.get("data")
    categories = data.get("categories") if isinstance(data, dict) else None
    if not isinstance(categories, list):
        raise RuntimeError("cnr: missing data.categories")

    seen_names = set()
    channels = []
    for cat in categories:
        if not isinstance(cat, dict):
            continue
        details = cat.get("detail")
        if not isinstance(details, list):
            continue
        for item in details:
            if not isinstance(item, dict):
                continue
            name = clean_str(item.get("name"))
            if not name or name in seen_names:
                continue

            streams = item.get("other_info11")
            if not isinstance(streams, list):
                continue

            ranked = []
            for idx, st in enumerate(streams):
                if not isinstance(st, dict):
                    continue
                url = fix_url(st.get("url"))
                if not url:
                    continue
                res = clean_str(st.get("resolution")).upper()
                prio = CNR_RESOLUTION_PRIORITY.get(res, 99)
                slot = f"cnr_{res}" if res else "cnr_unknown"
                ranked.append((prio, idx, slot, url))

            ranked.sort(key=lambda x: (x[0], x[1]))
            seen_urls = set()
            candidates = []
            for _, _, slot, url in ranked:
                if url in seen_urls:
                    continue
                seen_urls.add(url)
                candidates.append({"provider": "央广网", "slot": slot, "url": url})

            if not candidates:
                continue

            seen_names.add(name)
            channels.append({"name": name, "candidates": candidates})
            if limit_stations > 0 and len(channels) >= limit_stations:
                return channels

    return channels


def fetch_qingting_stations(limit_stations: int) -> list:
    req = urllib.request.Request(
        QINGTING_URL,
        headers={"User-Agent": HTTP_UA},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            body = json.loads(resp.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"qingting: HTTP {e.code}") from e
    except Exception as e:
        raise RuntimeError(f"qingting: {short_error(str(e))}") from e

    items = body.get("Data")
    if not isinstance(items, list):
        raise RuntimeError("qingting: missing Data list")

    stations = []
    for item in items:
        if not isinstance(item, dict):
            continue
        content_id = clean_str(item.get("content_id"))
        title = clean_str(item.get("title"))
        if not content_id or not title:
            continue
        candidates = [
            {
                "provider": "蜻蜓",
                "slot": "qt_hls",
                "url": f"https://ls.qingting.fm/live/{content_id}.m3u8",
            },
            {
                "provider": "蜻蜓",
                "slot": "qt_mp3_64k",
                "url": f"https://lhttp.qingting.fm/live/{content_id}/64k.mp3",
            },
        ]
        stations.append({
            "key": f"qt_{content_id}",
            "name": title,
            "category": "online",
            "province": "",
            "candidates": candidates,
        })
        if limit_stations > 0 and len(stations) >= limit_stations:
            break

    return stations


# ---------- 探测与码率估算 ----------

def fetch_url_bytes(url: str, max_bytes: int = MAX_SEGMENT_BYTES) -> tuple:
    req = urllib.request.Request(url, headers={"User-Agent": HTTP_UA})
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
        final_url = resp.geturl()
        data = resp.read(max_bytes)
        return final_url, data


def estimate_m3u8_bitrate_kbps(m3u8_url: str, depth: int = 0) -> int:
    """当 ffprobe 拿不到码率时，拉取 m3u8 第一个分片实测估算码率（kbps）。"""
    if depth > 2:
        return 0
    try:
        final_url, raw = fetch_url_bytes(m3u8_url, max_bytes=512 * 1024)
        text = raw.decode("utf-8", "replace")
    except Exception:
        return 0

    pending_dur = None
    pending_stream_inf = False
    fallback_bandwidth_bps = 0
    sub_playlist_url = None
    seg_url = None
    seg_dur = 0.0

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#EXTINF:"):
            m = re.match(r"#EXTINF:\s*([0-9]+(?:\.[0-9]+)?)", line)
            if m:
                try:
                    dur = float(m.group(1))
                    if dur > 0:
                        pending_dur = dur
                except ValueError:
                    pending_dur = None
            continue
        if line.startswith("#EXT-X-STREAM-INF:"):
            pending_stream_inf = True
            bm = re.search(r"BANDWIDTH=(\d+)", line)
            if bm and fallback_bandwidth_bps == 0:
                fallback_bandwidth_bps = parse_positive_int(bm.group(1))
            continue
        if line.startswith("#"):
            continue

        if pending_dur is not None:
            seg_url = urllib.parse.urljoin(final_url, line)
            seg_dur = pending_dur
            break
        if pending_stream_inf and sub_playlist_url is None:
            sub_playlist_url = urllib.parse.urljoin(final_url, line)
            pending_stream_inf = False

    if seg_url and seg_dur > 0:
        try:
            final_seg_url, seg_data = fetch_url_bytes(seg_url, max_bytes=MAX_SEGMENT_BYTES)
            if not seg_data:
                return 0
            kbps = (len(seg_data) * 8.0) / seg_dur / 1000.0
            if is_ts_url(final_seg_url) or is_ts_url(seg_url):
                kbps *= 0.95
            return max(1, int(round(kbps)))
        except Exception:
            return 0

    if sub_playlist_url:
        sub_kbps = estimate_m3u8_bitrate_kbps(sub_playlist_url, depth + 1)
        if sub_kbps > 0:
            return sub_kbps

    if fallback_bandwidth_bps > 0:
        return max(1, int(round(fallback_bandwidth_bps / 1000.0)))
    return 0


def probe_line(candidate: dict, dry_run: bool) -> dict:
    provider = candidate["provider"]
    slot = candidate["slot"]
    url = candidate["url"]

    if dry_run:
        return {
            "provider": provider,
            "slot": slot,
            "codec": "",
            "sample_rate": 0,
            "channels": 0,
            "bitrate_kbps": 0,
            "ok": False,
            "probe_ms": 0,
            "error": "skipped",
        }

    cmd = [
        "ffprobe", "-v", "error",
        "-user_agent", HTTP_UA,
        "-rw_timeout", str(FFPROBE_RW_TIMEOUT_US),
        "-select_streams", "a:0",
        "-show_entries", "stream=codec_name,sample_rate,channels,bit_rate:format=bit_rate,format_name",
        "-of", "json",
        "-i", url,
    ]
    t0 = time.monotonic()
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            timeout=FFPROBE_SUBPROCESS_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired:
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        return {
            "provider": provider,
            "slot": slot,
            "codec": "",
            "sample_rate": 0,
            "channels": 0,
            "bitrate_kbps": 0,
            "ok": False,
            "probe_ms": elapsed_ms,
            "error": "timeout",
        }
    except Exception as e:
        elapsed_ms = int((time.monotonic() - t0) * 1000)
        return {
            "provider": provider,
            "slot": slot,
            "codec": "",
            "sample_rate": 0,
            "channels": 0,
            "bitrate_kbps": 0,
            "ok": False,
            "probe_ms": elapsed_ms,
            "error": short_error(str(e)),
        }

    probe_ms = int((time.monotonic() - t0) * 1000)
    stdout_text = proc.stdout.decode("utf-8", "replace")
    stderr_text = proc.stderr.decode("utf-8", "replace")

    try:
        data = json.loads(stdout_text or "{}")
    except Exception:
        data = {}

    streams = data.get("streams") or []
    if not streams:
        err = short_error(stderr_text) or (
            f"ffprobe exit {proc.returncode}" if proc.returncode != 0 else "no audio stream"
        )
        return {
            "provider": provider,
            "slot": slot,
            "codec": "",
            "sample_rate": 0,
            "channels": 0,
            "bitrate_kbps": 0,
            "ok": False,
            "probe_ms": probe_ms,
            "error": err,
        }

    st = streams[0] if isinstance(streams[0], dict) else {}
    fmt = data.get("format") if isinstance(data.get("format"), dict) else {}

    codec = clean_str(st.get("codec_name"))
    sample_rate = parse_positive_int(st.get("sample_rate"))
    channels = parse_positive_int(st.get("channels"))

    stream_br = parse_positive_int(st.get("bit_rate"))
    format_br = parse_positive_int(fmt.get("bit_rate"))
    bps = stream_br or format_br
    bitrate_kbps = int(round(bps / 1000.0)) if bps > 0 else 0

    if bitrate_kbps <= 0 and is_m3u8_url(url):
        bitrate_kbps = estimate_m3u8_bitrate_kbps(url)

    return {
        "provider": provider,
        "slot": slot,
        "codec": codec,
        "sample_rate": sample_rate,
        "channels": channels,
        "bitrate_kbps": bitrate_kbps,
        "ok": True,
        "probe_ms": probe_ms,
        "error": "",
    }


def probe_station_candidates(candidates: list, dry_run: bool) -> list:
    """同一台内串行探测所有线路。"""
    return [probe_line(cand, dry_run) for cand in candidates]


def probe_batch(tasks: list, workers: int, dry_run: bool) -> list:
    """台与台之间并发探测，同一台内串行。"""
    if not tasks:
        return []
    max_workers = max(1, workers)
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        return list(executor.map(lambda cands: probe_station_candidates(cands, dry_run), tasks))


def sort_lines(lines: list) -> list:
    return sorted(
        lines,
        key=lambda x: (
            0 if x["ok"] else 1,
            -x["bitrate_kbps"],
            -x["sample_rate"],
            -x["channels"],
            x["probe_ms"],
        ),
    )


# ---------- 主流程 ----------

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="网络电台全量线路音质巡检")
    parser.add_argument("--limit-provinces", type=int, default=0, help="云听只处理前 N 个省（含国家）")
    parser.add_argument("--limit-stations", type=int, default=0, help="每个来源（云听按省）只处理前 N 个台")
    parser.add_argument("--dry-run", action="store_true", help="跳过 ffprobe 与分片下载")
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help="输出 JSON 路径")
    parser.add_argument("--workers", type=int, default=6, help="探测并发线程数（默认 6）")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    args = parse_args(argv)
    if not args.dry_run and not ffprobe_ok():
        print("ERROR: ffprobe 不可用，请安装 ffmpeg", file=sys.stderr)
        return 2

    t0 = time.monotonic()
    errors = []
    stations = {}
    national_name_to_key = {}  # norm_name_key(name) -> yt_<contentId>

    # 跟踪三个来源（云听 / 央广网 / 蜻蜓）是否整体成功
    source_ok = {"yunting": False, "cnr": False, "qingting": False}

    # ---- 1. 云听（逐省拉取并立即探测，避免 5~7 分钟签名过期） ----
    yt_client = YuntingClient()
    try:
        provinces = fetch_yunting_provinces(yt_client)
        if args.limit_provinces > 0:
            provinces = provinces[:args.limit_provinces]
        print(f"云听地区数: {len(provinces)}")

        yt_provinces_ok = 0
        for idx, (prov_code, prov_name) in enumerate(provinces, 1):
            try:
                prov_stations = fetch_yunting_province_stations(
                    yt_client, prov_code, prov_name, args.limit_stations
                )
            except Exception as e:
                err_msg = str(e)
                print(f"WARN: {err_msg}", file=sys.stderr)
                errors.append(err_msg)
                continue

            yt_provinces_ok += 1
            # 过滤掉已存在的 stationKey（保留先出现的，例如国家级优先）
            fresh_stations = [st for st in prov_stations if st["key"] not in stations]
            line_count = sum(len(st["candidates"]) for st in fresh_stations)
            print(
                f"  [{idx}/{len(provinces)}] 云听 {prov_name}({prov_code}): "
                f"{len(fresh_stations)} 台 / {line_count} 线"
            )

            probed_groups = probe_batch(
                [st["candidates"] for st in fresh_stations],
                args.workers,
                args.dry_run,
            )
            for st, lines in zip(fresh_stations, probed_groups):
                stations[st["key"]] = {
                    "name": st["name"],
                    "category": st["category"],
                    "province": st["province"],
                    "lines": sort_lines(lines),
                }
                if st["category"] == "national":
                    norm_key = norm_name_key(st["name"])
                    national_name_to_key.setdefault(norm_key, st["key"])

        if yt_provinces_ok > 0:
            source_ok["yunting"] = True
    except Exception as e:
        err_msg = str(e)
        print(f"WARN: 云听整体失败: {err_msg}", file=sys.stderr)
        errors.append(err_msg)

    # ---- 2. 央广网（拉取后立刻探测，按去空格台名归并进云听国家台） ----
    cnr_pending = {}  # target_key -> {"meta": ..., "candidates": [...], "seen_urls": set()}

    def add_cnr_candidates(station_name: str, new_cands: list, create_if_missing: bool = True):
        norm_key = norm_name_key(station_name)
        target_key = national_name_to_key.get(norm_key)
        if target_key is None:
            if not create_if_missing and f"cnr_{station_name}" not in cnr_pending:
                return
            target_key = f"cnr_{station_name}"
        bucket = cnr_pending.get(target_key)
        if bucket is None:
            bucket = {
                "name": station_name,
                "is_existing_yt": target_key in stations,
                "candidates": [],
                "seen_urls": set(),
            }
            cnr_pending[target_key] = bucket
        for cand in new_cands:
            if cand["url"] in bucket["seen_urls"]:
                continue
            bucket["seen_urls"].add(cand["url"])
            bucket["candidates"].append(cand)

    try:
        cnr_channels = fetch_cnr_channels(args.limit_stations)
        source_ok["cnr"] = True
        print(f"央广网电台数: {len(cnr_channels)}")
        for ch in cnr_channels:
            add_cnr_candidates(ch["name"], ch["candidates"], create_if_missing=True)
    except Exception as e:
        err_msg = str(e)
        print(f"WARN: 央广网整体失败: {err_msg}", file=sys.stderr)
        errors.append(err_msg)

    # 追加两条免签裸链（归并进同名云听国家台；若无同名云听台则归并进同名 cnr 台，全量模式下也可独立成站）
    for free_name, free_url in CNR_FREE_URLS:
        free_cand = [{"provider": "央广网", "slot": "cnr_free", "url": free_url}]
        add_cnr_candidates(
            free_name,
            free_cand,
            create_if_missing=(args.limit_stations <= 0),
        )

    if cnr_pending:
        cnr_keys = list(cnr_pending.keys())
        cnr_line_count = sum(len(cnr_pending[k]["candidates"]) for k in cnr_keys)
        merged_count = sum(1 for k in cnr_keys if cnr_pending[k]["is_existing_yt"])
        print(
            f"  央广网待探测: {len(cnr_keys)} 台（归并云听国家台 {merged_count}，独立 {len(cnr_keys) - merged_count}）/ "
            f"{cnr_line_count} 线"
        )
        probed_cnr = probe_batch(
            [cnr_pending[k]["candidates"] for k in cnr_keys],
            args.workers,
            args.dry_run,
        )
        for key, lines in zip(cnr_keys, probed_cnr):
            info = cnr_pending[key]
            if key in stations:
                stations[key]["lines"] = sort_lines(stations[key]["lines"] + lines)
            else:
                stations[key] = {
                    "name": info["name"],
                    "category": "national",
                    "province": "国家",
                    "lines": sort_lines(lines),
                }

    # ---- 3. 蜻蜓 ----
    try:
        qt_stations = fetch_qingting_stations(args.limit_stations)
        source_ok["qingting"] = True
        qt_line_count = sum(len(st["candidates"]) for st in qt_stations)
        print(f"蜻蜓电台数: {len(qt_stations)} 台 / {qt_line_count} 线")

        probed_qt = probe_batch(
            [st["candidates"] for st in qt_stations],
            args.workers,
            args.dry_run,
        )
        for st, lines in zip(qt_stations, probed_qt):
            stations[st["key"]] = {
                "name": st["name"],
                "category": st["category"],
                "province": st["province"],
                "lines": sort_lines(lines),
            }
    except Exception as e:
        err_msg = str(e)
        print(f"WARN: 蜻蜓整体失败: {err_msg}", file=sys.stderr)
        errors.append(err_msg)

    # ---- 汇总与写出 ----
    ordered_stations = {k: stations[k] for k in sorted(stations.keys())}
    total_lines = 0
    ok_lines = 0
    for st in ordered_stations.values():
        for ln in st["lines"]:
            total_lines += 1
            if ln["ok"]:
                ok_lines += 1
    failed_lines = total_lines - ok_lines
    elapsed_s = int(round(time.monotonic() - t0))

    output_obj = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "summary": {
            "stations": len(ordered_stations),
            "lines": total_lines,
            "ok_lines": ok_lines,
            "failed_lines": failed_lines,
            "elapsed_s": elapsed_s,
            "errors": errors,
        },
        "stations": ordered_stations,
    }

    out_path = os.path.abspath(args.output)
    out_dir = os.path.dirname(out_path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(out_path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(output_obj, f, ensure_ascii=False, indent=1)
        f.write("\n")

    print(
        f"完成 {elapsed_s}s: {len(ordered_stations)} 台 / {total_lines} 线 "
        f"(ok={ok_lines}, failed={failed_lines}, errors={len(errors)}) -> {out_path}"
    )

    if not any(source_ok.values()):
        print("ERROR: 三个来源全部失败，退出码 1", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
