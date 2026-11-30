#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每日频道最优源筛选。

目标：同一频道只输出一条「可播放的最高画质源」。

规则（用户 2026-11-30 定）：
1. 数据源：best-fan/iptv-sources 的三个 status m3u8（Jenkins 每日 05:26 自动构建，
   tvg-name 已含 [分辨率] 与 [S/F] 状态标注）。
2. 预筛：标注分辨率 < 720 的源**直接丢弃，不探测**（省时间）。
3. 探测：ffprobe 真拉流（不只看 HTTP 200），取 stream 真实 width/height/codec；
   真实分辨率 < 720 的也丢弃（标注可能不准）。
4. 择优：每个频道按标注分辨率降序探测，**命中第一条即停**——拿到的就是该频道
   当前可播放的最高画质源。1080 全失败才降级探 720。
5. 输出：channels.m3u8（每频道一条，带 [WxH][codec] 标注）+ report.json。

退出码 0；若 ffprobe 缺失输出明确错误（CI 里 ffmpeg 预装）。
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(BASE_DIR, "output")

SOURCES = [
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_cctv_status.m3u8", "央视"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_province_status.m3u8", "卫视"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_pay_status.m3u8", "付费"),
]

MIN_HEIGHT = 720          # 低于此分辨率的源不探测（用户规则）
PROBE_TIMEOUT = 15        # ffprobe 单条超时秒数
MAX_PROBE_PER_CHANNEL = 6 # 单频道最多探测几条（防止某频道源全坏时耗时爆炸）
HTTP_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"


# ---------- 解析 ----------

def norm_channel(name: str) -> str:
    """频道名归一化：去标注/空格/横线，CCTV1 综合→CCTV1。"""
    n = re.sub(r"\[[^\]]*\]", "", name).strip()
    n = n.upper().replace("-", "").replace(" ", "").replace("　", "")
    m = re.match(r"CCTV(\d+)\+?", n)
    if m:
        return "CCTV" + m.group(1)
    return n


def fetch(url: str, retries: int = 4) -> str:
    """拉取上游文件，SSL/网络抖动重试（代理或 GitHub 偶发 EOF）。"""
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": HTTP_UA})
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:
            last = e
            time.sleep(2 * (i + 1))
    raise last


def parse_status_m3u8(text: str, group: str):
    """解析 best-fan status m3u8 → 条目列表。

    #EXTINF:-1 tvg-name="CCTV1[1080][S]" ... response-time="120ms",CCTV1
    http://...
    """
    items = []
    pending = None
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("#EXTINF"):
            attr, _, title = s.partition(",")
            m_name = re.search(r'tvg-name="([^"]+)"', attr)
            raw = m_name.group(1) if m_name else title
            res = re.search(r"\[(\d{3,4})\]", raw)
            verified = "[S]" in raw
            m_rt = re.search(r'response-time="(\d+)ms"', attr)
            pending = {
                "raw": raw,
                "name": re.sub(r"\[[^\]]*\]", "", raw).strip() or title.strip(),
                "channel": norm_channel(raw),
                "height": int(res.group(1)) if res else 0,
                "verified": verified,
                "rt_ms": int(m_rt.group(1)) if m_rt else 9999,
                "group": group,
            }
        elif s and not s.startswith("#") and pending is not None:
            pending["url"] = s
            items.append(pending)
            pending = None
    return items


# ---------- 探测 ----------

def ffprobe_ok() -> bool:
    try:
        subprocess.run(["ffprobe", "-version"], capture_output=True, timeout=10, check=True)
        return True
    except Exception:
        return False


def probe(url: str):
    """ffprobe 真拉流，返回真实分辨率；失败返回 None。"""
    cmd = [
        "ffprobe", "-v", "error",
        "-rw_timeout", str(PROBE_TIMEOUT * 1_000_000),
        "-select_streams", "v:0",
        "-show_entries", "stream=codec_name,width,height",
        "-of", "json",
        "-i", url,
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=PROBE_TIMEOUT + 8)
        data = json.loads(p.stdout.decode("utf-8", "replace") or "{}")
        streams = data.get("streams") or []
        if not streams:
            return None
        st = streams[0]
        w, h = int(st.get("width") or 0), int(st.get("height") or 0)
        if w <= 0 or h <= 0:
            return None
        return {"w": w, "h": h, "codec": st.get("codec_name") or "?"}
    except Exception:
        return None


def pick_best_for_channel(channel: str, candidates: list, stats: dict):
    """按标注分辨率降序探测，命中即停。返回最优条目(含真实分辨率)或 None。"""
    # 标注分辨率降序、响应时间升序
    candidates.sort(key=lambda x: (-x["height"], x["rt_ms"]))
    tried = 0
    for c in candidates:
        if tried >= MAX_PROBE_PER_CHANNEL:
            break
        tried += 1
        stats["probes"] += 1
        real = probe(c["url"])
        if real is None:
            stats["probe_fail"] += 1
            continue
        if real["h"] < MIN_HEIGHT:
            stats["probe_lowres"] += 1
            continue
        out = dict(c)
        out.update(real_h=real["h"], real_w=real["w"], codec=real["codec"])
        return out
    return None


# ---------- 输出 ----------

def write_outputs(picked: list, skipped_lowres: int, stats: dict, source_date: str):
    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "#EXTM3U",
        "# 每频道一条最高画质可播源 | 生成: %s | 上游快照: %s" % (now, source_date),
        "# 筛选: 标注<720 不探测; ffprobe 实测真实分辨率; 同频道择优",
    ]
    order = {"央视": 0, "卫视": 1, "付费": 2}
    for it in sorted(picked, key=lambda x: (order.get(x["group"], 9), x["channel"])):
        lines.append(
            '#EXTINF:-1 tvg-name="{name}[{h}][{codec}]" group-title="{group}",{name}'.format(
                name=it["name"], h=it["real_h"], codec=it["codec"].upper(), group=it["group"]
            )
        )
        lines.append(it["url"])
    with open(os.path.join(OUT_DIR, "channels.m3u8"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    report = {
        "generated_at": now,
        "source_snapshot": source_date,
        "channels_kept": len(picked),
        "skipped_lowres_declared": skipped_lowres,
        "probe_total": stats["probes"],
        "probe_failed": stats["probe_fail"],
        "probe_lowres_real": stats["probe_lowres"],
        "res_distribution": {},
        "channels": [
            {"channel": it["channel"], "name": it["name"], "group": it["group"],
             "real": "%dx%d" % (it["real_w"], it["real_h"]), "codec": it["codec"],
             "declared": it["height"], "url": it["url"]}
            for it in picked
        ],
    }
    for it in picked:
        k = "%dp" % it["real_h"]
        report["res_distribution"][k] = report["res_distribution"].get(k, 0) + 1
    with open(os.path.join(OUT_DIR, "report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    return report


def main():
    if not ffprobe_ok():
        print("ERROR: ffprobe 不可用，请安装 ffmpeg（CI runner 已预装）", file=sys.stderr)
        return 2

    all_items = []
    source_date = "?"
    for url, group in SOURCES:
        try:
            text = fetch(url)
        except Exception as e:
            print("WARN: 拉取失败 %s: %s" % (url, e), file=sys.stderr)
            continue
        for line in text.splitlines():
            if line.startswith("#DATE:"):
                source_date = line.split(":", 1)[1].strip()
                break
        parsed = parse_status_m3u8(text, group)
        print("解析 %s: %d 条" % (group, len(parsed)))
        all_items.extend(parsed)

    # 只留 [S] 且标注 >= 720（低于 720 不探测）
    usable = [i for i in all_items if i["verified"] and i["height"] >= MIN_HEIGHT]
    skipped = len([i for i in all_items if i["verified"] and i["height"] < MIN_HEIGHT])
    print("候选: %d 条（丢弃标注<720: %d 条，未验证: %d 条）"
          % (len(usable), skipped, len([i for i in all_items if not i["verified"]])))

    # 按频道归组
    by_channel = {}
    for it in usable:
        by_channel.setdefault(it["channel"], []).append(it)
    print("频道数: %d" % len(by_channel))

    stats = {"probes": 0, "probe_fail": 0, "probe_lowres": 0}
    picked = []
    t0 = time.time()
    # 频道级并发（每频道内部串行、命中即停）
    def work(item):
        ch, cands = item
        best = pick_best_for_channel(ch, cands, stats)
        if best:
            return best
        print("  无可用源: %s" % ch)
        return None

    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(work, sorted(by_channel.items())))
    picked = [r for r in results if r]

    report = write_outputs(picked, skipped, stats, source_date)
    print("\n完成 %.0fs: 频道 %d/%d 有可用源, 探测 %d 次(失败 %d, 低清 %d)"
          % (time.time() - t0, len(picked), len(by_channel),
             stats["probes"], stats["probe_fail"], stats["probe_lowres"]))
    print("分辨率分布:", report["res_distribution"])
    print("输出: output/channels.m3u8, output/report.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
