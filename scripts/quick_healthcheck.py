#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""六小时一次 HTTP 源健康快测（移植 Free-TV/IPTV 机制）。

背景：每日 verify_and_pick.py 每频道 ffprobe 实测选源，预算重。本脚本每 6 小时
对 output/channels.m3u8 当前入选的源做轻量 HTTP 快测（GET 流式读首块 16KB 即停，
不整拉流），连续 2 次判死的源在每日筛选时跳过 ffprobe（省预算）；单次死不剔除——
部分源对 runner 返回 403 但 ffprobe 仍可播，快测死≠真死，连续 2 次才认定。

状态文件 output/health.json：
{"generated_at": "...",
 "results": {"<url>": {"alive": true, "consecutive_dead": 0,
                       "last_alive_at": "2026-12-11"}}}

归并规则：本次活 → consecutive_dead 归 0 并更新 last_alive_at；本次死 → +1；
新 URL 从 0 起算；旧文件里本次未出现的 URL 原样保留不清理（量小，防上游
清单波动导致历史状态丢失）。

用法： python scripts/quick_healthcheck.py [--timeout 10] [--workers 16]
"""
import argparse
import json
import os
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(BASE_DIR, "output")
CHANNELS_PATH = os.path.join(OUT_DIR, "channels.m3u8")
HEALTH_PATH = os.path.join(OUT_DIR, "health.json")

# 默认 UA 与每日筛选（verify_and_pick.py）保持一致：部分源校验 UA，不一致会误判死
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from verify_and_pick import HTTP_UA

ALIVE_CODES = (200, 206, 302)  # 302 由 urllib 自动跟随，落到活码即活
READ_BLOCK = 16 * 1024         # 流式只读首块 16KB 即停


def parse_channels(path):
    """解析 channels.m3u8 → [(url, ua)]，ua 取 EXTINF 的 http-user-agent（无则 None）。

    条目两行一组：#EXTINF 属性行（tvg-name/tvg-logo/http-user-agent 等）
    + 下一行的地址；跳过 #EXTM3U 等注释行与空行。
    """
    entries = []
    seen = set()
    ua = None
    with open(path, encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if s.startswith("#EXTINF"):
                m = re.search(r'http-user-agent="([^"]*)"', s)
                ua = m.group(1) if m else None
            elif s and not s.startswith("#"):
                if s not in seen:  # 输出清单理论无重复，防御一下
                    seen.add(s)
                    entries.append((s, ua))
                ua = None
    return entries


def check_url(url, ua, timeout):
    """HTTP 快测：GET 拿到响应后读首块即停。200/206/302 活；403/404/5xx/超时/连接失败死。"""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": ua or HTTP_UA})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            if r.getcode() in ALIVE_CODES:
                r.read(READ_BLOCK)
                return True
            return False
    except Exception:
        return False


def merge_health(old, results_today, today, now_str):
    """状态机归并。results_today: {url: 本次是否活}。

    活 → consecutive_dead 归 0 并更新 last_alive_at；死 → +1（last_alive_at
    保持上次活着的日期）；新 URL 从 0 起算；旧状态里本次未出现的 URL 原样保留。
    """
    results = dict((old or {}).get("results") or {})
    for url, alive in results_today.items():
        prev = results.get(url) or {}
        if alive:
            results[url] = {"alive": True, "consecutive_dead": 0, "last_alive_at": today}
        else:
            results[url] = {
                "alive": False,
                "consecutive_dead": int(prev.get("consecutive_dead") or 0) + 1,
                "last_alive_at": prev.get("last_alive_at"),
            }
    return {"generated_at": now_str, "results": results}


def main():
    ap = argparse.ArgumentParser(description="六小时源健康 HTTP 快测")
    ap.add_argument("--timeout", type=float, default=10, help="单条请求超时秒数（默认 10）")
    ap.add_argument("--workers", type=int, default=16, help="并发数（默认 16）")
    args = ap.parse_args()

    if not os.path.exists(CHANNELS_PATH):
        print("ERROR: 找不到 %s，先跑一次每日筛选（verify_and_pick.py）" % CHANNELS_PATH,
              file=sys.stderr)
        return 2
    entries = parse_channels(CHANNELS_PATH)
    if not entries:
        print("ERROR: %s 未解析出任何条目" % CHANNELS_PATH, file=sys.stderr)
        return 2
    print("待测: %d 条 (%s)" % (len(entries), CHANNELS_PATH))

    old = None
    try:
        with open(HEALTH_PATH, encoding="utf-8") as f:
            old = json.load(f)
    except FileNotFoundError:
        pass
    except Exception as e:
        print("WARN: 旧 health.json 解析失败，按空状态起算: %s" % e, file=sys.stderr)

    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def work(entry):
        url, ua = entry
        return url, check_url(url, ua, args.timeout)

    results_today = {}
    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        for url, alive in ex.map(work, entries):
            results_today[url] = alive

    data = merge_health(old, results_today, today, now_str)
    results = data["results"]
    alive_n = sum(1 for st in results.values() if st.get("alive"))
    dead_n = len(results) - alive_n
    dead2_n = sum(1 for st in results.values()
                  if int(st.get("consecutive_dead") or 0) >= 2)
    print("快测完成: 本次 %d 条 | 状态库 %d 条(活 %d / 死 %d) | 连续2次死 %d（每日筛选将跳过）"
          % (len(results_today), len(results), alive_n, dead_n, dead2_n))

    os.makedirs(OUT_DIR, exist_ok=True)
    with open(HEALTH_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    print("输出: %s" % HEALTH_PATH)
    return 0


if __name__ == "__main__":
    sys.exit(main())
