#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CCTV 编号频道台标 OCR 抽查（issue#197 试验，观察模式）。

背景：清单由 scripts/verify_and_pick.py 生成，只验技术指标（分辨率/音频/带宽），
验不出「上游把别台标成了 CCTV 某台」（issue#197：一条春晚录播被 best-fan 标成
CCTV2 入选）。本脚本对 report.json 里 CCTV 编号频道的入选线路逐条抽 3 帧，
OCR 读左上角台标，与频道名期望的台标比对，自动暴露疑似错标。

观察模式：只打印结果（含机器可读 JSON 段），不写 output/、不改清单、不提交。

已知局限（设计上就拦不住的，先说清楚）：
1. 测试卡/黑屏类错标没有台标可读，OCR 得到空文本只能记 unknown，拦不住
   （这类此前靠人工抽帧发现，如 hebtv 测试信号被标 CCTV13）。
2. CGTN 系不校验：台标写法与编号频道差异大，本试验只覆盖 CCTV 编号频道。
3. 识别率待实测：直播台标小、半透明，tesseract 英文模型读它的准确率没有
   先验数据，本试验本身就是测这个。

用法（ubuntu-latest，需 ffmpeg + tesseract-ocr）：
  python scripts/logo_check.py --report output/report.json \
      --m3u output/channels.m3u8 --vap scripts/verify_and_pick.py \
      --outdir /tmp/logo
自测（不依赖 ffmpeg/tesseract）：
  python scripts/logo_check.py --selftest
"""
import sys
sys.dont_write_bytecode = True  # importlib 加载 verify_and_pick 时不留 __pycache__

import argparse
import glob
import importlib.util
import json
import os
import re
import subprocess

# 只放行 CCTV1–17 与 CCTV5+：CGTN 系不以 CCTV+数字开头、CCTV4K/8K 尾部带
# 字母，都天然不匹配（结尾锚定是关键，否则 CCTV4K 会混进 CCTV4）
CCTV_ENTRY_RE = re.compile(r"^CCTV\d+(\+)?$")
# 数字后不能再紧跟数字（CCTV1320 这种时间戳/串号不算台标）；\d{1,2} 覆盖 1–17
LOGO_RE = re.compile(r"CCTV(\d{1,2})(\+?)(?!\d)")
FRAMES_PER_ENTRY = 3
EXTRACT_TIMEOUT = 45   # ffmpeg 单条抽帧子进程超时秒
OCR_TIMEOUT = 20       # ffmpeg 裁剪/缩放与 tesseract 单张图子进程超时秒


# ---------- 纯函数判定（--selftest 覆盖，不依赖外部工具） ----------

def normalize_ocr(text: str) -> str:
    """OCR 原文 → 只留 A-Z0-9+ 的大写串（中文/空格/标点/换行全去掉）。"""
    return re.sub(r"[^A-Z0-9+]", "", (text or "").upper())


def extract_logos(norm: str) -> set:
    """从 normalize 后文本提取全部 CCTV 台标：CCTV1 / CCTV5+ / CCTV13。"""
    return {"CCTV%s%s" % (m.group(1), m.group(2))
            for m in LOGO_RE.finditer(norm or "")}


def expected_logo(channel: str) -> str:
    """清单频道名 → 期望台标：CCTV5+ 台标带加号，其余 CCTV<数字> 原样。"""
    m = re.match(r"^(CCTV\d{1,2})(\+?)$", channel or "")
    return (m.group(1) + m.group(2)) if m else channel


def judge_frame(expected: str, logos: set) -> str:
    """单帧判定：读到期望台标 match；读到别的 CCTV 台标 mismatch；都没读到 unknown。"""
    if expected in logos:
        return "match"
    if logos:
        return "mismatch"
    return "unknown"


def judge_entry(expected: str, frames) -> str:
    """全部帧投票：任一帧 match → match；无 match 但有 mismatch → mismatch；
    其余（全 unknown）→ unknown；一帧都没有 → error。"""
    if not frames:
        return "error"
    if any(f == "match" for f in frames):
        return "match"
    if any(f == "mismatch" for f in frames):
        return "mismatch"
    return "unknown"


# ---------- 输入加载 ----------

def load_vap(path: str):
    """importlib 加载 verify_and_pick.py，取 HTTP_UA / PROBE_TIMEOUT 常量。

    该文件顶层只有常量与函数定义（main 有 __main__ 守卫），import 无副作用。
    """
    spec = importlib.util.spec_from_file_location("verify_and_pick", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def parse_ua_map(m3u_path: str) -> dict:
    """channels.m3u8 → {url: http-user-agent}；无 UA 属性的 URL 不入表。"""
    ua_by_url = {}
    pending = None
    with open(m3u_path, encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if s.startswith("#EXTINF"):
                m = re.search(r'http-user-agent="([^"]*)"', s)
                pending = m.group(1) if m else None
            elif s and not s.startswith("#") and pending:
                ua_by_url[s] = pending
                pending = None
    return ua_by_url


def pick_cctv_entries(channels: list, ua_by_url: dict, default_ua: str) -> list:
    r"""report.json 的 channels → 央视组 CCTV 编号频道条目。

    正则 ^CCTV\d+(\+)?$ 只放行 CCTV1–17 与 CCTV5+：CGTN 系与 CCTV4K/8K
    都不匹配（见 CCTV_ENTRY_RE 注释）。UA 优先取 m3u 里该 URL 的
    http-user-agent 属性，没有用 verify_and_pick.HTTP_UA。
    """
    out = []
    for c in channels or []:
        if (c.get("group") or "") != "央视":
            continue
        ch = (c.get("channel") or "").strip()
        if not CCTV_ENTRY_RE.match(ch):
            continue
        out.append({
            "channel": ch,
            "line": c.get("line") or "hd",
            "url": c.get("url") or "",
            "ua": ua_by_url.get(c.get("url")) or default_ua,
        })
    return out


# ---------- ffmpeg 抽帧 / tesseract OCR ----------

def extract_full_frames(url: str, ua: str, timeout_us: int, outdir: str) -> list:
    """直播流抽 3 帧（每 3 秒 1 帧）；失败/超时返回已生成的帧（可能为空）。"""
    cmd = [
        "ffmpeg", "-v", "error",
        "-user_agent", ua,
        "-rw_timeout", str(timeout_us),
        "-i", url,
        "-vf", "fps=1/3",
        "-frames:v", str(FRAMES_PER_ENTRY),
        "-q:v", "2",
        os.path.join(outdir, "full_%02d.jpg"),
    ]
    try:
        subprocess.run(cmd, capture_output=True, timeout=EXTRACT_TIMEOUT)
    except subprocess.TimeoutExpired:
        pass
    return sorted(glob.glob(os.path.join(outdir, "full_*.jpg")))


def crop_corner(full_path: str):
    """左上角裁剪（32%宽×17%高）+ 2 倍放大，供 OCR 读台标。失败返回 None。"""
    crop_path = full_path.replace("full_", "crop_", 1)
    cmd = [
        "ffmpeg", "-v", "error", "-i", full_path,
        "-vf", "crop=iw*0.32:ih*0.17:0:0,scale=iw*2:ih*2:flags=lanczos",
        "-q:v", "2", crop_path,
    ]
    try:
        subprocess.run(cmd, capture_output=True, timeout=OCR_TIMEOUT)
    except Exception:
        return None
    return crop_path if os.path.exists(crop_path) else None


def make_small(full_path: str):
    """全帧缩到宽 960 的对照图（验证整帧 OCR 能否读到台标）。失败返回 None。"""
    small_path = full_path.replace("full_", "small_", 1)
    cmd = ["ffmpeg", "-v", "error", "-i", full_path,
           "-vf", "scale=960:-2", "-q:v", "2", small_path]
    try:
        subprocess.run(cmd, capture_output=True, timeout=OCR_TIMEOUT)
    except Exception:
        return None
    return small_path if os.path.exists(small_path) else None


def run_ocr(img_path, psm: int) -> str:
    """tesseract 单张图 OCR；图片缺失/子进程失败/超时一律返回空文本。"""
    if not img_path:
        return ""
    try:
        p = subprocess.run(
            ["tesseract", img_path, "stdout", "--psm", str(psm), "-l", "eng"],
            capture_output=True, timeout=OCR_TIMEOUT)
        return p.stdout.decode("utf-8", "replace")
    except Exception:
        return ""


# ---------- 单条线路处理 ----------

def process_entry(entry: dict, outdir: str, timeout_us: int) -> dict:
    """抽帧 + OCR + 判定一条线路；返回含 verdict 的结果 dict。"""
    subdir = os.path.join(outdir, "%s_%s" % (entry["channel"], entry["line"]))
    os.makedirs(subdir, exist_ok=True)
    result = dict(entry)
    result["expected"] = expected_logo(entry["channel"])
    result["frames"] = []
    result["frame_raws"] = []
    result["full_frame_logos"] = []
    fulls = extract_full_frames(entry["url"], entry["ua"], timeout_us, subdir)
    if not fulls:
        result["verdict"] = "error"
        return result
    frame_texts = []   # 每帧 crop 的 normalize 文本（psm6|psm7，JSON 输出用）
    frame_logos = []   # 每帧 crop 读到的台标集合（投票用）
    frame_raws = []    # 每帧 crop 的 OCR 原文（人读表展示用）
    full_logos = set()
    for full in fulls:
        crop = crop_corner(full)
        small = make_small(full)
        raw6 = run_ocr(crop, 6)
        raw7 = run_ocr(crop, 7)
        small_raw = run_ocr(small, 11)
        n6, n7 = normalize_ocr(raw6), normalize_ocr(raw7)
        frame_texts.append(n6 + "|" + n7)
        frame_logos.append(extract_logos(n6) | extract_logos(n7))
        frame_raws.append(" ".join((raw6 + " " + raw7).split()))
        full_logos |= extract_logos(normalize_ocr(small_raw))
    verdicts = [judge_frame(result["expected"], l) for l in frame_logos]
    result["verdict"] = judge_entry(result["expected"], verdicts)
    result["frames"] = frame_texts
    result["frame_raws"] = frame_raws
    result["full_frame_logos"] = sorted(full_logos)
    return result


# ---------- 输出 ----------

def print_report(results: list):
    print("\n===== 逐条结果 =====")
    for r in results:
        raws = " ~ ".join(t[:50] for t in r["frame_raws"]) or "-"
        print("%s | %s | %s | 期望 %s | 帧读文: %s | 全帧台标: %s" % (
            r["channel"], r["line"], r["verdict"], r["expected"], raws,
            ",".join(r["full_frame_logos"]) or "-"))
    counts = {"match": 0, "mismatch": 0, "unknown": 0, "error": 0}
    for r in results:
        counts[r["verdict"]] = counts.get(r["verdict"], 0) + 1
    print("\n===== 汇总 =====")
    print("match: %(match)d  mismatch: %(mismatch)d  unknown: %(unknown)d  error: %(error)d" % counts)
    for v in ("mismatch", "unknown"):
        rows = [r for r in results if r["verdict"] == v]
        if rows:
            print("%s 明细:" % v)
            for r in rows:
                print("  %s %s %s" % (r["channel"], r["line"], r["url"]))
    print("\nLOGO_POC_JSON_BEGIN")
    print(json.dumps([
        {"channel": r["channel"], "line": r["line"], "url": r["url"],
         "verdict": r["verdict"], "expected": r["expected"],
         "frames": r["frames"], "full_frame_logos": r["full_frame_logos"]}
        for r in results], ensure_ascii=False))
    print("LOGO_POC_JSON_END")


def selftest() -> int:
    """内置判定函数用例，全部通过输出 SELFTEST OK，任一失败非零退出。"""
    cases = [
        ("normalize", lambda: normalize_ocr("cc tv -2 财经\n") == "CCTV2"),
        ("extract CCTV1", lambda: extract_logos("CCTV1") == {"CCTV1"}),
        ("extract CCTV13NEWS", lambda: extract_logos("CCTV13NEWS") == {"CCTV13"}),
        ("extract CCTV5+", lambda: extract_logos("CCTV5+") == {"CCTV5+"}),
        ("extract CCTV1320", lambda: extract_logos("CCTV1320") == set()),
        ("extract CGTN", lambda: extract_logos("CGTN") == set()),
        ("expected CCTV5+", lambda: expected_logo("CCTV5+") == "CCTV5+"),
        ("expected CCTV13", lambda: expected_logo("CCTV13") == "CCTV13"),
        ("frame mismatch", lambda: judge_frame("CCTV2", {"CCTV1"}) == "mismatch"),
        ("frame match", lambda: judge_frame("CCTV2", {"CCTV2", "CCTV1"}) == "match"),
        ("frame unknown", lambda: judge_frame("CCTV2", set()) == "unknown"),
        ("entry mismatch", lambda: judge_entry("CCTV2", ["unknown", "mismatch", "unknown"]) == "mismatch"),
        ("entry match", lambda: judge_entry("CCTV2", ["mismatch", "match"]) == "match"),
        ("entry error", lambda: judge_entry("CCTV2", []) == "error"),
    ]
    failed = 0
    for name, fn in cases:
        if not fn():
            print("FAIL: %s" % name)
            failed += 1
    if failed:
        print("SELFTEST FAILED (%d/%d)" % (failed, len(cases)))
        return 1
    print("SELFTEST OK")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="CCTV 台标 OCR 抽查（issue#197 试验）")
    ap.add_argument("--report", help="output/report.json 路径")
    ap.add_argument("--m3u", help="output/channels.m3u8 路径")
    ap.add_argument("--vap", help="scripts/verify_and_pick.py 路径")
    ap.add_argument("--outdir", help="抽帧图输出目录（不写 output/）")
    ap.add_argument("--selftest", action="store_true", help="只跑内置判定用例")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    if not (args.report and args.m3u and args.vap and args.outdir):
        ap.error("运行模式需要 --report/--m3u/--vap/--outdir（或改用 --selftest）")
    vap = load_vap(args.vap)
    with open(args.report, encoding="utf-8") as f:
        report = json.load(f)
    ua_by_url = parse_ua_map(args.m3u)
    entries = pick_cctv_entries(report.get("channels"), ua_by_url, vap.HTTP_UA)
    if not entries:
        print("没有选中任何 CCTV 编号频道条目，请检查 report/m3u", file=sys.stderr)
        return 1
    os.makedirs(args.outdir, exist_ok=True)
    timeout_us = int(vap.PROBE_TIMEOUT) * 1_000_000
    print("选中 %d 条线路（UA 默认: %s）" % (len(entries), vap.HTTP_UA))
    results = []
    for i, e in enumerate(entries, 1):
        try:
            r = process_entry(e, args.outdir, timeout_us)
        except Exception as exc:
            print("WARN: %s %s 处理异常: %s" % (e["channel"], e["line"], exc),
                  file=sys.stderr)
            r = dict(e)
            r.update(expected=expected_logo(e["channel"]), verdict="error",
                     frames=[], frame_raws=[], full_frame_logos=[])
        results.append(r)
        print("[%d/%d] %s %s %s" % (i, len(entries), e["channel"], e["line"], r["verdict"]))
    print_report(results)
    return 0


if __name__ == "__main__":
    sys.exit(main())
