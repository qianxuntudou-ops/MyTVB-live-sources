#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""直播源清单解码级审计：逐线路 ffmpeg 截帧 + volumedetect 实测音量。

背景：channels.m3u8 由 scripts/verify_and_pick.py 生成，已有的音频考核是
ffprobe 元数据级（流里有音轨、bit_rate>0 就算过），验不出「音轨静音/
画面黑屏」。本脚本对清单每条线路用**一条 ffmpeg 命令**完成解码级审计：
  - 截帧：每秒 1 帧、缩放 640 宽落盘 jpg，人工按文件名顺序翻图核对画面；
  - 测音：volumedetect 统计真实响度，mean_volume > -60dB 视为有声。
一次解码同时喂视频截图与音频测音两条支路（-t 限时放输入侧、输出侧
-an/-vn 各取一路：视频不会被 null 支路重复解码，流也只拉一遍）。

用法（需 ffmpeg 在 PATH，从仓库根运行）：
  python scripts/audit_snap.py --m3u output/channels.m3u8 --outdir output/audit
      [--report output/audit_result.json] [--limit N]
  复测（读已有汇总 JSON，只重测音频非 ok / 截帧不达标的条目，合并重写报告）：
  python scripts/audit_snap.py --retry-from output/audit_result.json --outdir output/audit
自测（不碰网络、不依赖 ffmpeg）：
  python scripts/audit_snap.py --selftest
"""
import sys
sys.dont_write_bytecode = True  # importlib 加载 verify_and_pick 时不留 __pycache__

import argparse
import concurrent.futures
import glob
import importlib.util
import json
import os
import re
import signal
import subprocess
from datetime import datetime, timezone

# ffmpeg 单条墙钟超时秒：输入侧限读 10s，20s 覆盖建连缓冲 + 编码余量
SNAP_TIMEOUT = 20
SNAP_SECONDS = 10          # 每条线路采样时长秒（输入侧 -t，理由见 run_snap_and_volume）
SNAP_RETRY_SECONDS = 6     # unknown 复测采样秒：流 stall 拖满墙钟时缩短等待再试一次
SNAP_RETRY_TIMEOUT = 15    # unknown 复测墙钟秒（配更短采样，见 process_one）
CONCURRENCY = 4            # 截帧不测带宽，4 路并发互不挤占
MIN_SNAP_BYTES = 8 * 1024  # 最大帧低于 8KB 视为纯色/黑屏疑点
MIN_MEAN_DB = -60.0        # mean_volume 高于该值才算有声
URL_MAX = 80               # JSON 里 url 截断长度
ERROR_MAX = 120            # error 摘要截断长度
PROGRESS_EVERY = 10        # 每完成多少条打一行进度
VAP_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                        "scripts", "verify_and_pick.py")  # UA / 网络超时常量来源
# volumedetect 统计行（打印在 stderr，info 级别——所以不能 -v error，会吞掉）
MEAN_DB_RE = re.compile(r"mean_volume:\s*(-?\d+(?:\.\d+)?|-inf)\s*dB")
MAX_DB_RE = re.compile(r"max_volume:\s*(-?\d+(?:\.\d+)?|-inf)\s*dB")
ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')  # #EXTINF 行内 key="value" 属性


# ---------- 纯函数判定（--selftest 覆盖，不依赖 ffmpeg/网络） ----------

def parse_m3u(text: str) -> list:
    """m3u 文本 → entry 列表；同 (channel, line) 只留第一条（先到先得）。

    URL 允许带 |User-Agent=... 后缀（IPTV 惯例）：剥离后缀并提取 UA，
    优先级 后缀 > http-user-agent 属性 > None（调用方再回落 HTTP_UA）。
    频道名取 #EXTINF 最后一个逗号之后的内容（属性值里可能带逗号）。
    """
    entries = []
    seen = set()
    pending = None
    for raw in text.splitlines():
        s = raw.strip()
        if not s:
            continue
        if s.startswith("#EXTINF"):
            attrs = dict(ATTR_RE.findall(s))
            pending = {
                "channel": s.rsplit(",", 1)[-1].strip(),
                "group": attrs.get("group-title", ""),
                "line": attrs.get("x-line") or "hd",  # 缺标注按主线路 hd 算
                "tvg_name": attrs.get("tvg-name", ""),
                "ua": attrs.get("http-user-agent") or None,
            }
        elif pending and not s.startswith("#"):
            url, _, tail = s.partition("|")  # 首个 | 之后是 IPTV 参数尾巴
            m = re.search(r"(?:^|&)User-Agent=([^&]*)", tail)
            if m:
                pending["ua"] = m.group(1)
            key = (pending["channel"], pending["line"])
            if key not in seen:
                seen.add(key)
                pending["url"] = url
                entries.append(pending)
            pending = None
    return entries


def natural_key(name: str) -> tuple:
    """频道名自然排序键：数字段按数值比（CCTV2 排 CCTV10 前）。

    每段打包成 (0, int) / (1, str)，避免不同类型段直接比较抛 TypeError。
    """
    return tuple((0, int(p)) if p.isdigit() else (1, p)
                 for p in re.split(r"(\d+)", name or "") if p != "")


def assign_snap_ids(entries: list) -> list:
    """按「频道名自然序 + 线路」排序后全局递增分配 snap 序号。

    序号即文件名前缀 snap_NNNN：同频道各线路编号相邻，翻图时挨着看。
    """
    ordered = sorted(entries, key=lambda e: (natural_key(e["channel"]), e["line"]))
    for i, e in enumerate(ordered, 1):
        e["snap_prefix"] = "snap_%04d" % i
    return ordered


def parse_db(stderr: str, regex) -> float:
    """volumedetect 输出 → dB 数值；-inf（全静音）归 None 便于 JSON 落盘。"""
    m = regex.search(stderr or "")
    if not m:
        return None
    return None if m.group(1) == "-inf" else float(m.group(1))


def stderr_tail(stderr: str) -> str:
    """stderr 压成单行取尾部作错误摘要（ffmpeg 报错总在末尾）。"""
    return re.sub(r"\s+", " ", (stderr or "")).strip()[-ERROR_MAX:]


def audio_state_of(mean_db, timed_out: bool) -> str:
    """volumedetect 结果 → 四态音频结论。

    - ok     ：mean_volume > -60dB，有声；
    - mute   ：mean_volume ≤ -60dB，疑静音；
    - fail   ：明确打不开/无音频输出（没拿到统计且不是超时）；
    - unknown：墙钟超时被杀且没拿到 volumedetect（volumedetect 只在正常
      结束时打印，流中途 stall 拖到强杀时无结论——画面在出就不是静音，
      不能当 fail 误判）。
    """
    if mean_db is not None:
        return "ok" if mean_db > MIN_MEAN_DB else "mute"
    return "unknown" if timed_out else "fail"


def needs_retry(entry: dict) -> bool:
    """旧报告条目是否要重测：音频结论非 ok，或截帧不达标。"""
    state = entry.get("audio_state") or ("ok" if entry.get("audio_ok") else "fail")
    return state != "ok" or not entry.get("snap_ok")


def result_key(e: dict) -> tuple:
    """合并键：channel + line + 完整 URL（旧 JSON 无 url_full 时退截断 url）。"""
    return (e.get("channel", ""), e.get("line", ""),
            e.get("url_full") or e.get("url", ""))


# ---------- 输入加载 ----------

def load_vap(path: str):
    """importlib 加载 verify_and_pick.py，复用 HTTP_UA / PROBE_TIMEOUT 常量。

    该文件顶层只有标准库 import 与常量/函数定义（main 有 __main__ 守卫），
    import 无副作用（做法同 logo_check.py）。
    """
    if not os.path.exists(path):
        sys.exit("verify_and_pick.py 不存在: %s（用 --vap 指定）" % path)
    spec = importlib.util.spec_from_file_location("verify_and_pick", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------- ffmpeg 截帧 + 测音 ----------

def kill_tree(proc) -> None:
    """杀掉 ffmpeg 进程树：Windows 用 taskkill /T，POSIX killpg 进程组。"""
    if proc.poll() is not None:
        return
    try:
        if os.name == "nt":
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                           capture_output=True)
        else:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except Exception:
        try:
            proc.kill()  # 兜底：杀不了树至少杀主进程
        except Exception:
            pass


def run_snap_and_volume(entry: dict, outdir: str, timeout_us: int,
                        seconds: int = SNAP_SECONDS,
                        timeout_s: int = SNAP_TIMEOUT) -> tuple:
    """一条 ffmpeg 命令完成截帧+测音；返回 (stderr 文本, 超时与否, 退出码)。

    -t 限时放**输入侧**：多输出时输出侧 -t 只约束紧随的一个输出，
    null 支路会随直播流永挂到墙钟超时，volumedetect 统计也就打不出来。
    -an/-vn 分流：视频只解码进截图支路、音频只进 volumedetect 支路。
    不能 -v error：volumedetect 的统计行是 info 级别，降了就吞掉。
    seconds/timeout_s 抽成参数供 unknown 复测用更短采样（process_one）。
    """
    prefix = os.path.join(outdir, entry["snap_prefix"] + "_%d.jpg")
    # -icy 0:ffmpeg 默认发 Icy-MetaData:1 头,部分源服务器(凤凰 phenix 入口)对该头 403
    cmd = ["ffmpeg", "-hide_banner", "-nostats", "-icy", "0"]
    if entry.get("ua"):
        cmd += ["-user_agent", entry["ua"]]
    cmd += ["-rw_timeout", str(timeout_us),
            "-t", str(seconds), "-i", entry["url"],
            "-an", "-vf", "fps=1,scale=640:-2", "-q:v", "5", prefix,
            "-vn", "-af", "volumedetect", "-f", "null", "-"]
    kwargs = {}
    if os.name != "nt":
        kwargs["start_new_session"] = True  # POSIX 独立进程组，超时 killpg 整组
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL,
                            stderr=subprocess.PIPE, **kwargs)
    timed_out = False
    try:
        _, err = proc.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        timed_out = True
        kill_tree(proc)
        _, err = proc.communicate()
    stderr = err.decode("utf-8", "replace") if err else ""
    return stderr, timed_out, proc.returncode


def clear_snaps(entry: dict, outdir: str) -> None:
    """删掉该条目已落盘的截帧：复测轮重截，避免旧帧混进 frames 计数。"""
    for p in glob.glob(os.path.join(outdir, entry["snap_prefix"] + "_*.jpg")):
        try:
            os.remove(p)
        except OSError:
            pass


def judge_one(entry: dict, outdir: str, stderr: str, timed_out: bool,
              rc: int, timeout_s: int) -> dict:
    """一轮 ffmpeg 输出 → 判定 snap_ok / audio_state / audio_ok 与错误摘要。

    audio_ok 布尔保留兼容（==ok），四态结论在 audio_state（见 audio_state_of）。
    """
    frames = sorted(glob.glob(os.path.join(outdir, entry["snap_prefix"] + "_*.jpg")))
    max_bytes = max((os.path.getsize(p) for p in frames), default=0)
    mean_db = parse_db(stderr, MEAN_DB_RE)
    state = audio_state_of(mean_db, timed_out)
    result = dict(entry)
    result.update(
        frames=len(frames),
        max_frame_bytes=max_bytes,  # 判 snap_ok 用，JSON 明细里不落
        snap_ok=len(frames) >= 1 and max_bytes > MIN_SNAP_BYTES,
        mean_volume=mean_db,
        max_volume=parse_db(stderr, MAX_DB_RE),
        audio_state=state,
        audio_ok=state == "ok",
        snap_files=[os.path.basename(p) for p in frames],
        error="",
    )
    if timed_out:
        result["error"] = "timeout(%ds)" % timeout_s
    elif rc != 0:
        # 无音轨时 null 支路报错也走到这：stderr 摘要能看出是哪类失败
        result["error"] = stderr_tail(stderr) or "exit %d" % rc
    return result


def process_one(entry: dict, outdir: str, timeout_us: int,
                retry_unknown: bool = False) -> dict:
    """审计一条线路：截帧+测音 → 四态判定；retry_unknown 时 unknown 复测一次。

    复测只针对 unknown（超时被杀且没拿到 volumedetect）：用更短采样再试，
    仍拿不到就维持 unknown，不再当 fail 误判。全量模式不重试，行为同旧版。
    """
    stderr, timed_out, rc = run_snap_and_volume(entry, outdir, timeout_us)
    result = judge_one(entry, outdir, stderr, timed_out, rc, SNAP_TIMEOUT)
    if retry_unknown and result["audio_state"] == "unknown":
        clear_snaps(entry, outdir)  # 帧不完整（可能 0 帧），复测轮统一重截
        stderr, timed_out, rc = run_snap_and_volume(
            entry, outdir, timeout_us, SNAP_RETRY_SECONDS, SNAP_RETRY_TIMEOUT)
        result = judge_one(entry, outdir, stderr, timed_out, rc,
                           SNAP_RETRY_TIMEOUT)
    return result


# ---------- 输出 ----------

def build_report(results: list) -> dict:
    """results → 汇总 dict：fail/unknown 清单（channel+line+原因）+ entries 明细。

    audio_fail 只收有明确结论的问题（mute/fail）；unknown（超时无结论）
    单列 audio_unknown 待复测，不再混进 fail。url/ua/snap_prefix/url_full
    落进明细供 --retry-from 自足重建条目（url 仍截断仅供展示）。
    """
    entries, snap_fail, audio_fail, audio_unknown = [], [], [], []
    for r in results:
        entries.append({
            "channel": r["channel"], "group": r["group"], "line": r["line"],
            "url": (r["url"] or "")[:URL_MAX],
            "url_full": r.get("url_full") or r["url"],
            "ua": r.get("ua"), "snap_prefix": r.get("snap_prefix", ""),
            "frames": r["frames"],
            "snap_ok": r["snap_ok"], "mean_volume": r["mean_volume"],
            "max_volume": r["max_volume"],
            "audio_state": r.get("audio_state", "ok" if r["audio_ok"] else "fail"),
            "audio_ok": r["audio_ok"],
            "snap_files": r["snap_files"], "error": (r["error"] or "")[:ERROR_MAX],
        })
        if not r["snap_ok"]:
            if r["frames"] == 0:
                reason = "无帧（%s）" % (r["error"] or "无视频输出")
            else:
                reason = "最大帧仅 %.1fKB，疑纯色/黑屏" % (r["max_frame_bytes"] / 1024)
            snap_fail.append({"channel": r["channel"], "line": r["line"],
                              "reason": reason})
        state = r.get("audio_state", "ok" if r["audio_ok"] else "fail")
        if state == "mute":
            audio_fail.append({"channel": r["channel"], "line": r["line"],
                               "reason": "mean_volume %.1fdB ≤ -60dB，疑静音"
                                         % r["mean_volume"]})
        elif state == "fail":
            audio_fail.append({"channel": r["channel"], "line": r["line"],
                               "reason": "无音轨/音量不可测"})
        elif state == "unknown":
            audio_unknown.append({"channel": r["channel"], "line": r["line"],
                                  "reason": "超时无 volumedetect，待复测（%s）"
                                            % (r["error"] or "timeout")})
    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "total": len(results),
        "snap_fail": snap_fail,
        "audio_fail": audio_fail,
        "audio_unknown": audio_unknown,
        "entries": entries,
    }


# ---------- 自测 ----------

def selftest() -> int:
    """内置用例：m3u 解析（去重/UA 提取）与序号分配（自然排序），不碰网络。"""
    mini = "\n".join([
        "#EXTM3U",
        "# 顶部注释行应被跳过",
        '#EXTINF:-1 tvg-name="CCTV1[1080][H264]" x-line="hd" group-title="央视",CCTV1',
        "http://a/1.m3u8|User-Agent=iPhone",
        '#EXTINF:-1 tvg-name="CCTV1[1080][H264]" x-line="hd" group-title="央视",CCTV1',
        "http://a/1-dup.m3u8",  # 同频道同线路重复，应被丢弃
        '#EXTINF:-1 tvg-name="CCTV2[720][H264]" http-user-agent="okhttp"'
        ' x-line="net" group-title="央视",CCTV2',
        "http://a/2.m3u8",
        '#EXTINF:-1 tvg-name="CCTV10[720][H264]" x-line="hd" group-title="央视",CCTV10',
        "http://a/10.m3u8",
        '#EXTINF:-1 tvg-name="凤凰中文[720][H264]" group-title="凤凰",凤凰中文',
        "http://a/fh.m3u8",  # 无 x-line、无任何 UA
    ])
    entries = parse_m3u(mini)
    ordered = assign_snap_ids(entries)
    cases = [
        ("同频道同线路去重留第一条",
         lambda: len(entries) == 4 and entries[0]["url"] == "http://a/1.m3u8"),
        ("URL 后缀剥离并提取 UA", lambda: entries[0]["ua"] == "iPhone"
         and entries[0]["url"] == "http://a/1.m3u8"),
        ("http-user-agent 属性兜底", lambda: entries[1]["ua"] == "okhttp"),
        ("无 UA 为 None 由调用方回落", lambda: entries[3]["ua"] is None),
        ("x-line 缺省回 hd", lambda: entries[3]["line"] == "hd"),
        ("自然排序 CCTV1<CCTV2<CCTV10<凤凰中文",
         lambda: [e["channel"] for e in ordered]
         == ["CCTV1", "CCTV2", "CCTV10", "凤凰中文"]),
        ("snap 前缀四位全局递增",
         lambda: [e["snap_prefix"] for e in ordered]
         == ["snap_0001", "snap_0002", "snap_0003", "snap_0004"]),
        ("mean_volume 数值解析",
         lambda: parse_db("[x] mean_volume: -25.3 dB", MEAN_DB_RE) == -25.3),
        ("-inf 静音归 None",
         lambda: parse_db("max_volume: -inf dB", MAX_DB_RE) is None),
        ("stderr 压单行截尾", lambda: len(stderr_tail("a\nb " * 100)) == ERROR_MAX),
        ("audio_state 正常响度归 ok", lambda: audio_state_of(-25.3, False) == "ok"),
        ("audio_state 低响度归 mute", lambda: audio_state_of(-70.0, False) == "mute"),
        ("audio_state 无统计非超时归 fail", lambda: audio_state_of(None, False) == "fail"),
        ("audio_state 无统计超时归 unknown", lambda: audio_state_of(None, True) == "unknown"),
        ("复测筛选：音频 ok 且截帧 ok 才跳过",
         lambda: not needs_retry({"audio_state": "ok", "snap_ok": True})
         and needs_retry({"audio_state": "unknown", "snap_ok": True})
         and needs_retry({"audio_state": "mute", "snap_ok": True})
         and needs_retry({"audio_ok": True, "snap_ok": False})
         and needs_retry({"audio_ok": False, "snap_ok": True})),
        ("合并键用完整 URL，旧格式兜底截断",
         lambda: result_key({"channel": "a", "line": "hd", "url_full": "http://full"})
         == ("a", "hd", "http://full")
         and result_key({"channel": "a", "line": "hd", "url": "http://cut"})
         == ("a", "hd", "http://cut")),
    ]
    failed = 0
    for name, fn in cases:
        if not fn():
            print("FAIL: %s" % name)
            failed += 1
    if failed:
        print("SELFTEST FAILED (%d/%d)" % (failed, len(cases)))
        return 1
    print("SELFTEST OK (%d cases)" % len(cases))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="直播源解码级审计：截帧 + volumedetect 实测音量")
    ap.add_argument("--m3u", help="channels.m3u8 清单路径")
    ap.add_argument("--outdir", help="截图 jpg 输出目录")
    ap.add_argument("--report", default="output/audit_result.json",
                    help="汇总 JSON 路径（默认 output/audit_result.json）")
    ap.add_argument("--limit", type=int, help="只审排序后前 N 条（调试）")
    ap.add_argument("--retry-from", dest="retry_from", metavar="JSON",
                    help="复测模式：读已有汇总 JSON，只重测音频非 ok / 截帧不达标条目")
    ap.add_argument("--vap", default=VAP_PATH, help="verify_and_pick.py 路径")
    ap.add_argument("--selftest", action="store_true", help="只跑内置用例，不碰网络")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    if args.retry_from:
        if not args.outdir:
            ap.error("--retry-from 复测模式需要 --outdir（重测截帧落盘）")
    elif not (args.m3u and args.outdir):
        ap.error("运行模式需要 --m3u 与 --outdir（或改用 --selftest / --retry-from）")
    vap = load_vap(args.vap)
    keep_results = []  # 复测模式里免重测、原样并入新报告的旧条目
    if args.retry_from:
        with open(args.retry_from, encoding="utf-8") as f:
            old = json.load(f)
        entries = []
        for e in old.get("entries", []):
            if needs_retry(e):
                # 从明细自足重建条目：完整 URL / UA（缺省回落 HTTP_UA）/ 截帧前缀
                # （旧 JSON 没存前缀时从 snap_files 推，推不出给 snap_re 序号）
                full_url = e.get("url_full") or e.get("url", "")
                entries.append({
                    "channel": e.get("channel", ""), "group": e.get("group", ""),
                    "line": e.get("line", "hd"), "url": full_url,
                    "url_full": full_url,
                    "ua": e.get("ua") or vap.HTTP_UA,
                    "snap_prefix": e.get("snap_prefix")
                    or re.sub(r"_\d+\.jpg$", "", (e.get("snap_files") or [""])[0])
                    or "snap_re_%04d" % (len(entries) + 1),
                })
            else:
                kr = dict(e)
                # 只作 reason 兜底（ok 条目用不到）；进度行直接索引这两个键
                kr.setdefault("max_frame_bytes", 0)
                kr.setdefault("audio_state", "ok")
                keep_results.append(kr)
        if not entries:
            print("没有需要复测的条目，原报告已全绿：%s" % args.retry_from)
            return 0
    else:
        with open(args.m3u, encoding="utf-8") as f:
            entries = parse_m3u(f.read())
        entries = assign_snap_ids(entries)
        if args.limit:
            entries = entries[:args.limit]
        for e in entries:  # UA 优先级：m3u 后缀/属性 > HTTP_UA 缺省（parse_m3u 已定）
            if not e["ua"]:
                e["ua"] = vap.HTTP_UA
        if not entries:
            print("清单里没有解析出任何条目，请检查 --m3u", file=sys.stderr)
            return 1
    os.makedirs(args.outdir, exist_ok=True)
    timeout_us = int(vap.PROBE_TIMEOUT) * 1_000_000
    if args.retry_from:
        print("复测 %d 条（原 %d 条，跳过 %d 条已 ok）| 并发 %d "
              "| 复测采 %ds / 墙钟 %ds | UA 默认: %s" % (
                  len(entries), len(entries) + len(keep_results),
                  len(keep_results), CONCURRENCY,
                  SNAP_RETRY_SECONDS, SNAP_RETRY_TIMEOUT, vap.HTTP_UA))
    else:
        print("待审 %d 条线路 | 并发 %d | 每条采 %ds | 超时 %ds | UA 默认: %s" % (
            len(entries), CONCURRENCY, SNAP_SECONDS, SNAP_TIMEOUT, vap.HTTP_UA))
    results = []
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
        futs = {pool.submit(process_one, e, args.outdir, timeout_us,
                            args.retry_from is not None): e
                for e in entries}
        for fut in concurrent.futures.as_completed(futs):
            e = futs[fut]
            try:
                r = fut.result()
            except Exception as exc:  # 单条内部异常不拖垮整轮
                r = dict(e)
                r.update(frames=0, max_frame_bytes=0, snap_ok=False,
                         mean_volume=None, max_volume=None,
                         audio_state="fail", audio_ok=False,
                         snap_files=[], error="internal: %s" % exc)
            results.append(r)
            done += 1
            if done % PROGRESS_EVERY == 0 or done == len(entries):
                print("[%d/%d] snap_fail %d | audio_fail %d | audio_unknown %d" % (
                    done, len(entries),
                    sum(1 for x in results if not x["snap_ok"]),
                    sum(1 for x in results if x["audio_state"] in ("mute", "fail")),
                    sum(1 for x in results if x["audio_state"] == "unknown")))
    results = keep_results + results  # 复测模式：旧 ok 条目按 channel+line+url 合并回
    report = build_report(results)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print("\n===== 汇总 =====")
    print("total %d | snap_ok %d / fail %d | audio_ok %d / fail %d / unknown %d" % (
        report["total"],
        report["total"] - len(report["snap_fail"]), len(report["snap_fail"]),
        report["total"] - len(report["audio_fail"]) - len(report["audio_unknown"]),
        len(report["audio_fail"]), len(report["audio_unknown"])))
    for f in report["snap_fail"]:
        print("  [snap ] %(channel)s [%(line)s] %(reason)s" % f)
    for f in report["audio_fail"]:
        print("  [audio] %(channel)s [%(line)s] %(reason)s" % f)
    for f in report["audio_unknown"]:
        print("  [audio?] %(channel)s [%(line)s] %(reason)s" % f)
    print("报告: %s\n截图: %s" % (args.report, args.outdir))
    return 0


if __name__ == "__main__":
    sys.exit(main())
