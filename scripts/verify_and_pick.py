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
    # ---- 带分辨率/状态标注的上游（status m3u8，tvg-name 含 [1080][S]）----
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_cctv_status.m3u8", "央视", "bestfan"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_province_status.m3u8", "卫视", "bestfan"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_pay_status.m3u8", "付费", "bestfan"),
    # ---- 无标注的手工维护源（分辨率未知，作为候补：有标注源全失败才探测）----
    ("https://raw.githubusercontent.com/suxuang/myIPTV/main/ipv4.m3u", "auto", "plain"),
    ("https://raw.githubusercontent.com/akiralereal/iptv/main/IPTV.m3u", "auto", "plain"),
]

MIN_HEIGHT = 720          # 低于此分辨率的源不探测（用户规则）
PROBE_TIMEOUT = 15        # ffprobe 单条超时秒数
MAX_PROBE_PER_CHANNEL = 8 # 单频道最多探测几条（多上游后候选变多，仍靠命中即停省时）
MAX_FALLBACK_PROBE = 3    # HEVC 主源时额外探测 H264 回退的预算
HTTP_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

# 频道过滤：只要直播台，排除点播/轮播类（多上游里混入大量「X电影/X剧场/X经典」轮播频道）
EXCLUDE_KEYWORDS = (
    "电影", "劇場", "剧场", "影院", "點播", "点播", "輪播", "轮播", "电视剧", "電視劇",
    "动画片", "動畫片", "动漫", "動漫", "曲艺", "曲藝", "音樂", "音乐", "春晚",
    "专场", "專場", "合集", "金曲", "经典", "經典", "片库", "片庫",
)


def is_flv(url: str) -> bool:
    """FLV 直播流判定：.flv 扩展名或凤凰官方签名入口（phenix.php 302 到 FLV）。"""
    u = url.lower()
    return ".flv" in u or "phenix.php" in u


# 人工拉黑：ffprobe 能过、内容却不对的源（上游把别台/测试卡标成了目标频道）。
# 抽帧核查发现后加在这里，URL 子串命中即不进候选；每条都写明日期与实证内容。
BLACKLIST_URL_PARTS = (
    # 2026-12-01 用户反馈 CCTV13 黑屏测试卡：hebtv 河北纪实流被上游标成 CCTV13，画面是 TVU networks 测试信号
    "event.pull.hebtv.com/jishi/cp1.m3u8",
    # 2026-12-01 抽帧核查：该网关 0123 频道实际是「SCAG 体育频道」，不是四川卫视
    "218.13.139.26:9901/tsfile/live/0123_1",
)


def is_blacklisted(url: str) -> bool:
    return any(p in url for p in BLACKLIST_URL_PARTS)


def is_live_channel(name: str) -> bool:
    return not any(k in name for k in EXCLUDE_KEYWORDS)


# ---------- 解析 ----------

def clean_name(raw: str) -> str:
    """清洗频道名：个别上游 EXTINF 属性混乱，tvg-name 里嵌了属性串（含引号会破坏 m3u 输出）。"""
    n = re.sub(r'tvg-[a-z-]+="[^"]*"', "", raw or "")
    n = re.sub(r'group-title="[^"]*"', "", n)
    n = re.sub(r'http-user-agent="[^"]*"', "", n)
    n = n.replace('"', "").replace("[", "").replace("]", "")
    return n.strip(" ,	")


def norm_channel(name: str) -> str:
    """频道名归一化：去标注/空格/横线，CCTV1 综合→CCTV1。"""
    n = re.sub(r"\[[^\]]*\]", "", name).strip()
    n = n.upper().replace("-", "").replace(" ", "").replace("　", "")
    m = re.match(r"CCTV(\d+)\+?", n)
    if m:
        return "CCTV" + m.group(1)
    return n


def natural_key(name: str):
    """自然排序键：CCTV2 排在 CCTV10 前面（字符串字典序会把 10/11 排到 2 前面）。"""
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", name)]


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
                "name": clean_name(re.sub(r"\[[^\]]*\]", "", raw).strip() or title.strip()),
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


def http_alive(url: str, ua: str = None) -> bool:
    """快速 HTTP 预筛：2.5s 内拿到 m3u8(#EXTM3U) 或 FLV(FLV) 才算活链。

    凤凰官方源是 FLV 直播流；部分源还必须带上游 UA（如 iPhone）才肯跳转——
    两者缺一都会把可播源误判成死链。
    """
    try:
        req = urllib.request.Request(url, headers={"User-Agent": ua or HTTP_UA})
        with urllib.request.urlopen(req, timeout=2.5) as r:
            head = r.read(8)
        return head.lstrip()[:7].lower() == b"#extm3u" or head[:3] == b"FLV"
    except Exception:
        return False


def probe(url: str, ua: str = None):
    """ffprobe 真拉流，返回真实分辨率；失败返回 None。先 HTTP 预筛砍死链。"""
    if not http_alive(url, ua):
        return None
    cmd = [
        "ffprobe", "-v", "error",
        "-user_agent", ua or HTTP_UA,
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


def parse_plain_m3u8(text: str, group: str):
    """解析无状态标注的普通 m3u（suxuang 等手工维护源）。

    无 [S] 状态、无分辨率标注 → verified 视为 True（没有的更差信息，靠探测判真伪），
    height=0 表示未知（择优时排在已标注源之后，避免盲探大堆低清源）。
    """
    items = []
    pending = None
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("#EXTINF"):
            attr, _, title = s.partition(",")
            m_name = re.search(r'tvg-name="([^"]+)"', attr)
            m_grp = re.search(r'group-title="([^"]*)"', attr)
            raw = (m_name.group(1) if m_name else "") or title.strip()
            res = re.search(r"\[(\d{3,4})\]", raw)
            ua_m = re.search(r'http-user-agent="([^"]*)"', attr)
            pending = {
                "raw": raw,
                "name": clean_name(re.sub(r"\[[^\]]*\]", "", raw).strip() or title.strip()),
                "channel": norm_channel(raw),
                "height": int(res.group(1)) if res else 0,
                "verified": True,
                "rt_ms": 9999,
                # 上游声明的 UA（如凤凰官方 FLV 需 iPhone UA）探测与输出都要带
                "ua": ua_m.group(1) if ua_m else None,
                # 上游分组名只留作点播过滤判断，不参与输出分组（输出统一重新归类）
                "src_group": (m_grp.group(1) if m_grp else "") or "",
                "group": "auto",
            }
        elif s and not s.startswith("#") and pending is not None:
            pending["url"] = s
            items.append(pending)
            pending = None
    return items


def pick_best_for_channel(channel: str, candidates: list, stats: dict):
    # 排序：已标注分辨率优先(高→低) → 同分辨率下不依赖特殊 UA 的优先
    #（如凤凰官方直链 FLV 优先于 phenix.php 签名入口：后者对客户端网络/UA 更敏感）
    candidates.sort(key=lambda x: (
        0 if x["height"] else 1,
        -(x["height"] or 0),
        0 if not x.get("ua") else 1,
        x["rt_ms"],
    ))
    tried = 0
    for c in candidates:
        if tried >= MAX_PROBE_PER_CHANNEL:
            break
        tried += 1
        stats["probes"] += 1
        real = probe(c["url"], c.get("ua"))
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


def pick_h264_fallback(candidates: list, main: dict, stats: dict):
    """主源是 HEVC 时，额外探测同频道的一条 H.264 源作回退（无 HEVC 硬解的设备用）。

    预算：最多多探 MAX_FALLBACK_PROBE 条，避免单频道耗时翻倍。
    分辨率要求与主源一致（>= MIN_HEIGHT），优先高分辨率。
    """
    tried = 0
    for c in sorted(candidates, key=lambda x: (0 if x["height"] else 1, -(x["height"] or 0), x["rt_ms"])):
        if c["url"] == main["url"]:
            continue
        if tried >= MAX_FALLBACK_PROBE:
            break
        tried += 1
        stats["probes"] += 1
        real = probe(c["url"], c.get("ua"))
        if real is None or real["h"] < MIN_HEIGHT:
            continue
        if real["codec"] in ("h264", "avc", "h264_v4l2m2m"):
            out = dict(c)
            out.update(real_h=real["h"], real_w=real["w"], codec="h264", is_fallback=True)
            return out
    return None


# ---------- 输出 ----------

def write_outputs(picked: list, lowres_names: list, stats: dict, source_date: str):
    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "#EXTM3U",
        "# 每频道一条最高画质可播源 | 生成: %s | 上游快照: %s" % (now, source_date),
        "# 筛选: 标注<720 不探测; ffprobe 实测真实分辨率; 同频道择优",
    ]
    order = {"央视": 0, "卫视": 1, "凤凰": 2, "付费": 3}
    for it in sorted(picked, key=lambda x: (order.get(x["group"], 9), natural_key(x["channel"]))):
        lines.append(
            '#EXTINF:-1 tvg-name="{name}[{h}][{codec}]{fb}{fmt}"{ua} group-title="{group}",{name}'.format(
                name=it["name"], h=it["real_h"], codec=it["codec"].upper(), group=it["group"],
                fb="[FB]" if it.get("is_fallback") else "",
                # FLV 容器标记：app 端按 ProgresiveMediaSource 播放（HLS 则是 m3u8）
                fmt="[FLV]" if is_flv(it["url"]) else "",
                ua=(' http-user-agent="%s"' % it["ua"]) if it.get("ua") else ""
            )
        )
        lines.append(it["url"])
    with open(os.path.join(OUT_DIR, "channels.m3u8"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    report = {
        "generated_at": now,
        "source_snapshot": source_date,
        "channels_kept": len(picked),
        "skipped_lowres_declared": len(lowres_names),
        "skipped_lowres_channels": lowres_names,
        "probe_total": stats["probes"],
        "probe_failed": stats["probe_fail"],
        "probe_lowres_real": stats["probe_lowres"],
        "res_distribution": {},
        "channels": [
            {"channel": it["channel"], "name": it["name"], "group": it["group"],
             "real": "%dx%d" % (it["real_w"], it["real_h"]), "codec": it["codec"],
             "declared": it["height"], "fallback": bool(it.get("is_fallback")), "url": it["url"]}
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
    for url, group, fmt in SOURCES:
        try:
            text = fetch(url)
        except Exception as e:
            print("WARN: 拉取失败 %s: %s" % (url, e), file=sys.stderr)
            continue
        if fmt == "bestfan":
            for line in text.splitlines():
                if line.startswith("#DATE:"):
                    source_date = line.split(":", 1)[1].strip()
                    break
        parsed = (parse_status_m3u8(text, group) if fmt == "bestfan"
                  else parse_plain_m3u8(text, group))
        print("解析 %s(%s): %d 条" % (url.rsplit("/", 1)[-1], fmt, len(parsed)))
        all_items.extend(parsed)

    # 按 URL 去重（多上游交叉收录很常见）
    seen_urls = set()
    uniq = []
    for it in all_items:
        if it["url"] in seen_urls:
            continue
        seen_urls.add(it["url"])
        uniq.append(it)
    print("URL 去重: %d → %d" % (len(all_items), len(uniq)))

    # 人工拉黑（内容不对但能连通的源）在去重后剔除，避免它们占掉探测与择优名额
    before_bl = len(uniq)
    uniq = [it for it in uniq if not is_blacklisted(it["url"])]
    if before_bl != len(uniq):
        print("人工拉黑: 剔除 %d 条" % (before_bl - len(uniq)))

    # 无标注上游分组名很杂（APTV专享/港澳代理…），按频道名重新归类。
    # 只收央视/卫视/凤凰：地方台（综合/新闻/影视…）与外台/轮播一律 DROP，不进候选。
    for it in uniq:
        if it["group"] in ("auto", ""):
            ch, nm = it["channel"], it["name"]
            if ch.startswith("CCTV") or ch.startswith("CGTN") or "央视" in nm:
                it["group"] = "央视"
            elif "卫视" in nm:
                it["group"] = "卫视"
            elif "凤凰" in nm:
                it["group"] = "凤凰"
            else:
                it["group"] = "DROP"
        # 付费组当前只有凤凰三台，按内容直接叫「凤凰」；将来有别家付费台仍留在「付费」
        elif it["group"] == "付费" and "凤凰" in it["name"]:
            it["group"] = "凤凰"

    # 点播/轮播过滤同时看频道名与上游分组名（如「点播电影」组、「电视剧频道」里的剧集轮播）
    def live_ok(it) -> bool:
        return is_live_channel(it["name"]) and is_live_channel(it.get("src_group") or "")

    # 只留 [S]（有标注时）且标注 >= 720；未标注(height=0)的留作候补；
    # 排除点播/轮播类频道（多上游混入大量「X电影/X剧场」非直播台）
    # 分组白名单：地方台/其他按要求不收录（app 端只展示这几个分组）
    KEEP_GROUPS = ("央视", "卫视", "凤凰", "付费")
    usable = [i for i in uniq
              if i["verified"] and (i["height"] == 0 or i["height"] >= MIN_HEIGHT)
              and i["group"] in KEEP_GROUPS and live_ok(i)]
    dropped_group = len([i for i in uniq if i["group"] == "DROP"])
    lowres_names = sorted({i["name"] for i in uniq if i["verified"] and 0 < i["height"] < MIN_HEIGHT})
    excluded_ondemand = len([i for i in uniq if not live_ok(i)])
    print("候选: %d 条（丢弃标注<720: %d 条: %s；排除点播/轮播: %d 条；"
          "非目标分组(地方台/其他): %d 条；未验证: %d 条）"
          % (len(usable), len(lowres_names), ",".join(lowres_names[:10]) or "无",
             excluded_ondemand, dropped_group, len([i for i in uniq if not i["verified"]])))
    print("分组分布: %s" % {g: sum(1 for i in usable if i["group"] == g)
                        for g in KEEP_GROUPS})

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
        if not best:
            print("  无可用源: %s" % ch)
            return []
        # HEVC 主源配一条 H.264 回退（无 HEVC 硬解的设备用；app 侧按 codec 标注选源）
        out = [best]
        if best["codec"] in ("hevc", "h265"):
            fb = pick_h264_fallback(cands, best, stats)
            if fb:
                out.append(fb)
        return out

    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(work, sorted(by_channel.items())))
    picked = [r for group in results for r in group]

    report = write_outputs(picked, lowres_names, stats, source_date)
    print("\n完成 %.0fs: 频道 %d/%d 有可用源, 探测 %d 次(失败 %d, 低清 %d)"
          % (time.time() - t0, len(picked), len(by_channel),
             stats["probes"], stats["probe_fail"], stats["probe_lowres"]))
    print("分辨率分布:", report["res_distribution"])
    print("输出: output/channels.m3u8, output/report.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
