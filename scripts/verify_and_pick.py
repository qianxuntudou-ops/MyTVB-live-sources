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
   当前可播放的最高画质源。1080 全失败才降级探 720。探测同时考核音频：
   须存在有效音频流（bit_rate>0，缺 bit_rate 时 sample_rate/channels 非空也算），
   **无音频 = 纯视频废流，不入选**（2026-12-11 音频考核）。
5. 双线路输出（2026-12-11）：每频道先出 hd 档（全量候选择优）再出 net 档
   （仅域名 host 候选、排除 IPv4/IPv6 字面量）各一条，带 x-line="hd|net" 标注；
   两档共享探测结果缓存（同 URL 不重探），两档探到同一条 URL 只保留 hd 条。
   HEVC 主源的 [FB] H.264 回退仅在 hd 档生效，不扩展到 net 档。
6. 输出：channels.m3u8 + report.json。

退出码 0；若 ffprobe 缺失输出明确错误（CI 里 ffmpeg 预装）。
"""
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_DIR = os.path.join(BASE_DIR, "output")

# 六小时 HTTP 快测接入（移植 Free-TV/IPTV 机制，见 quick_healthcheck.py）：
# quick_healthcheck.py 每 6 小时对当前入选源 GET 读首块判活并归并进 output/health.json；
# 连续 HEALTH_SKIP_DEAD 次判死的 URL 每日筛选时跳过 ffprobe（省预算）。单死不剔——
# 部分源对 runner 返回 403 但 ffprobe 仍可播，快测死≠真死。
HEALTH_PATH = os.path.join(OUT_DIR, "health.json")
HEALTH_SKIP_DEAD = 2

SOURCES = [
    # ---- 带分辨率/状态标注的上游（status m3u8，tvg-name 含 [1080][S]）----
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_cctv_status.m3u8", "央视", "bestfan"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_province_status.m3u8", "卫视", "bestfan"),
    ("https://raw.githubusercontent.com/best-fan/iptv-sources/main/cn_pay_status.m3u8", "付费", "bestfan"),
    # ---- 无标注的手工维护源（分辨率未知，作为候补：有标注源全失败才探测）----
    ("https://raw.githubusercontent.com/suxuang/myIPTV/main/ipv4.m3u", "auto", "plain"),
    ("https://raw.githubusercontent.com/akiralereal/iptv/main/IPTV.m3u", "auto", "plain"),
    # ---- 2026-12-10 扩展上游（issue#193：凤凰候选池太薄）----
    # 1757 条/凤凰 23；每日 6:00/18:00 Actions 更新
    ("https://raw.githubusercontent.com/sunguanghui/TV/master/output/result.m3u", "auto", "plain"),
    # 5295 条/凤凰 64/卫视组 785，含 fengshows 第二签名入口(8.138.7.223)等多形态
    ("https://raw.githubusercontent.com/CCSH/IPTV/master/live.m3u", "auto", "plain"),
    # 335 条，央视/卫视 tsfile 冗余；每 6 小时更新
    ("https://raw.githubusercontent.com/vbskycn/iptv/master/tv/iptv4.m3u", "auto", "plain"),
    # 747 条(仅存活源)，每日更新
    ("https://raw.githubusercontent.com/big-mouth-cn/tv/main/iptv-ok.m3u", "auto", "plain"),
    # 2026-12-11 接入 fanmingming/live 的 itv.m3u：条目带 tvg-logo 台标，同频道
    # 有「 50 FPS」「 HEVC」变体条（解析时剥尾归并，见 parse_plain_m3u8）。
    # 不接 ipv6.m3u：GitHub Actions runner 无 IPv6 网络，探测必然全死
    ("https://raw.githubusercontent.com/fanmingming/live/main/tv/m3u/itv.m3u", "auto", "plain"),
]

MIN_HEIGHT = 720          # 低于此分辨率的源不探测（用户规则）
PROBE_TIMEOUT = 15        # ffprobe 单条超时秒数
MAX_PROBE_PER_CHANNEL = 12 # 单频道**每档**最多探测几条（hd/net 两档各一份预算，靠命中即停省时）
MAX_FALLBACK_PROBE = 3    # HEVC 主源时额外探测 H264 回退的预算
HTTP_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

# 持续带宽实测（issue#193：凤凰中文/香港的 FLV 源能连通、分辨率达标，但 sustained
# 仅 15~35KB/s，远低于码率——播放约 30 秒缓冲耗尽后永久 BUFFERING 冻死画面。
# ffprobe 单次探测只验「能连+分辨率」，验不出这种慢速僵持，故入选前再实拉一段算速率）。
SPEED_RAMP_SECONDS = 5    # 墙钟窗口前段（服务器积压倾倒期）丢弃不计（实测倾倒可拖 3~5s）
SPEED_WINDOW_SECONDS = 15 # 倾倒期后的统计窗口秒数（服务器突发式推流，短窗置信度不足）
# 按实测分辨率定的最低持续码率门槛（kbps，裸流近似值；低于门槛=下载速率追不上播放）
MIN_KBPS_BY_HEIGHT = ((1080, 2000), (720, 1200), (0, 800))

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


def is_domain_url(url: str) -> bool:
    """URL host 是否为域名（排除 IPv4/IPv6 字面量）。双线路 net 档的准入判定。

    域名源走 DNS/CDN 调度，与裸 IP 源故障面不同，分档输出可给播放器两条
    互为备份的线路。IPv6 字面量在 URL 里写作 [::1]（urlsplit().hostname 会
    剥掉方括号），剥后仍含冒号即判非域名（含 ::ffff:1.2.3.4 过渡地址、
    zone id 写法）；IPv4 用点分十进制全匹配排除；无 host / 解析失败一律
    非域名（保守，归 hd 档）。
    """
    try:
        host = urllib.parse.urlsplit(url).hostname
    except ValueError:
        return False
    if not host:
        return False
    host = host.rstrip(".").lower()
    if ":" in host:
        return False
    if re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}", host):
        return False
    return True


# 人工拉黑：ffprobe 能过、内容却不对的源（上游把别台/测试卡标成了目标频道）。
# 抽帧核查发现后加在这里，URL 子串命中即不进候选；每条都写明日期与实证内容。
BLACKLIST_URL_PARTS = (
    # 2026-12-01 用户反馈 CCTV13 黑屏测试卡：hebtv 河北纪实流被上游标成 CCTV13，画面是 TVU networks 测试信号
    "event.pull.hebtv.com/jishi/cp1.m3u8",
    # 2026-12-01 抽帧核查：该网关 0123 频道实际是「SCAG 体育频道」，不是四川卫视
    "218.13.139.26:9901/tsfile/live/0123_1",
    # 2026-12-10 issue#193 换源拉黑（用户批准，精确到两条裸 IP 直链）：无防盗链签名时
    # 服务器限速 15~25KB/s（国内两次 60s 稳态实测），播放约 30s 缓冲耗尽即卡死。
    # 同频道的 phenix.php 签名入口（suxuang APTV专享组，iPhone UA）302 到同一条流
    # 且按正常速率服务（国内实测 ~140KB/s，ffprobe 同为 720p H264）——画质不变只换
    # 入口，拉黑后 phenix 自动顶上，凤凰台不消失。
    "43.152.224.209/qctv.fengshows.cn/live/0701pcc72.flv",
    "43.152.224.209/qctv.fengshows.cn/live/0701phk72.flv",
    # 2026-12-13 issue#197：百度云直播 2024 春晚轮播流被 best-fan 错标 CCTV2（画面是 CCTV1
    # 录播），suxuang/big-mouth-cn/CCSH 三上游对同一地址均标「春晚」。按 bduid 整段拉黑，
    # 该账号下其余转推流一并挡掉
    "stream_bduid_6488563992",
    # 2026-12-13 抽帧实锤（issue#197 台标识别试验，run 49087366860）：河北台 TVU 发包
    # 测试信号，画面是「TVU networks」测试卡。cp1 被标成 CCTV13 已拉黑（见上），cp2 被
    # best-fan 标成 CCTV14 且是当日 CCTV14 唯一线路。同网关同系列，整段拉黑
    "event.pull.hebtv.com/jishi/",
    # 2026-12-13 实机确认看不了：该站是带 token 的转推链接，信号中断时推「NO SIGNAL」
    # 占位画面（1080p 带音频，能过 ffprobe 与带宽考核），曾占用 CCTV16 网络档及
    # 凤凰香港、央视台球的高清档
    "epg.pw/stream/",
    # 2026-12-13 抽帧实锤（同上试验）：best-fan 把它标成 CCTV5[1080][S]，画面台标是
    # CCTV 5+ 体育赛事（与当日 CCTV5+ 高清档同一场欧洲篮球联赛）。只此一家收录、无交叉
    # 印证；同网关 CCTV 系列频道号均为 000X，这条却是 1018（凤凰台所在的 10XX 段）
    "221.7.175.154:8445/tsfile/live/1018_1",
    # 2026-12-13 抽帧实锤（同上试验第二轮）：best-fan 把它标成 CCTV4[1080][S]，画面是机顶盒
    # 「提示(E1102-4) 节目无法正常播放!」错误页（无台标，能过探测）。与上面 1018_1 同网关；
    # 同网关的 0113_1（CCTV5）看帧正确，故精确到频道号、不整段拉黑
    "221.7.175.154:8445/tsfile/live/1003_1",
    # 2026-12-16 本地全量重测抽帧实锤：上游标「新疆卫视」，画面左上台标「CCTV 1 综合」
    # 播《今日说法》（右上 cctv.com 水印）。同网关 1018_1/1003_1 已各自拉黑（见上），
    # 同样精确到频道号
    "120.198.86.186:9901/tsfile/live/1090_1",
    # 2026-12-16 本地全量重测抽帧实锤：上游标「黑龙江卫视」，画面是 ABN 境外电视台
    # （s1.abntelevision.com 域名即其 CDN，右上 ABN 台标+外语宗教节目），与黑龙江卫视无关
    "abntelevision.com",
    # 2026-12-16 本地全量重测两轮截帧复现：画面纯色（单帧 JPEG 仅 4.4KB）+ volumedetect
    # 实测 mean_volume -91dB（数字静音），非真实节目信号
    "221.7.175.154:8445/tsfile/live/1017_1",
    # 2026-12-16 本地全量重测抽帧实锤：上游标「宁夏卫视」，画面全程无宁夏卫视台标
    # （省级卫视必须带台标）+ 右下「华数」水印播法国恐怖片《降灵日历》（未过审影片
    # 不可能上省级卫视）——华数电影轮播源错标。与同网关已拉黑的 1090_1（CCTV1 错标
    # 新疆卫视）同一家运营商源，同样精确到频道号
    "120.198.86.186:9901/tsfile/live/1088_1",
)


# 人工强制入选（与黑名单对偶）：「国内可用、海外 runner 探测/带宽测不过」的源直接
# 入选跳过探测。runner 跨境拉国内源测不出真实可用性（issue#193：phenix 入口国内
# 实测 ~140KB/s + ffprobe 1280x720，但 runner 上被带宽门槛淘汰致凤凰台整体消失）。
# 每条注明日期与实测证据；若常规探测已选中该频道则让位。频道名用归一后的中文名。
FORCE_PICKS = {
    # 2026-12-10 凤凰中文/香港：fengshows 签名入口（302→qctv 同流，720p H264），
    # 国内 curl 稳态 140/145KB/s；裸 IP 直链已被黑名单（无签名限速 15~25KB/s）
    "凤凰中文": ("http://101.35.240.114:88/phenix.php?id=fhzw", "iPhone"),
    "凤凰香港": ("http://101.35.240.114:88/phenix.php?id=fhhk", "iPhone"),
}


def is_blacklisted(url: str) -> bool:
    return any(p in url for p in BLACKLIST_URL_PARTS)


def find_label_conflicts(labeled):
    """跨上游标注交叉校验（issue#197）：同一 URL 的归一频道名不唯一 → 判冲突。

    main() 旧逻辑按 URL first-wins 去重：同一 URL 被多个上游收录时只信先出现
    的那条标注，其余直接丢弃、不做交叉校验。实例（issue#197）：一条百度云春晚
    轮播流被 best-fan 错标 CCTV2，suxuang/big-mouth-cn/CCSH 三个上游对同一
    地址均标「春晚」——first-wins 让错标的 CCTV2 照样入选，只能事后黑名单
    打地鼠。改为聚合该 URL 的全部收录条目（跨上游与同上游重复都算），有效
    归一名去重后 ≥2 个即判冲突，该 URL 整体不入选。空/NULL/NONE 是上游的
    占位写法（无信息量），不参与一致性判定，避免「有标注 vs 占位」被误判成
    冲突。

    入参 labeled: [(上游文件名, item), ...]；返回 dict: url ->
    [{"src": 上游文件名, "raw": 原始标注, "channel": 归一名}, ...]，按入参
    出现顺序排列，每个 URL 的 labels 最多保留前 6 个，只含冲突的 URL。
    """
    by_url = {}
    for src, it in labeled:
        ch = (it.get("channel") or "").strip()
        if ch in ("", "NULL", "NONE"):
            continue
        by_url.setdefault(it["url"], []).append(
            {"src": src, "raw": it["raw"], "channel": ch})
    return {url: labels[:6] for url, labels in by_url.items()
            if len({lb["channel"] for lb in labels}) >= 2}


def is_live_channel(name: str) -> bool:
    return not any(k in name for k in EXCLUDE_KEYWORDS)


# ---------- 六小时快测剔除（health.json，由 quick_healthcheck.py 维护） ----------

def build_skip_set(health, force_urls=()):
    """从快测状态取「连续 HEALTH_SKIP_DEAD 次判死」的 URL 为 skip 集。

    force_urls（通常为 FORCE_PICKS 的入口 URL）永不剔除：人工背书源不因
    runner 网络快测误杀而消失。health 为 None（文件缺失/损坏）时返回空集，
    行为与未接入快测前一致。
    """
    results = (health or {}).get("results") or {}
    skip = set()
    for url, st in results.items():
        try:
            if int((st or {}).get("consecutive_dead") or 0) >= HEALTH_SKIP_DEAD:
                skip.add(url)
        except (TypeError, ValueError):
            continue
    return skip - set(force_urls)


def apply_health_skip(by_channel, skip_urls):
    """候选过滤：skip 集中的候选不探测（省 ffprobe 预算）。

    保底（宁慢勿缺）：某频道全部候选都在 skip 集时整频道解除剔除、照旧探测，
    频道不因快测消失。返回 (过滤后的 by_channel, 实际剔除条数)。
    """
    if not skip_urls:
        return by_channel, 0
    out = {}
    skipped = 0
    for ch, cands in by_channel.items():
        kept = [c for c in cands if c["url"] not in skip_urls]
        if kept:
            skipped += len(cands) - len(kept)
        else:
            kept = cands  # 保底解除
        out[ch] = kept
    return out, skipped


# ---------- 解析 ----------

def clean_name(raw: str) -> str:
    """清洗频道名：个别上游 EXTINF 属性混乱，tvg-name 里嵌了属性串（含引号会破坏 m3u 输出）。"""
    n = re.sub(r'tvg-[a-z-]+="[^"]*"', "", raw or "")
    n = re.sub(r'group-title="[^"]*"', "", n)
    n = re.sub(r'http-user-agent="[^"]*"', "", n)
    n = n.replace('"', "").replace("[", "").replace("]", "")
    return n.strip(" ,	")


def norm_channel(name: str) -> str:
    """频道名归一化：去标注/空格/横线/高清后缀，CCTV1 综合→CCTV1、河北卫视HD→河北卫视。"""
    n = re.sub(r"\[[^\]]*\]", "", name).strip()
    n = n.upper().replace("-", "").replace(" ", "").replace("　", "")
    # 同一台的上游 HD/高清写法要合并，否则会当成两个频道各出一条（清单里重复出现）
    n = re.sub(r"(HD|高清|超清)$", "", n)
    m = re.match(r"CCTV(\d+)(\+)?", n)
    if m:
        # CCTV5+ 是独立频道（体育赛事），不能并进 CCTV5
        return "CCTV" + m.group(1) + ("+" if m.group(2) else "")
    return n


def natural_key(name: str):
    """自然排序键：CCTV2 排在 CCTV10 前面（字符串字典序会把 10/11 排到 2 前面）。"""
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", name)]


# 卫视排序（2026-12-01 用户问「TV 一般怎么排地方台」）：
# 按行政区划顺序排，同省相邻、4K/高清衍生紧跟母台——主流 IPTV 清单的通行做法。
# 运营商机顶盒是按自家频道号编排，各省不同，第三方清单照搬不了。
PROVINCE_ORDER = [
    "北京", "天津", "河北", "山西", "内蒙古", "辽宁", "吉林", "黑龙江",
    "上海", "江苏", "浙江", "安徽", "福建", "江西", "山东", "河南",
    "湖北", "湖南", "广东", "广西", "海南", "重庆", "四川", "贵州",
    "云南", "西藏", "陕西", "甘肃", "青海", "宁夏", "新疆",
    "香港", "澳门", "台湾",
]
# 台名看不出省份的按归属映射（如东南卫视=福建、深圳卫视=广东）
SATELLITE_ALIAS = {
    "东方卫视": "上海", "东南卫视": "福建",
    "深圳卫视": "广东", "珠江卫视": "广东", "大湾区卫视": "广东", "南方卫视": "广东",
    "厦门卫视": "福建", "海峡卫视": "福建",
    "延边卫视": "吉林", "兵团卫视": "新疆", "农林卫视": "陕西", "黄河卫视": "山西",
    "星空卫视": "香港", "香港卫视": "香港",
    "莲花卫视": "澳门", "澳亚卫视": "澳门", "澳门卫视": "澳门",
    "人间卫视": "台湾",
}


def satellite_key(name: str):
    """卫视排序键：(行政区划序号, 是否本省主台, 自然序)。主台在前，4K/衍生台紧随其后。"""
    region = SATELLITE_ALIAS.get(name)
    if region is None:
        for p in PROVINCE_ORDER:
            if name.startswith(p):
                region = p
                break
    idx = PROVINCE_ORDER.index(region) if region in PROVINCE_ORDER else len(PROVINCE_ORDER)
    tier = 0 if name == "%s卫视" % region else 1
    return (idx, tier, natural_key(name))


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


def has_valid_audio(streams: list) -> bool:
    """探测结果须存在带有效参数的音频流；无音频 = 纯视频废流（2026-12-11 淘汰口径）。

    有效判定：codec_type=audio 且 bit_rate>0；部分直播流不报 bit_rate，
    此时 sample_rate/channels 任一非空也算有效。参数全缺的音频流视为无效。
    """
    for s in streams:
        if s.get("codec_type") != "audio":
            continue
        try:
            if int(s.get("bit_rate") or 0) > 0:
                return True
        except (TypeError, ValueError):
            pass
        if s.get("sample_rate") or s.get("channels"):
            return True
    return False


def probe(url: str, ua: str = None):
    """ffprobe 真拉流，返回真实分辨率 + 音频考核结果；失败返回 None。先 HTTP 预筛砍死链。

    同时读全部 streams（不再 -select_streams v:0）：视频取第一个 video 流的
    宽高/codec，音频用 has_valid_audio 考核（无音频 → 调用方判废）。
    """
    if not http_alive(url, ua):
        return None
    cmd = [
        "ffprobe", "-v", "error",
        # -icy 0：ffmpeg/ffprobe 默认发 Icy-MetaData:1 头，部分源服务器（如凤凰
        # phenix 入口）对该头直接 403，curl 同 UA 却 302——探测误杀，必须禁用。
        "-icy", "0",
        "-user_agent", ua or HTTP_UA,
        "-rw_timeout", str(PROBE_TIMEOUT * 1_000_000),
        "-show_entries", "stream=codec_type,codec_name,width,height,bit_rate,sample_rate,channels",
        "-of", "json",
        "-i", url,
    ]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=PROBE_TIMEOUT + 8)
        data = json.loads(p.stdout.decode("utf-8", "replace") or "{}")
        streams = data.get("streams") or []
        st = next((s for s in streams if s.get("codec_type") == "video"), None)
        if st is None:
            return None
        w, h = int(st.get("width") or 0), int(st.get("height") or 0)
        if w <= 0 or h <= 0:
            return None
        return {"w": w, "h": h, "codec": st.get("codec_name") or "?",
                "audio": has_valid_audio(streams)}
    except Exception:
        return None


def min_kbps(h: int) -> int:
    """按实测分辨率取最低持续码率门槛（kbps）。"""
    for threshold, kbps in MIN_KBPS_BY_HEIGHT:
        if h >= threshold:
            return kbps
    return MIN_KBPS_BY_HEIGHT[-1][1]


def measure_kbps(url: str, ua: str = None) -> int:
    """墙钟窗口实测持续速率（kbps），验出「能连但带宽腰斩」的慢速源。

    关键坑（实测凤凰中文源）：直播服务器连接建立时会瞬间倾倒积压缓冲
    （5 秒内容 1 秒倒完，虚高速率 7 倍），故不能用 -t 按内容时长截断——
    改为固定墙钟窗口统计实收字节，且丢弃前 RAMP 秒倾倒期后再计。
    -c copy 转封装 mpegts 写 stdout（不解码、CPU 低）。
    """
    cmd = [
        "ffmpeg", "-v", "error",
        # 同 probe()：禁用 Icy-MetaData 头，避免对 icy 头 403 的源带宽实测拉不到流
        "-icy", "0",
        "-user_agent", ua or HTTP_UA,
        "-rw_timeout", str(PROBE_TIMEOUT * 1_000_000),
        "-i", url,
        "-c", "copy",
        "-f", "mpegts", "pipe:1",
    ]
    proc = None
    try:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.DEVNULL)
        deadline = time.time() + SPEED_RAMP_SECONDS + SPEED_WINDOW_SECONDS
        ramp_until = time.time() + SPEED_RAMP_SECONDS
        total = 0
        while time.time() < deadline:
            chunk = proc.stdout.read(64 * 1024)
            if not chunk:
                break
            if time.time() >= ramp_until:
                total += len(chunk)
        return int(total * 8 / SPEED_WINDOW_SECONDS / 1000)
    except Exception:
        return 0
    finally:
        if proc is not None:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except Exception:
                pass


def normalize_logo(url):
    """归一台标 URL 域名：live.fanmingming.com → live.fanmingming.cn。

    fanmingming/live 的 itv.m3u 上游给的 tvg-logo 挂在 live.fanmingming.com
    （GitHub Pages，大陆常连不上）；同仓库另有 live.fanmingming.cn
    （Cloudflare Pages，大陆可达）。目标用户在大陆 TV 端，进入条目前统一换到
    .cn，其余域名不动。
    """
    if url and "live.fanmingming.com" in url:
        return url.replace("live.fanmingming.com", "live.fanmingming.cn")
    return url


# suxuang gitee 图床 2026-12-24 实测整账号被封（logo 与 TVlogo 两仓所有文件
# 均 423 "Repository has been blocked"），台标全部失效 → 重映射到 CCSH/IPTV
# 图床（gh-proxy 包裹的 GitHub raw，大陆可达；清单里已有两条同款 URL 在用）。
# 映射后逐名 HEAD 验证 46 直映/去4K + 3 特例全 200。
DEAD_LOGO_HOST = "gitee.com/suxuang/"
CCSH_LOGO_BASE = "https://gh-proxy.com/https://raw.githubusercontent.com/CCSH/IPTV/refs/heads/main/logo/"
# 特例：suxuang 文件名与 CCSH 文件名不同名
LOGO_NAME_SPECIAL = {"CCTV4K": "CCTV4", "凤凰卫视台": "凤凰卫视", "BLTV": "人间卫视"}
# 整串特例：非 suxuang 的死图单点替补
LOGO_URL_SPECIAL = {
    # zbds 图床仅此一张 2026-12-24 实测 404（同床 CGTN阿语 200），替补 CCSH 普通东方卫视台标
    "https://tb.zbds.top/logo/东方卫视4K.png":
        CCSH_LOGO_BASE + "%E4%B8%9C%E6%96%B9%E5%8D%AB%E8%A7%86.png",
}


def remap_logo_url(url):
    """把已被封禁的 suxuang gitee 台标 URL 重映射到 CCSH 图床。

    suxuang 的 mylogo/img 按「频道名.png」归档，普通频道混入「XX卫视4K.png」命名
    （issue#206 用户反馈央4台标显示「超高清」即 CCTV4K.png 所致）；CCSH 按普通
    频道名归档 → 映射时去 4K 后缀（CCTV4K→CCTV4 为特例）。
    """
    if not url:
        return url
    if url in LOGO_URL_SPECIAL:
        return LOGO_URL_SPECIAL[url]
    if DEAD_LOGO_HOST not in url:
        return url
    m = re.search(r"/(?:mylogo|img)/([^/]+\.png)$", url)
    if not m:
        return url
    name = m.group(1)[:-4]
    name = LOGO_NAME_SPECIAL.get(name) or (name[:-2] if name.endswith("4K") else name)
    return CCSH_LOGO_BASE + urllib.parse.quote(name) + ".png"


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
            title = title.strip()
            # fanmingming itv.m3u 同频道有变体条，标题尾缀「 50 FPS」「 HEVC」
            #（大小写不敏感）。剥掉才能与标准条落进同一频道竞争（norm_channel
            # 去空格已有）；剥出 HEVC 的预置声明 codec，探测成功后被 ffprobe
            # 真实值覆盖（输出端 [HEVC] 标注复用同一字段，见 write_outputs）
            declared_codec = None
            while True:
                m_tail = re.search(r"\s+(50\s*FPS|HEVC)$", title, re.IGNORECASE)
                if not m_tail:
                    break
                if m_tail.group(1).upper() == "HEVC":
                    declared_codec = "hevc"
                title = title[:m_tail.start()].rstrip()
            m_name = re.search(r'tvg-name="([^"]+)"', attr)
            m_grp = re.search(r'group-title="([^"]*)"', attr)
            m_logo = re.search(r'tvg-logo="([^"]*)"', attr)
            raw = (m_name.group(1) if m_name else "") or title
            res = re.search(r"\[(\d{3,4})\]", raw)
            ua_m = re.search(r'http-user-agent="([^"]*)"', attr)
            channel = norm_channel(raw)
            title_norm = norm_channel(title)
            if "5+" in title_norm:
                # CCTV-5+体育赛事 类台的 tvg-name 可能被上游错标成 CCTV5：
                # 标题归一含 5+ 时以标题归一结果为准（仅此特判，不做通用标题优先）
                channel = title_norm
            pending = {
                "raw": raw,
                "name": clean_name(re.sub(r"\[[^\]]*\]", "", raw).strip() or title),
                "channel": channel,
                "height": int(res.group(1)) if res else 0,
                "verified": True,
                "rt_ms": 9999,
                # 上游声明的 UA（如凤凰官方 FLV 需 iPhone UA）探测与输出都要带
                "ua": ua_m.group(1) if ua_m else None,
                # 上游声明的台标（itv.m3u 带 tvg-logo）；同频道统一取第一个非空值（见 main）
                # fanmingming 域名归一到大陆可达的 .cn（见 normalize_logo）；
                # suxuang 死图床重映射到 CCSH（见 remap_logo_url）
                "logo": remap_logo_url(normalize_logo(m_logo.group(1) if m_logo else "")) or None,
                # 标题剥出 HEVC 时的声明 codec（与探测结果同字段，输出 [HEVC] 复用）
                "codec": declared_codec,
                # 上游分组名只留作点播过滤判断，不参与输出分组（输出统一重新归类）
                "src_group": (m_grp.group(1) if m_grp else "") or "",
                "group": "auto",
            }
        elif s and not s.startswith("#") and pending is not None:
            pending["url"] = s
            items.append(pending)
            pending = None
    return items


class ProbeCache:
    """跨档/跨频道共享的探测缓存：同 URL 的 ffprobe 与带宽实测只做一次。

    双线路后 hd/net 两档会先后经过同一条候选（net 是 hd 候选的域名子集、
    同排序），缓存保证「同 URL 不重探」；失败结果（None）同样缓存——
    两档间不重试瞬时失败，与旧版单档行为一致。频道级并发下加锁读写；
    返回 (结果, 是否新探测)，调用方仅对新探测计 stats["probes"]，
    避免缓存命中重复计数。
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._probe = {}
        self._kbps = {}
        self.hits = 0

    def probe(self, url: str, ua: str = None):
        with self._lock:
            if url in self._probe:
                self.hits += 1
                return self._probe[url], False
        r = probe(url, ua)
        with self._lock:
            self._probe[url] = r
        return r, True

    def kbps(self, url: str, ua: str = None):
        with self._lock:
            if url in self._kbps:
                return self._kbps[url], False
        v = measure_kbps(url, ua)
        with self._lock:
            self._kbps[url] = v
        return v, True


def pick_best_for_channel(channel: str, candidates: list, stats: dict, cache: "ProbeCache"):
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
        real, fresh = cache.probe(c["url"], c.get("ua"))
        if fresh:
            stats["probes"] += 1
        if real is None:
            if fresh:
                stats["probe_fail"] += 1
            continue
        if real["h"] < MIN_HEIGHT:
            if fresh:
                stats["probe_lowres"] += 1
            continue
        # 音频考核（2026-12-11）：无有效音频流的纯视频源判废，淘汰下一条
        if not real["audio"]:
            if fresh:
                stats["no_audio"] += 1
            continue
        # 带宽实测（issue#193）：分辨率达标但持续速率追不上码率的源照样卡死，弃选下一条
        kbps, kfresh = cache.kbps(c["url"], c.get("ua"))
        if kbps < min_kbps(real["h"]):
            if kfresh:
                stats["probe_slow"] += 1
            continue
        out = dict(c)
        out.update(real_h=real["h"], real_w=real["w"], codec=real["codec"], measured_kbps=kbps)
        return out
    return None


def pick_h264_fallback(candidates: list, main: dict, stats: dict, cache: "ProbeCache"):
    """主源是 HEVC 时，额外探测同频道的一条 H.264 源作回退（无 HEVC 硬解的设备用）。

    预算：最多多探 MAX_FALLBACK_PROBE 条，避免单频道耗时翻倍。
    分辨率要求与主源一致（>= MIN_HEIGHT），优先高分辨率。
    仅在 hd 档生效（2026-12-11 双线路改造）：net 备线不扩展 [FB] 逻辑——
    无 HEVC 硬解的设备始终可从 hd 档拿到 H.264 回退源。
    回退源同样过音频考核与带宽门槛。
    """
    tried = 0
    for c in sorted(candidates, key=lambda x: (0 if x["height"] else 1, -(x["height"] or 0), x["rt_ms"])):
        if c["url"] == main["url"]:
            continue
        if tried >= MAX_FALLBACK_PROBE:
            break
        tried += 1
        real, fresh = cache.probe(c["url"], c.get("ua"))
        if fresh:
            stats["probes"] += 1
        if real is None or real["h"] < MIN_HEIGHT:
            continue
        if not real["audio"]:
            if fresh:
                stats["no_audio"] += 1
            continue
        if real["codec"] in ("h264", "avc", "h264_v4l2m2m"):
            # 回退源同样要过带宽门槛（issue#193）：慢源当回退照样卡
            kbps, kfresh = cache.kbps(c["url"], c.get("ua"))
            if kbps < min_kbps(real["h"]):
                if kfresh:
                    stats["probe_slow"] += 1
                continue
            out = dict(c)
            out.update(real_h=real["h"], real_w=real["w"], codec="h264",
                       is_fallback=True, measured_kbps=kbps)
            return out
    return None


def pick_lines(channel: str, candidates: list, stats: dict, cache: "ProbeCache"):
    """单频道双线路择优（2026-12-11）：hd 档全量候选 + net 档域名候选。

    每档独立「逐条探测、命中即停」，档间共享 cache（同 URL 不重探）；
    返回 ≤3 条：hd 主源、hd [FB] 回退（仅 HEVC 主源时）、net 备线（≤1 条）。
    net 档命中与已选条目同一条 URL 时不再输出（只保留 x-line="hd" 那条），
    线路不求全：net 档无新源就只出 hd。
    """
    out = []
    best = pick_best_for_channel(channel, candidates, stats, cache)
    if not best:
        print("  无可用源: %s" % channel)
        return out
    best["line"] = "hd"
    out.append(best)
    # HEVC 主源配一条 H.264 回退（无 HEVC 硬解的设备用；app 侧按 codec 标注选源）。
    # [FB] 仅 hd 档生效，net 备线不配回退（见 pick_h264_fallback docstring）
    if best["codec"] in ("hevc", "h265"):
        fb = pick_h264_fallback(candidates, best, stats, cache)
        if fb:
            fb["line"] = "hd"
            out.append(fb)
    # net 档：仅域名 host 的候选子集，同排序独立探测（缓存命中不重探）
    net_cands = [c for c in candidates if is_domain_url(c["url"])]
    if net_cands:
        net = pick_best_for_channel(channel, net_cands, stats, cache)
        # 两档探到同一条 URL → 只输出一条 x-line="hd"
        if net and net["url"] not in {o["url"] for o in out}:
            net["line"] = "net"
            out.append(net)
    return out


# ---------- 输出 ----------

def write_outputs(picked: list, lowres_names: list, stats: dict, source_date: str,
                  cross_check: dict):
    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [
        "#EXTM3U",
        "# 每频道最多两条线路(hd 全量择优 + net 域名备线, x-line 标注; HEVC 主源另有 [FB] H264 回退) | 生成: %s | 上游快照: %s" % (now, source_date),
        "# 筛选: 标注<720 不探测; ffprobe 实测真实分辨率+音频考核(无音频淘汰); ffmpeg 实拉验持续带宽(issue#193); 同频道择优",
    ]
    order = {"央视": 0, "卫视": 1, "凤凰": 2, "付费": 3}

    def output_key(it):
        if it["group"] == "卫视":
            # 省级卫视按行政区划（北京→天津→…→港澳台），同省 4K/高清紧跟母台
            gk = (order["卫视"], satellite_key(it["name"]))
        else:
            gk = (order.get(it["group"], 9), natural_key(it["channel"]))
        # 同频道内固定次序: hd 主源 → hd [FB] 回退 → net 备线
        return gk + (0 if it.get("line") == "hd" else 1, 1 if it.get("is_fallback") else 0)

    for it in sorted(picked, key=output_key):
        lines.append(
            '#EXTINF:-1 tvg-name="{name}[{h}][{codec}]{fb}{fmt}"{ua}{logo} x-line="{line}" group-title="{group}",{name}'.format(
                name=it["name"], h=it["real_h"], codec=it["codec"].upper(), group=it["group"],
                fb="[FB]" if it.get("is_fallback") else "",
                # FLV 容器标记：app 端按 ProgresiveMediaSource 播放（HLS 则是 m3u8）
                fmt="[FLV]" if is_flv(it["url"]) else "",
                ua=(' http-user-agent="%s"' % it["ua"]) if it.get("ua") else "",
                # 台标：同频道统一提升（见 main），无 logo 的频道不输出该属性
                logo=(' tvg-logo="%s"' % it["logo"]) if it.get("logo") else "",
                # 线路标注（2026-12-11 双线路）：hd=全量候选择优, net=域名 host 备线
                line=it.get("line", "hd"),
            )
        )
        lines.append(it["url"])
    with open(os.path.join(OUT_DIR, "channels.m3u8"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    # 线路统计：每频道入选的档位组合（hd/net）
    lines_by_ch = {}
    for it in picked:
        lines_by_ch.setdefault(it["channel"], set()).add(it.get("line", "hd"))
    line_stats = {
        "hd_only": sum(1 for s in lines_by_ch.values() if s == {"hd"}),
        "net_only": sum(1 for s in lines_by_ch.values() if s == {"net"}),
        "dual_line": sum(1 for s in lines_by_ch.values() if len(s) > 1),
    }

    report = {
        "generated_at": now,
        "source_snapshot": source_date,
        # 频道数（双线路后 picked 含多条/频道，条目数另见 entries_total）
        "channels_kept": len(lines_by_ch),
        "entries_total": len(picked),
        "line_stats": line_stats,
        "no_audio_dropped": stats.get("no_audio", 0),
        "skipped_lowres_declared": len(lowres_names),
        "skipped_lowres_channels": lowres_names,
        "probe_total": stats["probes"],
        "probe_cache_hits": stats.get("probe_cache_hits", 0),
        "probe_failed": stats["probe_fail"],
        "probe_lowres_real": stats["probe_lowres"],
        "probe_slow_bandwidth": stats["probe_slow"],
        "health_skipped_probe": stats.get("health_skipped", 0),
        # 标注交叉校验（issue#197）：multi_source=被 ≥2 个上游收录的去重 URL 数；
        # conflict_dropped=因标注矛盾剔除的条数；conflicts=冲突明细（含 FORCE_PICKS
        # 豁免项，便于人工核对豁免是否盖住了真冲突）
        "cross_check": cross_check,
        "res_distribution": {},
        "channels": [
            {"channel": it["channel"], "name": it["name"], "group": it["group"],
             "real": "%dx%d" % (it["real_w"], it["real_h"]), "codec": it["codec"],
             "declared": it["height"], "fallback": bool(it.get("is_fallback")),
             "line": it.get("line", "hd"), "url": it["url"]}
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

    # 六小时快测结果接入：连续判死的候选稍后跳过 ffprobe。文件缺失/损坏时
    # 行为同旧（不剔除），FORCE_PICKS 入口永不进 skip 集。
    health = None
    try:
        with open(HEALTH_PATH, encoding="utf-8") as f:
            health = json.load(f)
    except FileNotFoundError:
        pass
    except Exception as e:
        print("WARN: health.json 解析失败，忽略快测剔除: %s" % e, file=sys.stderr)
    skip_urls = build_skip_set(health, (url for url, _ in FORCE_PICKS.values()))
    if skip_urls:
        print("快测剔除集: %d 条（连续 %d 次判死，将跳过探测）"
              % (len(skip_urls), HEALTH_SKIP_DEAD))

    all_items = []
    labeled = []  # (上游文件名, item)：标注交叉校验的输入（见 find_label_conflicts）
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
        labeled.extend((url.rsplit("/", 1)[-1], it) for it in parsed)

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

    # 标注交叉校验（issue#197，见 find_label_conflicts）：同一 URL 的多上游
    # 标注互相矛盾 → 视为上游错标，整体不入选，不再「先到先得、错标也照收」。
    # FORCE_PICKS 人工兜底入口豁免：黑名单/快测剔除均给人工背书让路
    # （build_skip_set 的 force_urls），交叉校验同口径，规则保持对偶。
    force_urls = {u for u, _ in FORCE_PICKS.values()}
    conflicts = find_label_conflicts(labeled)
    before_cc = len(uniq)
    uniq = [it for it in uniq
            if it["url"] not in conflicts or it["url"] in force_urls]
    conflict_dropped = before_cc - len(uniq)
    if conflict_dropped:
        print("标注冲突: 剔除 %d 条" % conflict_dropped)
    # report 诊断口径：multi_source 看 URL 跨上游收录重叠规模（按不同上游文件数计）
    srcs_by_url = {}
    for src, it in labeled:
        srcs_by_url.setdefault(it["url"], set()).add(src)
    multi_source = sum(1 for s in srcs_by_url.values() if len(s) >= 2)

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
        # 付费源只收凤凰三台（按内容直接叫「凤凰」）；其余付费台（如金鹰卡通）直接 DROP，
        # 不输出「付费」分组（2026-12-13 用户要求：只保留凤凰，多余的隐藏；app 端按分组
        # 原样渲染，留组就会多显示一个 tab）
        elif it["group"] == "付费":
            it["group"] = "凤凰" if "凤凰" in it["name"] else "DROP"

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
    # 台标统一（2026-12-11 接入 itv.m3u）：同频道竞争胜出的源可能来自不带 logo
    # 的上游（best-fan 系均无 logo），导致输出口台标随源漂移。取该频道全部候选
    # 中第一个非空 logo 统一挂上（胜出条是候选的浅拷贝，随之带出）
    for cands in by_channel.values():
        logo = next((c.get("logo") for c in cands if c.get("logo")), None)
        if logo:
            for c in cands:
                c["logo"] = logo
    print("频道数: %d" % len(by_channel))

    # 快测剔除：连续判死的候选不探测；全候选被剔的频道保底解除（宁慢勿缺）
    by_channel, health_skipped = apply_health_skip(by_channel, skip_urls)
    if health_skipped:
        print("快测剔除: 跳过探测 %d 条" % health_skipped)

    stats = {"probes": 0, "probe_fail": 0, "probe_lowres": 0, "probe_slow": 0,
             "no_audio": 0, "probe_cache_hits": 0,
             "health_skipped": health_skipped}
    probe_cache = ProbeCache()
    picked = []
    t0 = time.time()
    # 频道级并发（每频道内部串行、命中即停；hd/net 两档共享探测缓存）
    def work(item):
        ch, cands = item
        return pick_lines(ch, cands, stats, probe_cache)

    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(work, sorted(by_channel.items())))
    picked = [r for group in results for r in group]
    stats["probe_cache_hits"] = probe_cache.hits

    # 人工强制入选（见 FORCE_PICKS 注释）：常规探测未选中时补入。
    # 兜底条目固定标 x-line="hd"（人工背书的首选线；其 URL 形态若是域名，
    # 常规探测阶段本会自然参与两档，走到这里的 URL 无需再做 net 探测）
    for ch, (url, ua) in FORCE_PICKS.items():
        if any(p["channel"] == ch for p in picked):
            continue
        picked.append({
            "name": ch, "channel": norm_channel(ch), "group": "凤凰",
            "raw": ch, "height": 0, "verified": True, "rt_ms": 9999,
            "url": url, "ua": ua, "src_group": "manual",
            # 实测标注兜底（2026-12-10 ffprobe）：runner 探不到也保画质口径
            "real_h": 720, "real_w": 1280, "codec": "h264",
            "measured_kbps": 0, "line": "hd",
        })

    # 冲突明细按 item["url"] 的出现顺序稳定排列（conflicts 即按 labeled 顺序构建）
    cross_check = {
        "multi_source": multi_source,
        "conflict_dropped": conflict_dropped,
        "conflicts": [{"url": u, "labels": labels} for u, labels in conflicts.items()],
    }
    report = write_outputs(picked, lowres_names, stats, source_date, cross_check)
    print("\n完成 %.0fs: 频道 %d/%d 有可用源(条目 %d, 双线路 %d), 探测 %d 次(缓存命中 %d; 失败 %d, 低清 %d, 带宽慢 %d, 无音频 %d)"
          % (time.time() - t0, report["channels_kept"], len(by_channel),
             len(picked), report["line_stats"]["dual_line"],
             stats["probes"], stats["probe_cache_hits"], stats["probe_fail"],
             stats["probe_lowres"], stats["probe_slow"], stats["no_audio"]))
    print("线路分布:", report["line_stats"])
    print("分辨率分布:", report["res_distribution"])
    print("输出: output/channels.m3u8, output/report.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
