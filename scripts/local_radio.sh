#!/usr/bin/env bash
# 本机每日电台音质巡检一键脚本（Windows Git Bash）
# 用法: bash scripts/local_radio.sh [--no-push]
#   --no-push  只跑巡检+保险检查并打印摘要，不提交不推送
# 背景: 2026-12-30 起电台巡检改在本机（国内出口）跑，海外 GitHub runner 探测国内
#       电台源失真。radio.yml 的定时触发已停，仅留手动兜底（见 workflow 内注释）。
# 注意: 首次运行前请先提交本次新增/修改的 workflow、脚本与 .gitignore，否则步骤 4
#       的 pull 会因本地改动与远端新提交冲突而失败（退出码 10；本脚本产物已列入
#       豁免名单并会在步骤 3 自动还原，不受影响）。
# 退出码: 1=用法错误/git add/commit 通用失败
#         2=工作区有未提交改动（不含豁免名单内的 8 个路径：3 个 workflow + 3 个脚本
#           + .gitignore + radio_ranks.json；产物改动由步骤 3 自动还原）
#         3=等待电视筛选(local_daily)结束超时（>120 分钟）
#         10=git fetch/pull 失败
#         11=probe_radio.py 失败
#         12=电台条目骤降（NEW=0 或 NEW < OLD 的 70%）
#         13=电台条目 NEW < 800（上游疑似基本没拉到，替代判据，见步骤 6 注释）
#         14=推送最终失败（rebase 重试 3 次仍失败）

set -u

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd -P)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT" || exit 1

# 关键: 让 Python 读写文件与打印都按 UTF-8（Actions 产出的即 UTF-8 文件；Windows 下
# 默认 GBK 会把电台名写坏。probe_radio.py 的 open() 已显式 encoding=utf-8，这里再兜住 stdout/stderr）
export PYTHONUTF8=1

LOG_FILE="output/local_radio.log"
mkdir -p output

T_START=$(date +%s)
PUSHED="否"
COMMIT_HASH=""
NEW=0
OLD=0
NO_PUSH=0

# 全程输出（stdout+stderr）每行加时间戳，同时回显终端并追加到 output/local_radio.log
exec > >(
  while IFS= read -r line || [ -n "$line" ]; do
    printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$line"
    printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$line" >> "$LOG_FILE"
  done
) 2>&1

# exit 前稍候日志管道排空，避免结尾丢行
exit_with() { sleep 0.3; exit "$1"; }

log() { printf '%s\n' "$*"; }

STEP_NAME=""
STEP_T0=0
step_begin() { STEP_NAME="$1"; STEP_T0=$(date +%s); log "[$1] … 开始"; }
step_done()  { log "[$STEP_NAME] … 完成(耗时 $(( $(date +%s) - STEP_T0 ))s)"; }

print_summary() {
  log "========== 摘要 =========="
  log "已推送: $PUSHED"
  log "提交: ${COMMIT_HASH:-无（未提交或 --no-push）}"
  log "电台条目: $NEW（上一版: $OLD）"
  log "总耗时: $(( $(date +%s) - T_START ))s"
}

# ---- 参数解析 ----
for arg in "$@"; do
  case "$arg" in
    --no-push) NO_PUSH=1 ;;
    *) log "错误: 未知参数 $arg（用法: bash scripts/local_radio.sh [--no-push]）"; exit_with 1 ;;
  esac
done

# ---- 步骤 1: 互斥等待（电视筛选正在跑时两边同时探测会抢带宽、结果失真）----
step_begin "步骤1 互斥等待电视筛选"
# output/local_daily.log 存在且最近 3 分钟内被写过 = 电视筛选(local_daily.sh)正在跑，
# 每 60 秒轮询，最多等 120 分钟
WAITED=0
while [ "$WAITED" -lt 7200 ]; do
  BUSY=0
  if [ -f output/local_daily.log ]; then
    MTIME=$(stat -c %Y output/local_daily.log 2>/dev/null || echo 0)
    NOW=$(date +%s)
    if [ $(( NOW - MTIME )) -lt 180 ]; then
      BUSY=1
    fi
  fi
  [ "$BUSY" -eq 0 ] && break
  if [ "$WAITED" -eq 0 ]; then
    log "电视筛选正在跑，等待其结束（每 60s 轮询，最多 120 分钟）…"
  fi
  sleep 60
  WAITED=$(( WAITED + 60 ))
done
if [ "$WAITED" -ge 7200 ]; then
  log "错误: 等待电视筛选结束超过 120 分钟，放弃本次电台巡检"
  print_summary
  exit_with 3
fi
if [ "$WAITED" -gt 0 ]; then
  log "电视筛选已结束（共等待 ${WAITED}s）"
fi
step_done

# ---- 步骤 2: 脏检查（排除豁免名单 8 个路径，其余有未提交改动即停；
#      radio_ranks.json 的改动随后由步骤 3 还原）----
step_begin "步骤2 脏检查"
DIRTY="$(git status --porcelain --untracked-files=no -- \
  ':(exclude).github/workflows/radio.yml' \
  ':(exclude)scripts/local_radio.sh' \
  ':(exclude).github/workflows/tv.yml' \
  ':(exclude).github/workflows/healthcheck.yml' \
  ':(exclude).gitignore' \
  ':(exclude)scripts/local_daily.sh' \
  ':(exclude)scripts/verify_and_pick.py' \
  ':(exclude)output/radio_ranks.json')"
if [ -n "$DIRTY" ]; then
  log "错误: 工作区有未提交改动（不在豁免名单内），为保护改动不继续。涉及:"
  log "$DIRTY"
  print_summary
  exit_with 2
fi
step_done

# ---- 步骤 3: 还原上次未推送的产物（避免本地旧产物与远端新产物冲突导致 pull 失败；
#      产物在 HEAD 里不存在时忽略继续）----
step_begin "步骤3 还原上次未推送的产物"
git checkout HEAD -- output/radio_ranks.json 2>/dev/null || true
step_done

# ---- 步骤 4: 同步远端 ----
step_begin "步骤4 同步远端 main"
if ! git fetch origin; then
  log "错误: git fetch origin 失败"
  exit_with 10
fi
if ! git pull --ff-only origin main; then
  log "错误: git pull --ff-only origin main 失败（首次运行请先提交本仓库的脚本/workflow 改动）"
  exit_with 10
fi
step_done

# ---- 步骤 5: 电台巡检（调用方式与 radio.yml 一致，无额外参数）----
step_begin "步骤5 电台巡检 probe_radio"
if ! python scripts/probe_radio.py; then
  log "错误: probe_radio.py 失败"
  exit_with 11
fi
step_done

# ---- 步骤 6: 保险检查 ----
step_begin "步骤6 保险检查"
# 输出 JSON 顶层是对象: {"generated_at", "summary", "stations"}，电台条目数
# = len(data["stations"])（dict: stationKey -> {name, category, province, lines}）
NEW="$(python -c 'import json; print(len(json.load(open("output/radio_ranks.json", encoding="utf-8"))["stations"]))' 2>/dev/null || echo 0)"
OLD="$(git show HEAD:output/radio_ranks.json 2>/dev/null | python -c 'import json,sys; print(len(json.load(sys.stdin)["stations"]))' 2>/dev/null || echo 0)"
NEW="${NEW:-0}"; OLD="${OLD:-0}"
log "电台条目: 本次 $NEW，上一版 $OLD"
MIN_KEEP=$(( OLD * 70 / 100 ))
if [ "$NEW" -eq 0 ] || [ "$NEW" -lt "$MIN_KEEP" ]; then
  log "错误: 电台条目骤降（NEW=$NEW, OLD=$OLD, 70% 阈值=$MIN_KEEP），不推"
  print_summary
  exit_with 12
fi
# 上游拉取健全性: 据 git log，最近 7 次每日提交（2026-12-24~30）条目数稳定在
# 1138~1140（12-23 为 1249），即正常量级 1100+。取 800 ≈ 常态的 70%，兼顾上游目录
# 小幅收缩；三个来源目录只要拉到了条目就在这个量级，断崖说明基本没拉到。
if [ "$NEW" -lt 800 ]; then
  log "错误: 电台条目 $NEW < 800，疑似上游基本没拉到，不推"
  print_summary
  exit_with 13
fi
step_done

# ---- --no-push: 到此为止 ----
if [ "$NO_PUSH" -eq 1 ]; then
  log "--no-push 模式: 不提交不推送"
  print_summary
  exit_with 0
fi

# ---- 步骤 7: 暂存产物（与 radio.yml 提交步骤一致，只加 radio_ranks.json）----
step_begin "步骤7 暂存产物"
if [ ! -f output/radio_ranks.json ]; then
  log "巡检无产物，跳过提交"
  print_summary
  exit_with 0
fi
if ! git add output/radio_ranks.json; then
  log "错误: git add 失败"
  exit_with 1
fi
if git diff --cached --quiet; then
  log "无变化，跳过提交"
  print_summary
  exit_with 0
fi
step_done

# ---- 步骤 8: 提交（沿用 radio.yml 的提交信息格式，加"(本机)"）----
step_begin "步骤8 提交"
COMMIT_MSG="chore: 每日电台音质巡检(本机) $(date -u +%F)"
if ! git commit -m "$COMMIT_MSG"; then
  log "错误: git commit 失败"
  exit_with 1
fi
log "提交: $(git rev-parse --short HEAD) $COMMIT_MSG"
step_done

# ---- 步骤 9: 推送（与远端撞车时 rebase 重试，最多 3 次）----
step_begin "步骤9 推送"
PUSHED_OK=0
for i in 1 2 3; do
  if git push origin main; then
    PUSHED_OK=1
    PUSHED="是"
    COMMIT_HASH="$(git rev-parse --short HEAD)"
    step_done
    break
  fi
  if [ "$i" -lt 3 ]; then
    log "推送被拒，rebase 后重试第 $i 次"
    git pull --rebase --autostash origin main || true
  fi
done
if [ "$PUSHED_OK" -ne 1 ]; then
  log "错误: 推送最终失败（已重试 3 次）"
  print_summary
  exit_with 14
fi

print_summary
exit_with 0
