#!/usr/bin/env bash
# 本机每日电视源筛选一键脚本（Windows Git Bash）
# 用法: bash scripts/local_daily.sh [--no-push]
#   --no-push  只跑快测+筛选+保险检查并打印摘要，不提交不推送
# 背景: 2026-12-30 起每日筛选改在本机（国内出口）跑，海外 GitHub runner 探测国内源
#       失真（域名源 net 基本选不上）。两个 workflow 的定时触发已停，仅留手动兜底。
# 注意: 首次运行前请先提交本次新增/修改的 workflow、脚本与 .gitignore，否则步骤 3
#       的 pull 会因本地改动与远端新提交冲突而失败（退出码 10；本脚本产物已列入
#       豁免名单并会在步骤 2 自动还原，不受影响）。
# 退出码: 1=用法错误/步骤 7-8 通用失败
#         2=工作区有未提交改动（不含豁免名单：3 个 workflow + 3 个脚本 + .gitignore
#           + 本脚本 3 个产物；产物改动由步骤 2 自动还原）
#         10=git fetch/pull 失败
#         11=verify_and_pick.py 失败
#         12=入选条目骤降（NEW=0 或 NEW < OLD 的 70%）
#         13=入选条目 NEW < 40（上游疑似基本没拉到，替代判据，见步骤 6 注释）
#         14=推送最终失败（rebase 重试 3 次仍失败）

set -u

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd -P)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd -P)"
cd "$REPO_ROOT" || exit 1

# 关键: 让 Python 读写文件与打印都按 UTF-8（Actions 产出的即 UTF-8 文件；Windows 下
# 默认 GBK 会把频道名写坏。两个 py 的 open() 已显式 encoding=utf-8，这里再兜住 stdout/stderr）
export PYTHONUTF8=1

LOG_FILE="output/local_daily.log"
mkdir -p output

T_START=$(date +%s)
PUSHED="否"
COMMIT_HASH=""
NEW=0
OLD=0
NO_PUSH=0

# 全程输出（stdout+stderr）每行加时间戳，同时回显终端并追加到 output/local_daily.log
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
  local hd net
  hd=$(grep -c 'x-line="hd"' output/channels.m3u8) || hd=0
  net=$(grep -c 'x-line="net"' output/channels.m3u8) || net=0
  hd="${hd:-0}"; net="${net:-0}"
  log "========== 摘要 =========="
  log "已推送: $PUSHED"
  log "提交: ${COMMIT_HASH:-无（未提交或 --no-push）}"
  log "入选条目: $NEW（上一版: $OLD）"
  log "hd 线路条目: $hd | net 线路条目: $net"
  log "总耗时: $(( $(date +%s) - T_START ))s"
}

# ---- 参数解析 ----
for arg in "$@"; do
  case "$arg" in
    --no-push) NO_PUSH=1 ;;
    *) log "错误: 未知参数 $arg（用法: bash scripts/local_daily.sh [--no-push]）"; exit_with 1 ;;
  esac
done

# ---- 步骤 1: 脏检查（豁免名单=在改的 3 workflow + 3 脚本 + .gitignore + 本脚本
#      产物，其余有未提交改动即停；产物改动随后由步骤 2 还原）----
step_begin "步骤1 脏检查"
DIRTY="$(git status --porcelain --untracked-files=no -- \
  ':(exclude).github/workflows/tv.yml' \
  ':(exclude).github/workflows/healthcheck.yml' \
  ':(exclude).github/workflows/radio.yml' \
  ':(exclude).gitignore' \
  ':(exclude)scripts/local_daily.sh' \
  ':(exclude)scripts/local_radio.sh' \
  ':(exclude)scripts/verify_and_pick.py' \
  ':(exclude)output/channels.m3u8' \
  ':(exclude)output/report.json' \
  ':(exclude)output/health.json')"
if [ -n "$DIRTY" ]; then
  log "错误: 工作区有未提交改动（不在豁免名单内），为保护改动不继续。涉及:"
  log "$DIRTY"
  print_summary
  exit_with 2
fi
step_done

# ---- 步骤 2: 还原上次未推送的产物（避免本地旧产物与远端新产物冲突导致 pull 失败；
#      某产物在 HEAD 里不存在时忽略该文件继续）----
step_begin "步骤2 还原上次未推送的产物"
for f in output/channels.m3u8 output/report.json output/health.json; do
  git checkout HEAD -- "$f" 2>/dev/null || true
done
step_done

# ---- 步骤 3: 同步远端 ----
step_begin "步骤3 同步远端 main"
if ! git fetch origin; then
  log "错误: git fetch origin 失败"
  exit_with 10
fi
if ! git pull --ff-only origin main; then
  log "错误: git pull --ff-only origin main 失败（首次运行请先提交本仓库的脚本/workflow 改动）"
  exit_with 10
fi
step_done

# ---- 步骤 4: 源健康快测（失败仅警告并继续）----
step_begin "步骤4 源健康快测 quick_healthcheck"
if ! python scripts/quick_healthcheck.py --timeout 10 --workers 16; then
  log "警告: 快测失败，health.json 可能未更新，继续筛选"
fi
step_done

# ---- 步骤 5: 每日筛选 ----
step_begin "步骤5 每日筛选 verify_and_pick"
if ! python scripts/verify_and_pick.py; then
  log "错误: verify_and_pick.py 失败"
  exit_with 11
fi
step_done

# ---- 步骤 6: 保险检查 ----
step_begin "步骤6 保险检查"
NEW="$(grep -c '^#EXTINF' output/channels.m3u8 || true)"
OLD="$(git show HEAD:output/channels.m3u8 2>/dev/null | grep -c '^#EXTINF' || true)"
NEW="${NEW:-0}"; OLD="${OLD:-0}"
log "入选条目: 本次 $NEW，上一版 $OLD"
MIN_KEEP=$(( OLD * 70 / 100 ))
if [ "$NEW" -eq 0 ] || [ "$NEW" -lt "$MIN_KEEP" ]; then
  log "错误: 入选数骤降（NEW=$NEW, OLD=$OLD, 70% 阈值=$MIN_KEEP），不推"
  print_summary
  exit_with 12
fi
# 上游拉取健全性: verify_and_pick.py 未把「候选总数」（len(usable)，脚本 :1060 仅打印）
# 写入 report.json（写 report 的字段清单见 :916-944），没有可用的候选数字段，故按
# 规格改用替代判据 NEW < 40: 正常每日入选远超 40，上游基本没拉到时 NEW 会断崖。
if [ "$NEW" -lt 40 ]; then
  log "错误: 入选条目 $NEW < 40，疑似上游基本没拉到，不推"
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

# ---- 步骤 7: 暂存产物 ----
step_begin "步骤7 暂存产物"
if ! git add output/channels.m3u8 output/report.json output/health.json; then
  log "错误: git add 失败"
  exit_with 1
fi
if git diff --cached --quiet; then
  log "无变化，跳过提交"
  print_summary
  exit_with 0
fi
step_done

# ---- 步骤 8: 提交 ----
step_begin "步骤8 提交"
COMMIT_MSG="chore: 每日电视源筛选(本机) $(date -u +%F)"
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
