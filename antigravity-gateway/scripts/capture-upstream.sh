#!/usr/bin/env bash
# 抓取真实上游报文：用 -dump 落盘，事后按需比对
# 用法：GOOGLE_REFRESH_TOKEN=1//0xxx ./scripts/capture-upstream.sh
set -euo pipefail
cd "$(dirname "$0")/.."

DUMP_DIR="${DUMP_DIR:-/tmp/agdump}"
ACCT="${ACCT:-config/accounts.json}"

if [ -z "${GOOGLE_REFRESH_TOKEN:-}" ] && [ ! -f "$ACCT" ]; then
  echo "需要 GOOGLE_REFRESH_TOKEN 或已存在的 $ACCT" >&2
  exit 1
fi

if [ -n "${GOOGLE_REFRESH_TOKEN:-}" ]; then
  mkdir -p config
  cat > "$ACCT" <<JSON
[{ "id":"acct-capture","project":"${GOOGLE_PROJECT:-}","refresh_token":"${GOOGLE_REFRESH_TOKEN}",
   "limits":{"rpm":10,"concurrent":1,"daily_tokens":200000} }]
JSON
  chmod 600 "$ACCT"
fi

mkdir -p "$DUMP_DIR"
export PATH="$HOME/.local/toolchain/go/bin:$PATH"
go build -o bin/gateway ./cmd/gateway

pkill -x gateway 2>/dev/null || true
setsid nohup ./bin/gateway -config config/gateway.local.yaml -accounts "$ACCT" -dump "$DUMP_DIR" \
  > /tmp/gw-capture.log 2>&1 < /dev/null &
sleep 2

echo "== 触发一次真实请求 =="
curl -s -X POST http://127.0.0.1:8788/v1beta/models/gemini-3-pro:generateContent \
  -H 'Content-Type: application/json' \
  -d '{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}' | head -c 800
echo

echo "== 落盘文件 =="
ls -l "$DUMP_DIR" | tail -5
echo
echo "重点核对：User-Agent / X-Goog-Api-Client / Client-Metadata / 信封字段 / labels 键名"
echo "文件：$DUMP_DIR/*-req.http 与 *-resp.http（含提示词，勿外传）"
