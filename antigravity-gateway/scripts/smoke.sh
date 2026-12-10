#!/usr/bin/env bash
# 三协议冒烟：确认网关在本机可用（不依赖真实上游时需配合 mock，见 README）
set -uo pipefail
BASE="${BASE:-http://127.0.0.1:8788}"

echo "== health =="
curl -s "$BASE/healthz"; echo

echo "== gemini (non-stream) =="
curl -s -X POST "$BASE/v1beta/models/gemini-3-pro:generateContent" \
  -H 'Content-Type: application/json' \
  -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}' | head -c 400; echo

echo "== gemini (stream) =="
curl -s -N -X POST "$BASE/v1beta/models/gemini-3-pro:streamGenerateContent" \
  -H 'Content-Type: application/json' \
  -d '{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}' | head -c 400; echo

echo "== openai (stream) =="
curl -s -N -X POST "$BASE/v1/chat/completions" -H 'Content-Type: application/json' \
  -d '{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}' | head -c 400; echo

echo "== claude (stream) =="
curl -s -N -X POST "$BASE/v1/messages" -H 'Content-Type: application/json' \
  -d '{"model":"claude-sonnet-4-5","max_tokens":100,"stream":true,"messages":[{"role":"user","content":"hi"}]}' | head -c 400; echo

echo "== model not found =="
curl -s -o /dev/null -w "status=%{http_code}\n" -X POST "$BASE/v1beta/models/nope:generateContent" \
  -H 'Content-Type: application/json' -d '{"contents":[]}'
