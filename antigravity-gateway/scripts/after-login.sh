#!/usr/bin/env bash
# 目的：agy 登录后，自动找出凭据落点并生成网关用的 accounts.json
# 用法：先用 `agy` 完成登录，再跑本脚本
set -uo pipefail

MARK="${1:-/tmp/agy_login_marker}"
[ -f "$MARK" ] || { echo "缺少标记文件 $MARK（登录前 touch 一个）" >&2; exit 1; }

echo "== 1. 登录后新增/修改的文件 =="
find "$HOME/.gemini" "$HOME/.config" "$HOME/.local/share" "$HOME/.cache/antigravity" \
     -type f -newer "$MARK" 2>/dev/null | while read -r f; do
  printf "%8s  %s\n" "$(stat -c%s "$f" 2>/dev/null)" "$f"
done

echo
echo "== 2. 含 token 特征的文件 =="
find "$HOME/.gemini" "$HOME/.config" "$HOME/.local/share" \
     -type f \( -name "*.json" -o -name "*.pbtxt" -o -name "*.db" -o -name "*.log" \) 2>/dev/null |
while read -r f; do
  if grep -qa -m1 -E '"refresh_token"|"access_token"|ya29\.|1//0[a-zA-Z0-9_-]{20,}' "$f" 2>/dev/null; then
    echo "[HIT] $f"
  fi
done

echo
echo "== 3. 密钥环（若用了系统 keyring）=="
command -v secret-tool >/dev/null && secret-tool search --all service antigravity 2>/dev/null | head -20 || echo "secret-tool 不可用"

echo
echo "== 4. 生成 accounts.json 提示 =="
echo "把上面命中的文件发我，或直接："
echo '  python3 scripts/extract-token.py <命中的文件>'
