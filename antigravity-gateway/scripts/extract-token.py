#!/usr/bin/env python3
"""从 agy 落盘的任意文件里提取 OAuth 凭据，生成网关可用的 accounts.json。

用法：
  python3 scripts/extract-token.py <文件> [更多文件...] [--write config/accounts.json]
"""
import json
import re
import sys

REFRESH_PAT = re.compile(r'(?:1//0|1%2F%2F0)[A-Za-z0-9_\-\.%]{20,}')
ACCESS_PAT = re.compile(r'ya29\.[A-Za-z0-9_\-\.]{20,}')
EMAIL_PAT = re.compile(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}')
PROJECT_PAT = re.compile(r'(?:cloudaicompanionProject|project[_-]?id)["\':\s]+([a-z][a-z0-9\-]{4,40})')


def scan(path: str) -> dict:
    try:
        raw = open(path, 'rb').read()
    except OSError as e:
        print(f"[skip] {path}: {e}", file=sys.stderr)
        return {}
    txt = raw.decode('utf-8', 'ignore')
    out = {}

    # JSON 结构优先
    for m in re.finditer(r'\{[^{}]*"refresh_token"[^{}]*\}', txt):
        try:
            obj = json.loads(m.group(0))
        except Exception:
            continue
        for k in ("refresh_token", "access_token", "email", "project_id"):
            if obj.get(k):
                out.setdefault(k, obj[k])

    if "refresh_token" not in out:
        m = REFRESH_PAT.search(txt)
        if m:
            out["refresh_token"] = m.group(0)
    if "access_token" not in out:
        m = ACCESS_PAT.search(txt)
        if m:
            out["access_token"] = m.group(0)
    if "email" not in out:
        for m in EMAIL_PAT.finditer(txt):
            e = m.group(0)
            if "google.com" not in e and "example" not in e:
                out["email"] = e
                break
    if "project" not in out:
        m = PROJECT_PAT.search(txt)
        if m:
            out["project"] = m.group(1)
    if out:
        print(f"[hit] {path}: {', '.join(out.keys())}")
    return out


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    write = "--write" in sys.argv
    dest = "config/accounts.json"
    for i, a in enumerate(sys.argv):
        if a == "--write" and i + 1 < len(sys.argv):
            dest = sys.argv[i + 1]

    merged = {}
    for p in args:
        got = scan(p)
        for k, v in got.items():
            if k not in merged:
                merged[k] = v

    if not merged.get("refresh_token") and not merged.get("access_token"):
        print("没有找到 refresh_token / access_token", file=sys.stderr)
        return 1

    acct = {
        "id": "acct-agy",
        "email": merged.get("email", ""),
        "project": merged.get("project", ""),
        "limits": {"rpm": 10, "concurrent": 3, "daily_tokens": 500000},
    }
    if merged.get("refresh_token"):
        acct["refresh_token"] = merged["refresh_token"]
    elif merged.get("access_token"):
        acct["access_token"] = merged["access_token"]

    data = [acct]
    print(json.dumps(data, ensure_ascii=False, indent=2))
    if write:
        import os
        os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
        with open(dest, "w") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.chmod(dest, 0o600)
        print(f"\n已写入 {dest}（0600）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
