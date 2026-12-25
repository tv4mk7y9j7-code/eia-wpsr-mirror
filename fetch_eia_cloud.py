#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
云端抓取脚本（运行在 GitHub Actions，美国云端 IP，无 Akamai IP 封禁问题）。
只用 Python 标准库，无需 pip install。

从 EIA 官方 API v2 拉取两条序列全量周度历史 → 严格校验 → 写入 data/*.csv + data/manifest.json。
EIA_API_KEY 从 GitHub Actions Secret 注入环境变量；任何报错均脱敏，绝不打印或落盘 key。
"""
import csv
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

BASE = "https://api.eia.gov/v2"
SERIES = [
    {
        "sid": "WCESTUS1",
        "out_csv": "data/wcestus1.csv",
        "col": "stocks_kbbl",
        "route": "petroleum/stoc/wstk",
        "unit_desc": "Thousand Barrels)",
    },
    {
        "sid": "WCRRIUS2",
        "out_csv": "data/wcrrius2.csv",
        "col": "inputs_kbd",
        "route": "petroleum/pnp/wiup",
        "unit_desc": "Thousand Barrels per Day)",
    },
]


def redact(text, secret):
    s = str(text)
    if secret and len(secret) >= 4:
        s = s.replace(secret, "***")
    return s


def fetch_series(meta, key):
    rows, skipped, title = [], 0, ""
    offset, page = 0, 5000
    while True:
        qs = urllib.parse.urlencode([
            ("api_key", key),
            ("frequency", "weekly"),
            ("data[0]", "value"),
            ("facets[series][]", meta["sid"]),
            ("sort[0][column]", "period"),
            ("sort[0][direction]", "asc"),
            ("offset", offset),
            ("length", page),
        ])
        url = f"{BASE}/{meta['route']}/data/?{qs}"
        req = urllib.request.Request(url, headers={"User-Agent": "github-actions-eia-bridge/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                j = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            b = e.read(1000).decode("utf-8", errors="replace")
            raise RuntimeError(f"{meta['sid']} HTTP {e.code}: {redact(b, key)}") from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise RuntimeError(f"{meta['sid']} network error: {redact(str(e), key)}") from e

        resp = j.get("response") or {}
        batch = resp.get("data") or []
        if offset == 0 and not batch:
            raise RuntimeError(f"{meta['sid']} returned 0 rows from API")
        for item in batch:
            if item.get("series") != meta["sid"]:
                raise RuntimeError(f"{meta['sid']} got wrong series {item.get('series')}")
            desc = str(item.get("series-description") or "")
            if meta["unit_desc"] not in desc:
                raise RuntimeError(f"{meta['sid']} unexpected unit desc: {desc!r}")
            title = desc
            try:
                d = date.fromisoformat(str(item.get("period"))[:10]).isoformat()
                v = float(item.get("value"))
            except (ValueError, TypeError):
                skipped += 1
                continue
            if v <= 0:
                skipped += 1
                continue
            rows.append((d, v))
        offset += len(batch)
        total = int(resp.get("total") or offset)
        if not batch or offset >= total:
            break

    dedup = {d: v for d, v in rows}
    out = sorted(dedup.items(), key=lambda kv: kv[0])
    # 质量门禁：EIA 周度序列自 1982 年起应有 2000+ 行；最新周距今天不超过 21 天
    if len(out) < 2000:
        raise RuntimeError(f"{meta['sid']} only {len(out)} valid rows (<2000)，拒绝覆盖仓库数据")
    last_d = date.fromisoformat(out[-1][0])
    today = datetime.now(timezone.utc).date()
    age_days = (today - last_d).days
    if age_days < -2 or age_days > 21:
        raise RuntimeError(f"{meta['sid']} 最新周 {out[-1][0]} 距今天 {age_days} 天，超出正常范围，拒绝写回")
    return out, skipped, title, age_days


def main():
    key = os.environ.get("EIA_API_KEY", "").strip()
    if not key:
        print("[ERROR] 环境变量 EIA_API_KEY 为空（请检查仓库 Settings → Secrets and variables → Actions）", file=sys.stderr)
        return 1
    os.makedirs("data", exist_ok=True)

    results = {}
    # 先全部拉完并过门禁，再写盘，避免半截文件
    for meta in SERIES:
        out, skipped, title, age = fetch_series(meta, key)
        results[meta["sid"]] = (meta, out, skipped, title, age)

    manifest = {
        "bridge_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "source": "EIA Open Data API v2 (official primary, via GitHub Actions runner)",
        "source_tier": "official_primary_eia_api_v2",
        "series": {},
    }
    for sid, (meta, out, skipped, title, age) in results.items():
        path = meta["out_csv"]
        with open(path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(["date", meta["col"]])
            for d, v in out:
                val = int(v) if float(v).is_integer() else v
                w.writerow([d, val])
        sha = hashlib.sha256(open(path, "rb").read()).hexdigest()
        manifest["series"][sid] = {
            "csv": path, "col": meta["col"], "title": title,
            "n_rows": len(out), "skipped_rows": skipped,
            "first": out[0][0], "last": out[-1][0], "age_days": age,
            "latest_value": out[-1][1], "sha256_csv": sha,
            "api_route": meta["route"],
        }
        print(f"[OK] {path}: {len(out)} rows {out[0][0]} -> {out[-1][0]} latest={out[-1][1]} age={age}d skipped={skipped}")

    with open("data/manifest.json", "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
