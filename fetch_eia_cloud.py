#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
云端抓取脚本（运行在 GitHub Actions，美国云端 IP，无 Akamai 本地出口 IP 封禁问题）。
只用 Python 标准库，无需 pip install。

服务三个板块（仓库只存公开 EIA 数据，绝不存 key）：
  P9 估值：data/wcestus1.csv, data/wcrrius2.csv（全量周度 CSV，stock/inputs 千桶与千桶/日）
  P3 库存：data/p3_api_v2/<sid>.json（6 个核心库存/开工率序列官方 v2 原始 JSON，最近 60 周）
           data/wpsr/psw01.2.csv, psw02.2.csv, psw03.2.csv（新版官方 WPSR CSV 原文字节，旧 table*.csv 已于 12-09 停用）
           data/wpsr/release_dates.json（从 CSV 的 Date → Release_Date 列直接汇总，官方发布日期）
  P8 技术：data/p8_eia/RBRTE.json, RWTC.json（日度现货收盘官方 v2 原始 JSON，最近 90 天，交叉校验用）

EIA_API_KEY 从 GitHub Actions Secret 注入环境变量；任何报错均脱敏，绝不打印或落盘 key。
全部数据先在内存拉齐并过门禁，再统一写盘（避免半截数据入库）。
"""
import csv
import hashlib
import io
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

BASE = "https://api.eia.gov/v2"
WPSR_IR_BASE = "https://ir.eia.gov/wpsr"
WPSR_PAGE_URL = "https://www.eia.gov/petroleum/supply/weekly/"

P9_SERIES = [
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

P3_API_SERIES = [
    ("WCESTUS1", "petroleum/stoc/wstk", "Thousand Barrels)"),
    ("WCSSTUS1", "petroleum/stoc/wstk", "Thousand Barrels)"),
    ("W_EPC0_SAX_YCUOK_MBBL", "petroleum/stoc/wstk", "Thousand Barrels)"),
    ("WGTSTUS1", "petroleum/stoc/wstk", "Thousand Barrels)"),
    ("WDISTUS1", "petroleum/stoc/wstk", "Thousand Barrels)"),
    ("WPULEUS3", "petroleum/pnp/wiup", "Percent Utilization"),
]

WPSR_MODERN_FILES = ["psw01.2.csv", "psw02.2.csv", "psw03.2.csv"]
P8_DAILY = ["RBRTE", "RWTC"]

# 新版 WPSR 全部 27 个 Weekly 字段对应的真实周频 API v2 来源（按路由分组，每组一次请求）
# 用途：给本地提供精确的上期历史值（避免用「当期 − 舍入后的周变化」反推上期造成 0.001 偏差）
WPSR_WEEKLY_API_GROUPS = [
    ("petroleum/sum/sndw", ["WCRFPUS2", "WCRNTUS2", "WCRIMUS2", "WCREXUS2", "WCRRIUS2"]),
    ("petroleum/stoc/wstk", ["WCESTP11", "WCESTP21", "WCESTP31", "WCESTP41", "WCESTP51",
                             "W_EPC0_SKA_NUS_MBBL", "WCESTUS1", "WCSSTUS1",
                             "W_EPC0_SAX_YCUOK_MBBL", "WGTSTUS1", "WDISTUS1"]),
    ("petroleum/move/wimpc", [
        "W_EPC0_IM0_NUS-NCA_MBBLD", "W_EPC0_IM0_NUS-NMX_MBBLD", "W_EPC0_IM0_NUS-NSA_MBBLD",
        "W_EPC0_IM0_NUS-NVE_MBBLD", "W_EPC0_IM0_NUS-NIZ_MBBLD", "W_EPC0_IM0_NUS-NBR_MBBLD",
        "W_EPC0_IM0_NUS-NCO_MBBLD", "W_EPC0_IM0_NUS-NNI_MBBLD", "W_EPC0_IM0_NUS-NGY_MBBLD",
        "W_EPC0_IM0_NUS-NAR_MBBLD",
    ]),
    ("petroleum/pnp/wiup", ["WPULEUS3"]),
]


def redact(text, secret):
    s = str(text)
    if secret and len(secret) >= 4:
        s = s.replace(secret, "***")
    return s


def http_get(url, timeout=60):
    req = urllib.request.Request(url, headers={
        "User-Agent": "Mozilla/5.0 (compatible; github-actions-eia-bridge/2.0)",
        "Accept": "*/*",
    })
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def fetch_api_json(route, sid, frequency, length, key, unit_desc_must=None):
    rows, title = [], ""
    offset, page = 0, 5000
    while True:
        qs = urllib.parse.urlencode([
            ("api_key", key),
            ("frequency", frequency),
            ("data[0]", "value"),
            ("facets[series][]", sid),
            ("sort[0][column]", "period"),
            ("sort[0][direction]", "desc"),
            ("offset", offset),
            ("length", min(page, max(1, length - offset))),
        ])
        url = f"{BASE}/{route}/data/?{qs}"
        req = urllib.request.Request(url, headers={"User-Agent": "github-actions-eia-bridge/2.0"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                j = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            b = e.read(1000).decode("utf-8", errors="replace")
            raise RuntimeError(f"API {sid} HTTP {e.code}: {redact(b, key)}") from e
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise RuntimeError(f"API {sid} network error: {redact(str(e), key)}") from e
        resp = j.get("response") or {}
        batch = resp.get("data") or []
        for item in batch:
            if item.get("series") != sid:
                raise RuntimeError(f"API {sid} got wrong series {item.get('series')}")
            desc = str(item.get("series-description") or "")
            if unit_desc_must and unit_desc_must not in desc:
                raise RuntimeError(f"API {sid} unit desc mismatch: {desc!r}")
            title = desc
            rows.append(item)
        offset += len(batch)
        if not batch or offset >= length:
            break
    rows = rows[:length]
    return rows, title


def valid_num(v):
    try:
        fv = float(v)
        return fv if fv > 0 else None
    except (TypeError, ValueError):
        return None


def fetch_api_multi(route, sids, frequency, length, key):
    """一次请求带多个 facets[series][]，按 series 分组并按 period 降序截取 length 期。"""
    params = [("api_key", key), ("frequency", frequency), ("data[0]", "value")]
    for s in sids:
        params.append(("facets[series][]", s))
    params += [("sort[0][column]", "period"), ("sort[0][direction]", "desc"),
               ("length", str(length * len(sids) + 50))]
    url = f"{BASE}/{route}/data/?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"User-Agent": "github-actions-eia-bridge/2.0"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            j = json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        b = e.read(1000).decode("utf-8", errors="replace")
        raise RuntimeError(f"API multi {route} HTTP {e.code}: {redact(b, key)}") from e
    resp = j.get("response") or {}
    batch = resp.get("data") or []
    grouped = {s: [] for s in sids}
    for item in batch:
        s = item.get("series")
        if s in grouped:
            grouped[s].append(item)
    out = {}
    for s in sids:
        rows = sorted(grouped[s], key=lambda r: str(r.get("period") or ""), reverse=True)[:length]
        if len(rows) < 3:
            raise RuntimeError(f"API multi {route}/{s} 返回期数不足 {len(rows)}")
        out[s] = rows
    return out


def parse_csv_text(raw_bytes, label):
    txt = raw_bytes.decode("utf-8-sig", errors="strict")
    head = txt[:400].lower()
    if "release_date" not in head or "sourcekey" not in head or "<html" in head:
        raise RuntimeError(f"{label} 非预期 WPSR CSV 表头（可能返回 HTML 错误页）：{txt[:120]!r}")
    rows = list(csv.DictReader(io.StringIO(txt)))
    if not rows:
        raise RuntimeError(f"{label} CSV 行数为 0")
    return rows


def main():
    key = os.environ.get("EIA_API_KEY", "").strip()
    if not key:
        print("[ERROR] 环境变量 EIA_API_KEY 为空（请检查仓库 Settings → Secrets and variables → Actions）", file=sys.stderr)
        return 1

    today = datetime.now(timezone.utc).date()
    staged_csv_text = {}      # path -> str (CSV 文本)
    staged_files = {}         # path -> bytes
    manifest = {
        "bridge_version": "2.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "source": "EIA Open Data API v2 & official WPSR CSV (official primary, via GitHub Actions runner)",
        "source_tier": "official_primary_eia",
        "series": {},
        "p3_api_v2": {},
        "p3_wpsr_api": {},
        "wpsr": {},
        "p8_eia": {},
    }

    # 1) P9 两条全量周度 CSV
    for meta in P9_SERIES:
        # 分页拉全量
        raw_rows, skipped, title = [], 0, ""
        offset, page = 0, 5000
        while True:
            qs = urllib.parse.urlencode([
                ("api_key", key), ("frequency", "weekly"), ("data[0]", "value"),
                ("facets[series][]", meta["sid"]),
                ("sort[0][column]", "period"), ("sort[0][direction]", "asc"),
                ("offset", offset), ("length", page),
            ])
            req = urllib.request.Request(f"{BASE}/{meta['route']}/data/?{qs}",
                                         headers={"User-Agent": "github-actions-eia-bridge/2.0"})
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    j = json.loads(r.read().decode("utf-8"))
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
                raise RuntimeError(f"P9 {meta['sid']} API 失败：{redact(str(e), key)}") from e
            resp = j.get("response") or {}
            batch = resp.get("data") or []
            for item in batch:
                desc = str(item.get("series-description") or "")
                if meta["unit_desc"] not in desc:
                    raise RuntimeError(f"{meta['sid']} unit desc mismatch: {desc!r}")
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
                raw_rows.append((d, v))
            offset += len(batch)
            total = int(resp.get("total") or offset)
            if not batch or offset >= total:
                break
        out = sorted({d: v for d, v in raw_rows}.items(), key=lambda kv: kv[0])
        if len(out) < 2000:
            raise RuntimeError(f"{meta['sid']} rows {len(out)} < 2000")
        age = (today - date.fromisoformat(out[-1][0])).days
        if age < -2 or age > 21:
            raise RuntimeError(f"{meta['sid']} latest {out[-1][0]} age {age}d abnormal")
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["date", meta["col"]])
        for d, v in out:
            w.writerow([d, int(v) if float(v).is_integer() else v])
        staged_csv_text[meta["out_csv"]] = buf.getvalue()
        manifest["series"][meta["sid"]] = {
            "csv": meta["out_csv"], "col": meta["col"], "title": title,
            "n_rows": len(out), "skipped_rows": skipped, "first": out[0][0],
            "last": out[-1][0], "age_days": age, "latest_value": out[-1][1],
            "api_route": meta["route"],
        }
        print(f"[OK] P9 {meta['sid']} {len(out)} rows last={out[-1][0]} v={out[-1][1]}")

    # 2) P3 六个 API v2 原始 JSON（最近 60 周，降序）
    p3_latest_period = None
    for sid, route, unit_must in P3_API_SERIES:
        rows, title = fetch_api_json(route, sid, "weekly", 60, key, unit_must)
        if len(rows) < 40:
            raise RuntimeError(f"P3 {sid} rows {len(rows)} < 40")
        last_p = str(rows[0]["period"])
        age = (today - date.fromisoformat(last_p[:10])).days
        if age < -2 or age > 21:
            raise RuntimeError(f"P3 {sid} latest {last_p} age {age}d abnormal")
        rel = f"data/p3_api_v2/{sid}.json"
        staged_files[rel] = json.dumps({"response": {"data": rows}}, ensure_ascii=False).encode("utf-8")
        manifest["p3_api_v2"][sid] = {"path": rel, "rows": len(rows), "last": last_p, "latest_value": rows[0]["value"], "title": title}
        if sid == "WCESTUS1":
            p3_latest_period = last_p
        print(f"[OK] P3 API {sid} rows={len(rows)} last={last_p} v={rows[0]['value']}")

    # 3) WPSR 新版 CSV 原文（psw01.2/02.2/03.2）+ 官方发布日映射
    release_dates = {}
    wps_dates = set()
    for fname in WPSR_MODERN_FILES:
        url = f"{WPSR_IR_BASE}/{fname}"
        try:
            raw = http_get(url, timeout=60)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise RuntimeError(f"WPSR {fname} 下载失败：{redact(str(e), key)}") from e
        rows = parse_csv_text(raw, fname)
        staged_files[f"data/wpsr/{fname}"] = raw.encode("utf-8") if isinstance(raw, str) else raw
        w_dates = {str(r.get("Date") or "")[:10] for r in rows if str(r.get("Frequency")) == "Weekly"}
        wps_dates |= {d for d in w_dates if len(d) == 10}
        for r in rows:
            d = str(r.get("Date") or "")[:10]
            rd = str(r.get("Release_Date") or "")[:10]
            if len(d) == 10 and len(rd) == 10:
                release_dates[d] = rd
        manifest["wpsr"][fname] = {"path": f"data/wpsr/{fname}", "n_rows": len(rows), "bytes": len(raw)}
        print(f"[OK] WPSR {fname} rows={len(rows)} weekly_dates={sorted(w_dates)}")
    if len(wps_dates) != 1:
        raise RuntimeError(f"三张新版 WPSR 表的数据周不一致：{sorted(wps_dates)}")
    wpsr_week = sorted(wps_dates)[0]
    wpsr_age = (today - date.fromisoformat(wpsr_week)).days
    if wpsr_age < -2 or wpsr_age > 21:
        raise RuntimeError(f"WPSR 最新周 {wpsr_week} 日期异常（age {wpsr_age}d）")

    # 云端交叉核对：WPSR CSV 的 WCESTUS1 周值必须与 API 最新周一致（单位都是千桶）
    rows1 = parse_csv_text(staged_files["data/wpsr/psw01.2.csv"], "psw01.2")
    wcestus_row = next((r for r in rows1 if r.get("Sourcekey") == "WCESTUS1" and r.get("Frequency") == "Weekly"), None)
    if not wcestus_row:
        raise RuntimeError("psw01.2 缺少 WCESTUS1 Weekly 行")
    wcestus_csv_v = float(str(wcestus_row["Value"]).replace(",", ""))
    wcestus_api_v = float(manifest["p3_api_v2"]["WCESTUS1"]["latest_value"])
    if abs(wcestus_csv_v - wcestus_api_v) > 1e-6:
        raise RuntimeError(f"WPSR CSV 与 API 的 WCESTUS1 不一致：{wcestus_csv_v} vs {wcestus_api_v}")
    if wpsr_week != p3_latest_period[:10]:
        raise RuntimeError(f"WPSR 周 {wpsr_week} 与 API 周 {p3_latest_period} 不一致")
    print(f"[OK] 云端交叉核对通过：WPSR 与 API 同为 {wpsr_week}，WCESTUS1={wcestus_csv_v}")

    # 拉取 27 个 Weekly 字段的真实周频历史并做 CSV/API 当期值一致性核对
    weekly_hist = {}
    for route, sids in WPSR_WEEKLY_API_GROUPS:
        part = fetch_api_multi(route, sids, "weekly", 6, key)
        weekly_hist.update(part)
        print(f"[OK] WPSR 周频 API {route} {len(sids)} 序列")

    csv_weekly_by_sk = {}
    for fname in WPSR_MODERN_FILES:
        rows = parse_csv_text(staged_files[f"data/wpsr/{fname}"], fname)
        for r in rows:
            if str(r.get("Frequency")) == "Weekly":
                csv_weekly_by_sk[str(r["Sourcekey"])] = r

    for sids_grp in [s for _, ss in WPSR_WEEKLY_API_GROUPS for s in ss]:
        rows = weekly_hist[sids_grp]
        last_p = str(rows[0]["period"])[:10]
        if last_p != wpsr_week:
            raise RuntimeError(f"周频 API {sids_grp} 最新期 {last_p} 与 WPSR CSV 周 {wpsr_week} 不一致")
        cr = csv_weekly_by_sk.get(sids_grp)
        if cr:
            cv = float(str(cr["Value"]).replace(",", ""))
            av = float(rows[0]["value"])
            if abs(cv - av) > 1e-6:
                raise RuntimeError(f"{sids_grp} CSV 当期值 {cv} 与 API 当期值 {av} 不等，拒绝写桥")
        rel = f"data/p3_wpsr_api/{sids_grp}.json"
        staged_files[rel] = json.dumps({"response": {"data": rows}}, ensure_ascii=False).encode("utf-8")
        manifest["p3_wpsr_api"][sids_grp] = {"path": rel, "rows": len(rows), "last": last_p, "latest_value": rows[0]["value"]}
    manifest["wpsr"]["weekly_api_count"] = len(manifest["p3_wpsr_api"])
    print(f"[OK] 27 个 Weekly 字段 API 历史全部就绪且与 CSV 当期值一致（共 {len(manifest['p3_wpsr_api'])} 个）")

    staged_files["data/wpsr/release_dates.json"] = json.dumps({
        "release_dates": release_dates,
        "generated_at_utc": manifest["generated_at_utc"],
        "source": "psw01.2/02.2/03.2.csv Release_Date & Date columns",
    }, ensure_ascii=False).encode("utf-8")
    manifest["wpsr"]["release_dates"] = {"path": "data/wpsr/release_dates.json", "week": wpsr_week,
                                         "release_date": release_dates.get(wpsr_week)}
    # WPSR 页面 HTML（仅供调试/人读，非本地必需）
    try:
        html = http_get(WPSR_PAGE_URL, timeout=40)
        if b"Release Date" in html and b"<html" in html[:2000].lower():
            staged_files["data/wpsr/wpsr_page.html"] = html
    except Exception as e:  # noqa: BLE001
        print(f"[INFO] WPSR 页面 HTML 未取到（不影响 release_dates.json）：{str(e)[:100]}")

    # 4) P8 日度现货 RBRTE / RWTC（最近 90 天原始 v2 JSON）
    for sid in P8_DAILY:
        rows, title = fetch_api_json("petroleum/pri/spt", sid, "daily", 90, key)
        clean = [r for r in rows if valid_num(r.get("value")) is not None]
        if len(clean) < 30:
            raise RuntimeError(f"P8 {sid} 有效日数据 {len(clean)} < 30")
        last_d = str(clean[0]["period"])[:10]
        age = (today - date.fromisoformat(last_d)).days
        if age < -1 or age > 10:
            raise RuntimeError(f"P8 {sid} 最新日 {last_d} 距今天 {age} 天，异常")
        rel = f"data/p8_eia/{sid}.json"
        staged_files[rel] = json.dumps({"response": {"data": clean}}, ensure_ascii=False).encode("utf-8")
        manifest["p8_eia"][sid] = {"path": rel, "rows": len(clean), "last": last_d, "latest_close": float(clean[0]["value"]), "title": title}
        print(f"[OK] P8 {sid} clean_rows={len(clean)} last={last_d} close={clean[0]['value']}")

    # ---- 全部内存校验通过 → 统一写盘 ----
    for rel, text in staged_csv_text.items():
        full = os.path.join(rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8", newline="") as f:
            f.write(text)
        b = open(full, "rb").read()
        for k, v in manifest["series"].items():
            if v["csv"] == rel:
                v["sha256_csv"] = hashlib.sha256(b).hexdigest()
    for rel, bdata in staged_files.items():
        full = os.path.join(rel)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "wb") as f:
            f.write(bdata)

    with open("data/manifest.json", "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    print("[DONE] 全部桥数据写盘完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())
