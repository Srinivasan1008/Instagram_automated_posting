```python
#!/usr/bin/env python3
"""
Fast parallel collector for all available Instagram profile, Reels/feed media
insights, account-level insights, demographics, and publishing quota using
Meta's Graph API (graph.facebook.com/v22.0).

Uses only Python standard library modules — zero extra pip installs.
"""

from __future__ import annotations

import concurrent.futures
import csv
import datetime as dt
import json
import os
import statistics
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

API_HOST = os.environ.get("IG_API_HOST", "https://graph.facebook.com/v22.0").rstrip("/")
IG_USER_ID = os.environ.get("IG_USER_ID", "").strip()
IG_ACCESS_TOKEN = os.environ.get("IG_ACCESS_TOKEN", "").strip()

STATS_DIR = Path("stats")
TIMEOUT_SEC = 25
MAX_WORKERS = 8

REEL_INSIGHT_CANDIDATES = [
    "views",
    "reach",
    "saved",
    "shares",
    "total_interactions",
    "ig_reels_avg_watch_time",
    "ig_reels_video_view_total_time",
    "reels_skip_rate",
    "viewers",
    "total_views",
]

FEED_INSIGHT_CANDIDATES = [
    "views",
    "reach",
    "saved",
    "shares",
    "total_interactions",
    "follows",
    "profile_visits",
]

ACCOUNT_DAILY_METRICS = [
    "follower_count",
    "reach",
    "views",
    "profile_views",
    "website_clicks",
    "accounts_engaged",
    "total_interactions",
    "active_follower_count",
    "follows_and_unfollows",
]

DEMOGRAPHIC_BREAKDOWNS = ["age", "city", "country", "gender"]

MEDIA_CSV_FIELDS = [
    "snapshot_date_utc",
    "id",
    "timestamp",
    "media_product_type",
    "media_type",
    "like_count",
    "comments_count",
    "views",
    "reach",
    "saved",
    "shares",
    "total_interactions",
    "ig_reels_avg_watch_time_ms",
    "ig_reels_video_view_total_time_ms",
    "reels_skip_rate",
    "viewers",
    "total_views",
    "follows",
    "profile_visits",
    "permalink",
    "caption",
]

HISTORY_CSV_FIELDS = [
    "snapshot_date_utc",
    "username",
    "followers_count",
    "follows_count",
    "media_count",
    "quota_usage",
    "quota_total",
    "sum_media_views",
    "sum_media_reach",
    "sum_media_likes",
    "sum_media_comments",
    "sum_media_shares",
    "sum_media_saved",
]


def api_get(path_or_url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    if path_or_url.startswith("http"):
        url = path_or_url
    else:
        query = dict(params or {})
        query["access_token"] = IG_ACCESS_TOKEN
        url = f"{API_HOST}/{path_or_url.lstrip('/')}?{urllib.parse.urlencode(query)}"

    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            err_json = json.loads(raw)
        except json.JSONDecodeError:
            err_json = {"error": {"message": raw}}
        raise RuntimeError(f"HTTP {exc.code}: {err_json.get('error', err_json)}") from exc


def write_json(path: Path, data: Any) -> None:
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def parse_insight_value(metric_obj: dict[str, Any]) -> Any:
    if "total_value" in metric_obj and isinstance(metric_obj["total_value"], dict):
        return metric_obj["total_value"].get("value", "")
    values = metric_obj.get("values") or []
    if values:
        return values[0].get("value", "")
    return ""


def probe_supported_metrics(
    node_id: str,
    candidates: list[str],
    extra_params: dict[str, Any] | None = None,
    warnings: list[str] | None = None,
    label: str = "",
) -> tuple[list[str], dict[str, Any]]:
    """Probes metrics once to learn which ones succeed for this account/API version."""
    base = dict(extra_params or {})
    try:
        resp = api_get(f"{node_id}/insights", {**base, "metric": ",".join(candidates)})
        vals = {m["name"]: parse_insight_value(m) for m in resp.get("data", []) if "name" in m}
        return list(candidates), vals
    except Exception:
        supported: list[str] = []
        vals = {}
        for metric in candidates:
            try:
                resp = api_get(f"{node_id}/insights", {**base, "metric": metric})
                for m in resp.get("data", []):
                    if m.get("name") == metric:
                        vals[metric] = parse_insight_value(m)
                supported.append(metric)
            except Exception as exc:
                msg = str(exc)
                if warnings is not None and len(warnings) < 25:
                    warnings.append(f"{label or node_id} [{metric}]: {msg}")
                if "'code': 10" in msg or '"code": 10' in msg:
                    break
        return supported, vals


def fetch_media_insights_fast(media_id: str, metrics: list[str]) -> dict[str, Any]:
    if not metrics:
        return {}
    try:
        resp = api_get(f"{media_id}/insights", {"metric": ",".join(metrics)})
        return {m["name"]: parse_insight_value(m) for m in resp.get("data", []) if "name" in m}
    except Exception:
        return {}


def fetch_all_media() -> list[dict[str, Any]]:
    fields = (
        "id,caption,media_type,media_product_type,permalink,timestamp,"
        "like_count,comments_count,thumbnail_url"
    )
    items: list[dict[str, Any]] = []
    next_url: str | None = None
    first = True
    while first or next_url:
        first = False
        if next_url:
            resp = api_get(next_url)
        else:
            resp = api_get(f"{IG_USER_ID}/media", {"fields": fields, "limit": 100})
        items.extend(resp.get("data", []))
        next_url = (resp.get("paging") or {}).get("next")
        if len(items) >= 1000:
            break
    items.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
    return items


def to_int(val: Any) -> int:
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return 0


def append_daily_history(row: dict[str, Any]) -> None:
    history_path = STATS_DIR / "history_daily.csv"
    existing: list[dict[str, Any]] = []
    if history_path.exists():
        with history_path.open("r", encoding="utf-8", newline="") as f:
            existing = list(csv.DictReader(f))

    today = row["snapshot_date_utc"]
    existing = [r for r in existing if r.get("snapshot_date_utc") != today]
    existing.append(row)
    existing.sort(key=lambda r: r.get("snapshot_date_utc", ""))

    with history_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=HISTORY_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(existing)


def top_demo_entries(demo_obj: dict[str, Any], limit: int = 5) -> str:
    breakdowns = demo_obj.get("breakdowns") or []
    if not breakdowns:
        return "-"
    results = breakdowns[0].get("results") or []
    ranked = sorted(results, key=lambda r: to_int(r.get("value")), reverse=True)[:limit]
    parts = []
    for r in ranked:
        dims = "/".join(r.get("dimension_values") or [])
        parts.append(f"{dims}: {r.get('value')}")
    return ", ".join(parts) if parts else "-"


def write_summary(
    profile: dict[str, Any],
    quota: dict[str, Any],
    account_insights: dict[str, Any],
    demographics: dict[str, Any],
    media_rows: list[dict[str, Any]],
    warnings: list[str],
    snapshot_date: str,
) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file:
        return

    quota_cfg = quota.get("config") or {}
    reels = [r for r in media_rows if r["media_product_type"] == "REELS"]
    reel_views = [to_int(r["views"]) for r in reels if r["views"] not in ("", None)]
    total_views = sum(reel_views)
    median_views = int(statistics.median(reel_views)) if reel_views else 0
    total_reach = sum(to_int(r["reach"]) for r in reels)
    total_likes = sum(to_int(r["like_count"]) for r in reels)
    total_shares = sum(to_int(r["shares"]) for r in reels)
    total_saved = sum(to_int(r["saved"]) for r in reels)

    lines = [
        f"## Instagram Stats Snapshot — @{profile.get('username', IG_USER_ID)} ({snapshot_date} UTC)",
        "",
        f"**Name:** {profile.get('name', '-')} | **Bio:** {(profile.get('biography') or '-').replace(chr(10), ' ')}",
        "",
        "| Metric | Value |",
        "| :--- | :--- |",
        f"| Followers | {profile.get('followers_count', 'n/a')} |",
        f"| Following | {profile.get('follows_count', 'n/a')} |",
        f"| Posts / Reels | {profile.get('media_count', 'n/a')} ({len(reels)} Reels synced) |",
        f"| 24h Publishing Quota | {quota.get('quota_usage', 'n/a')} / {quota_cfg.get('quota_total', 'n/a')} |",
        f"| Total Reels Views | {total_views:,} (Median: {median_views:,}) |",
        f"| Total Reels Reach | {total_reach:,} |",
        f"| Total Reels Likes / Shares / Saved | {total_likes:,} / {total_shares:,} / {total_saved:,} |",
        "",
    ]

    daily = account_insights.get("daily_total_value") or {}
    if daily:
        lines.extend(["### Account Insights (Last 7 Days)", "", "| Metric | Value |", "| :--- | ---: |"])
        for k, v in daily.items():
            lines.append(f"| {k} | {v} |")
        lines.append("")

    fd = demographics.get("follower_demographics") or {}
    if fd:
        lines.extend(["### Follower Demographics (Top 5)", "", "| Breakdown | Top Values |", "| :--- | :--- |"])
        for bd in DEMOGRAPHIC_BREAKDOWNS:
            if bd in fd:
                lines.append(f"| {bd} | {top_demo_entries(fd[bd])} |")
        lines.append("")

    top_reels = sorted(reels, key=lambda r: (to_int(r["views"]), to_int(r["like_count"])), reverse=True)[:15]
    if top_reels:
        lines.extend([
            "### Top 15 Reels by Views",
            "",
            "| Published | Views | Reach | Likes | Comments | Shares | Saved | Avg Watch (s) | Skip Rate | Caption | Link |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |",
        ])
        for r in top_reels:
            date_short = str(r["timestamp"])[:10]
            avg_s = (
                f"{float(r['ig_reels_avg_watch_time_ms']) / 1000:.1f}"
                if r["ig_reels_avg_watch_time_ms"] not in ("", None)
                else "-"
            )
            skip = r["reels_skip_rate"] if r["reels_skip_rate"] not in ("", None) else "-"
            cap = (r["caption"] or "").replace("|", " ")[:48]
            lines.append(
                f"| {date_short} | {r['views'] or '-'} | {r['reach'] or '-'} | "
                f"{r['like_count'] or 0} | {r['comments_count'] or 0} | {r['shares'] or '-'} | {r['saved'] or '-'} | "
                f"{avg_s} | {skip} | {cap} | [Open]({r['permalink']}) |"
            )
        lines.append("")

    if warnings:
        lines.append("### API Warnings (safe skips)")
        lines.append("")
        for w in warnings[:10]:
            lines.append(f"- `{w}`")
        lines.append("")

    with open(summary_file, "a", encoding="utf-8") as f:
        f.write("\n".join(lines))


def main() -> int:
    if not IG_USER_ID or not IG_ACCESS_TOKEN:
        print("ERROR: IG_USER_ID and IG_ACCESS_TOKEN environment variables are required.", file=sys.stderr)
        return 1

    STATS_DIR.mkdir(parents=True, exist_ok=True)
    now_utc = dt.datetime.now(dt.timezone.utc)
    snapshot_date = now_utc.strftime("%Y-%m-%d")
    warnings: list[str] = []

    # 1. Profile
    profile = api_get(
        IG_USER_ID,
        {
            "fields": (
                "id,username,name,biography,website,followers_count,"
                "follows_count,media_count,profile_picture_url"
            )
        },
    )
    profile["snapshot_at_utc"] = now_utc.isoformat()
    write_json(STATS_DIR / "profile_latest.json", profile)

    # 2. Publishing quota
    quota: dict[str, Any] = {}
    try:
        q_resp = api_get(f"{IG_USER_ID}/content_publishing_limit", {"fields": "quota_usage,config"})
        quota = (q_resp.get("data") or [{}])[0]
    except Exception as exc:
        warnings.append(f"content_publishing_limit: {exc}")
    quota["snapshot_at_utc"] = now_utc.isoformat()
    write_json(STATS_DIR / "publishing_quota.json", quota)

    # 3. Account-level daily insights (last 7 days window)
    since_ts = int((now_utc - dt.timedelta(days=7)).timestamp())
    until_ts = int(now_utc.timestamp())
    _, daily_vals = probe_supported_metrics(
        IG_USER_ID,
        ACCOUNT_DAILY_METRICS,
        extra_params={"period": "day", "metric_type": "total_value", "since": since_ts, "until": until_ts},
        warnings=warnings,
        label="account",
    )
    account_insights: dict[str, Any] = {
        "snapshot_at_utc": now_utc.isoformat(),
        "period_days": 7,
        "daily_total_value": daily_vals,
        "online_followers": {},
    }
    try:
        of_resp = api_get(f"{IG_USER_ID}/insights", {"metric": "online_followers", "period": "lifetime"})
        data = of_resp.get("data") or []
        if data:
            account_insights["online_followers"] = data[0].get("values", [])
    except Exception as exc:
        warnings.append(f"account [online_followers]: {exc}")
    write_json(STATS_DIR / "account_insights_latest.json", account_insights)

    # 4. Demographics (requires >= 100 followers on Meta API)
    demographics: dict[str, Any] = {
        "snapshot_at_utc": now_utc.isoformat(),
        "follower_demographics": {},
        "engaged_audience_demographics": {},
    }
    for bd in DEMOGRAPHIC_BREAKDOWNS:
        for metric_key in ("follower_demographics", "engaged_audience_demographics"):
            try:
                params = {
                    "metric": metric_key,
                    "period": "lifetime",
                    "timeframe": "this_month",
                    "metric_type": "total_value",
                    "breakdown": bd,
                }
                d_resp = api_get(f"{IG_USER_ID}/insights", params)
                if d_resp.get("data"):
                    demographics[metric_key][bd] = d_resp["data"][0].get("total_value", {})
            except Exception as exc:
                if len(warnings) < 25:
                    warnings.append(f"demographics [{metric_key}/{bd}]: {exc}")
    write_json(STATS_DIR / "demographics_latest.json", demographics)

    # 5. All media + probe supported metrics once per product type, then fetch in parallel
    media_items = fetch_all_media()
    supported_reel_metrics: list[str] | None = None
    supported_feed_metrics: list[str] | None = None
    insights_by_id: dict[str, dict[str, Any]] = {}

    for item in media_items:
        product = item.get("media_product_type") or item.get("media_type") or ""
        if product == "REELS" and supported_reel_metrics is None:
            supported_reel_metrics, vals = probe_supported_metrics(
                item["id"], REEL_INSIGHT_CANDIDATES, warnings=warnings, label="reel_probe"
            )
            insights_by_id[item["id"]] = vals
        elif product != "REELS" and supported_feed_metrics is None:
            supported_feed_metrics, vals = probe_supported_metrics(
                item["id"], FEED_INSIGHT_CANDIDATES, warnings=warnings, label="feed_probe"
            )
            insights_by_id[item["id"]] = vals
        if supported_reel_metrics is not None and supported_feed_metrics is not None:
            break

    remaining = [item for item in media_items if item["id"] not in insights_by_id]
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        future_map = {}
        for item in remaining:
            product = item.get("media_product_type") or item.get("media_type") or ""
            metrics = (supported_reel_metrics or []) if product == "REELS" else (supported_feed_metrics or [])
            future_map[pool.submit(fetch_media_insights_fast, item["id"], metrics)] = item["id"]
        for fut in concurrent.futures.as_completed(future_map):
            insights_by_id[future_map[fut]] = fut.result()

    media_rows: list[dict[str, Any]] = []
    for item in media_items:
        product = item.get("media_product_type") or item.get("media_type") or ""
        ins = insights_by_id.get(item["id"]) or {}
        media_rows.append(
            {
                "snapshot_date_utc": snapshot_date,
                "id": item.get("id", ""),
                "timestamp": item.get("timestamp", ""),
                "media_product_type": product,
                "media_type": item.get("media_type", ""),
                "like_count": item.get("like_count", 0),
                "comments_count": item.get("comments_count", 0),
                "views": ins.get("views", ""),
                "reach": ins.get("reach", ""),
                "saved": ins.get("saved", ""),
                "shares": ins.get("shares", ""),
                "total_interactions": ins.get("total_interactions", ""),
                "ig_reels_avg_watch_time_ms": ins.get("ig_reels_avg_watch_time", ""),
                "ig_reels_video_view_total_time_ms": ins.get("ig_reels_video_view_total_time", ""),
                "reels_skip_rate": ins.get("reels_skip_rate", ""),
                "viewers": ins.get("viewers", ""),
                "total_views": ins.get("total_views", ""),
                "follows": ins.get("follows", ""),
                "profile_visits": ins.get("profile_visits", ""),
                "permalink": item.get("permalink", ""),
                "caption": (item.get("caption") or "").replace("\n", " ")[:300],
            }
        )

    media_csv = STATS_DIR / "media_latest.csv"
    with media_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MEDIA_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(media_rows)

    # 6. Append-only daily history row (idempotent per UTC date)
    quota_cfg = quota.get("config") or {}
    history_row = {
        "snapshot_date_utc": snapshot_date,
        "username": profile.get("username", ""),
        "followers_count": profile.get("followers_count", 0),
        "follows_count": profile.get("follows_count", 0),
        "media_count": profile.get("media_count", 0),
        "quota_usage": quota.get("quota_usage", ""),
        "quota_total": quota_cfg.get("quota_total", ""),
        "sum_media_views": sum(to_int(r["views"]) for r in media_rows),
        "sum_media_reach": sum(to_int(r["reach"]) for r in media_rows),
        "sum_media_likes": sum(to_int(r["like_count"]) for r in media_rows),
        "sum_media_comments": sum(to_int(r["comments_count"]) for r in media_rows),
        "sum_media_shares": sum(to_int(r["shares"]) for r in media_rows),
        "sum_media_saved": sum(to_int(r["saved"]) for r in media_rows),
    }
    append_daily_history(history_row)

    # 7. Rich GitHub Actions Summary
    write_summary(profile, quota, account_insights, demographics, media_rows, warnings, snapshot_date)
    print(
        f"Synced profile + {len(media_rows)} media items into {STATS_DIR}/ "
        f"(reel_metrics={supported_reel_metrics}, warnings={len(warnings)})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```
