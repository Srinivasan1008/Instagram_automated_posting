```python
#!/usr/bin/env python3
"""
Full-spectrum parallel collector for @stickmansfacts Instagram analytics via
Meta Graph API (graph.facebook.com/v22.0).

Captures:
- Profile metadata (bio, followers, following, media count, website)
- 24h publishing quota
- Account-level insights (7-day & 28-day totals, daily time series,
  follower vs non-follower breakdowns, online_followers peak IST hours)
- Follower & engaged-audience demographics (age, city, country, gender)
- All Reels & Feed posts + per-media insights (views, reach, saved, shares,
  total_interactions, avg watch time, total watch time, 3s skip rate, viewers)
- Viewer comments text on every commented post (using instagram_manage_comments)
- Derived learning metrics (breakout multiple vs median, hook hold %, save %,
  share %, like %, total watch hours) + rich GitHub Actions summary.

Uses Python standard library only.
"""

from __future__ import annotations

import concurrent.futures
import csv
import datetime as dt
import json
import os
import re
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

# Metrics compatible with metric_type=total_value & period=day
ACCOUNT_TOTAL_VALUE_METRICS = [
    "views",
    "reach",
    "profile_views",
    "website_clicks",
    "accounts_engaged",
    "total_interactions",
    "likes",
    "comments",
    "shares",
    "saves",
    "replies",
    "follows_and_unfollows",
    "profile_links_taps",
    "active_follower_count",
]

# Metrics compatible with metric_type=time_series & period=day
ACCOUNT_TIME_SERIES_METRICS = [
    "follower_count",
    "reach",
    "views",
]

DEMOGRAPHIC_BREAKDOWNS = ["age", "city", "country", "gender"]

MEDIA_CSV_FIELDS = [
    "snapshot_date_utc",
    "id",
    "timestamp",
    "published_ist_hour",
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
    "avg_watch_sec",
    "ig_reels_video_view_total_time_ms",
    "total_watch_hours",
    "reels_skip_rate",
    "hook_hold_pct",
    "views_vs_median",
    "like_rate_pct",
    "share_rate_pct",
    "save_rate_pct",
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
    "median_reel_views",
    "sum_media_reach",
    "sum_media_likes",
    "sum_media_comments",
    "sum_media_shares",
    "sum_media_saved",
    "avg_reel_watch_sec",
    "avg_reel_skip_rate",
]

COMMENTS_CSV_FIELDS = [
    "snapshot_date_utc",
    "media_id",
    "media_timestamp",
    "media_permalink",
    "comment_id",
    "comment_timestamp",
    "username",
    "like_count",
    "text",
]


def is_permission_denied(msg: str) -> bool:
    """Matches exact Graph API error code 10 (without false-matching code 100)."""
    return bool(re.search(r"['\"]code['\"]\s*:\s*10\b", msg))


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
        tv = metric_obj["total_value"]
        if "value" in tv:
            return tv["value"]
        if "breakdowns" in tv:
            return tv["breakdowns"]
    values = metric_obj.get("values") or []
    if len(values) == 1:
        return values[0].get("value", "")
    if len(values) > 1:
        return values
    return ""


def probe_supported_metrics(
    node_id: str,
    candidates: list[str],
    extra_params: dict[str, Any] | None = None,
    warnings: list[str] | None = None,
    label: str = "",
) -> tuple[list[str], dict[str, Any]]:
    """Tries batch first; on failure probes each metric individually without breaking on code 100."""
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
                if warnings is not None and len(warnings) < 30:
                    warnings.append(f"{label or node_id} [{metric}]: {msg}")
                if is_permission_denied(msg):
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


def fetch_media_comments(media_item: dict[str, Any], snapshot_date: str) -> list[dict[str, Any]]:
    if to_int(media_item.get("comments_count")) <= 0:
        return []
    try:
        resp = api_get(
            f"{media_item['id']}/comments",
            {"fields": "id,text,timestamp,like_count,username", "limit": 50},
        )
        out = []
        for c in resp.get("data", []):
            out.append(
                {
                    "snapshot_date_utc": snapshot_date,
                    "media_id": media_item.get("id", ""),
                    "media_timestamp": media_item.get("timestamp", ""),
                    "media_permalink": media_item.get("permalink", ""),
                    "comment_id": c.get("id", ""),
                    "comment_timestamp": c.get("timestamp", ""),
                    "username": c.get("username", ""),
                    "like_count": c.get("like_count", 0),
                    "text": (c.get("text") or "").replace("\n", " "),
                }
            )
        return out
    except Exception:
        return []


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


def to_float(val: Any) -> float | None:
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def parse_ist_hour(ts_str: str) -> str:
    if not ts_str:
        return ""
    try:
        # Handle ISO timestamps like 2026-12-25T13:00:12+0000
        cleaned = ts_str.replace("+0000", "+00:00").replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(cleaned)
        ist = parsed.astimezone(dt.timezone(dt.timedelta(hours=5, minutes=30)))
        return f"{ist.hour:02d}:00 IST"
    except Exception:
        return ""


def parse_peak_online_hours_ist(online_values: list[dict[str, Any]]) -> list[tuple[str, int]]:
    """Meta returns online_followers keyed by Pacific hour (0..23) in latest day dict."""
    if not online_values:
        return []
    latest = online_values[-1].get("value")
    if not isinstance(latest, dict):
        return []
    # Aggregate Pacific hours -> IST (+13.5h during PST; approximate +13h label)
    ranked = sorted(
        [(int(k), to_int(v)) for k, v in latest.items() if str(k).isdigit()],
        key=lambda x: x[1],
        reverse=True,
    )[:6]
    out = []
    for pst_hour, count in ranked:
        ist_hour = (pst_hour + 13) % 24
        out.append((f"{ist_hour:02d}:30 IST (PST {pst_hour:02d}:00)", count))
    return out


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
        writer = csv.DictWriter(f, fieldnames=HISTORY_CSV_FIELDS, extrasaction="ignore")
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


def format_breakdown_summary(bd_list: Any) -> str:
    if not isinstance(bd_list, list) or not bd_list:
        return "-"
    results = bd_list[0].get("results") or []
    parts = []
    for r in results:
        dims = "/".join(r.get("dimension_values") or [])
        parts.append(f"{dims}: {to_int(r.get('value')):,}")
    return ", ".join(parts) if parts else "-"


def write_summary(
    profile: dict[str, Any],
    quota: dict[str, Any],
    account_insights: dict[str, Any],
    demographics: dict[str, Any],
    media_rows: list[dict[str, Any]],
    comments_rows: list[dict[str, Any]],
    warnings: list[str],
    snapshot_date: str,
) -> None:
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_file:
        return

    quota_cfg = quota.get("config") or {}
    reels = [r for r in media_rows if r["media_product_type"] == "REELS"]
    reel_views = [to_int(r["views"]) for r in reels if r["views"] not in ("", None)]
    watch_secs = [float(r["avg_watch_sec"]) for r in reels if r["avg_watch_sec"] not in ("", None)]
    skip_rates = [float(r["reels_skip_rate"]) for r in reels if r["reels_skip_rate"] not in ("", None)]

    total_views = sum(reel_views)
    median_views = int(statistics.median(reel_views)) if reel_views else 0
    avg_watch = round(statistics.mean(watch_secs), 1) if watch_secs else 0.0
    avg_skip = round(statistics.mean(skip_rates), 1) if skip_rates else 0.0
    total_reach = sum(to_int(r["reach"]) for r in reels)
    total_likes = sum(to_int(r["like_count"]) for r in reels)
    total_shares = sum(to_int(r["shares"]) for r in reels)
    total_saved = sum(to_int(r["saved"]) for r in reels)

    lines = [
        f"## Instagram Full Analytics — @{profile.get('username', IG_USER_ID)} ({snapshot_date} UTC)",
        "",
        f"**Name:** {profile.get('name', '-')} | **Bio:** {(profile.get('biography') or '-').replace(chr(10), ' ')}",
        "",
        "| Metric | Value |",
        "| :--- | :--- |",
        f"| Followers / Following | {profile.get('followers_count', 'n/a')} / {profile.get('follows_count', 'n/a')} |",
        f"| Posts / Reels | {profile.get('media_count', 'n/a')} ({len(reels)} Reels synced) |",
        f"| 24h Publishing Quota | {quota.get('quota_usage', 'n/a')} / {quota_cfg.get('quota_total', 'n/a')} |",
        f"| Total Reels Views | {total_views:,} (Median: {median_views:,}) |",
        f"| Total Reels Reach | {total_reach:,} |",
        f"| Avg Watch Time / Avg 3s Skip Rate | {avg_watch}s / {avg_skip}% |",
        f"| Total Likes / Shares / Saved | {total_likes:,} / {total_shares:,} / {total_saved:,} |",
        f"| Viewer Comments Captured | {len(comments_rows)} |",
        "",
    ]

    # 7-day & 28-day Account Insights
    d7 = account_insights.get("last_7_days_total_value") or {}
    d28 = account_insights.get("last_28_days_total_value") or {}
    all_keys = list(dict.fromkeys(list(d7.keys()) + list(d28.keys())))
    if all_keys:
        lines.extend([
            "### Account Insights (7-Day vs 28-Day)",
            "",
            "| Metric | Last 7 Days | Last 28 Days |",
            "| :--- | ---: | ---: |",
        ])
        for k in all_keys:
            v7 = d7.get(k, "-")
            v28 = d28.get(k, "-")
            if isinstance(v7, int):
                v7 = f"{v7:,}"
            if isinstance(v28, int):
                v28 = f"{v28:,}"
            lines.append(f"| {k} | {v7} | {v28} |")
        lines.append("")

    # Follower vs Non-Follower Breakdown
    ft = account_insights.get("follow_type_breakdown_28d") or {}
    if ft:
        lines.extend(["### Follower vs Non-Follower Split (28 Days)", "", "| Metric | Split |", "| :--- | :--- |"])
        for k, v in ft.items():
            lines.append(f"| {k} | {format_breakdown_summary(v)} |")
        lines.append("")

    # Peak Online Hours
    peak_hours = parse_peak_online_hours_ist(account_insights.get("online_followers") or [])
    if peak_hours:
        lines.extend(["### Peak Follower Online Hours", "", "| Time Window | Active Followers |", "| :--- | ---: |"])
        for label, cnt in peak_hours:
            lines.append(f"| {label} | {cnt} |")
        lines.append("")

    # Demographics (Followers + Engaged Audience)
    for key, title in (
        ("follower_demographics", "Follower Demographics (Top 5)"),
        ("engaged_audience_demographics", "Engaged Audience Demographics (Top 5)"),
    ):
        demo_group = demographics.get(key) or {}
        if demo_group:
            lines.extend([f"### {title}", "", "| Breakdown | Top Values |", "| :--- | :--- |"])
            for bd in DEMOGRAPHIC_BREAKDOWNS:
                if bd in demo_group:
                    lines.append(f"| {bd} | {top_demo_entries(demo_group[bd])} |")
            lines.append("")

    # Top 15 Reels by Views
    top_reels = sorted(reels, key=lambda r: (to_int(r["views"]), to_int(r["like_count"])), reverse=True)[:15]
    if top_reels:
        lines.extend([
            "### Top 15 Reels by Views",
            "",
            "| Date | Views | vs Med | Reach | Likes | Shares | Saved | Watch | Skip% | Caption | Link |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | :--- |",
        ])
        for r in top_reels:
            cap = (r["caption"] or "").replace("|", " ")[:44]
            lines.append(
                f"| {str(r['timestamp'])[:10]} | {r['views'] or '-'} | {r['views_vs_median'] or '-'}x | "
                f"{r['reach'] or '-'} | {r['like_count'] or 0} | {r['shares'] or '-'} | {r['saved'] or '-'} | "
                f"{r['avg_watch_sec'] or '-'}s | {r['reels_skip_rate'] or '-'} | {cap} | [Open]({r['permalink']}) |"
            )
        lines.append("")

    # Best 10 Hooks (lowest 3s skip rate among Reels with >= 500 views)
    hook_pool = [r for r in reels if to_int(r["views"]) >= 500 and to_float(r["reels_skip_rate"]) is not None]
    best_hooks = sorted(hook_pool, key=lambda r: float(r["reels_skip_rate"]))[:10]
    if best_hooks:
        lines.extend([
            "### Best 10 Hooks (Lowest 3s Skip Rate, >= 500 Views)",
            "",
            "| Date | Skip% | Hold% | Views | Watch | Saved | Caption | Link |",
            "| :--- | ---: | ---: | ---: | ---: | ---: | :--- | :--- |",
        ])
        for r in best_hooks:
            cap = (r["caption"] or "").replace("|", " ")[:50]
            lines.append(
                f"| {str(r['timestamp'])[:10]} | {r['reels_skip_rate']}% | {r['hook_hold_pct']}% | "
                f"{r['views']} | {r['avg_watch_sec']}s | {r['saved'] or '-'} | {cap} | [Open]({r['permalink']}) |"
            )
        lines.append("")

    # Bottom 10 Reels (weakest performers older than 3 days with views > 0)
    cutoff = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=3)).strftime("%Y-%m-%d")
    mature = [r for r in reels if str(r["timestamp"])[:10] <= cutoff and to_int(r["views"]) > 0]
    worst = sorted(mature, key=lambda r: to_int(r["views"]))[:10]
    if worst:
        lines.extend([
            "### Bottom 10 Mature Reels (Learning Opportunities)",
            "",
            "| Date | Views | Watch | Skip% | Likes | Caption | Link |",
            "| :--- | ---: | ---: | ---: | ---: | :--- | :--- |",
        ])
        for r in worst:
            cap = (r["caption"] or "").replace("|", " ")[:52]
            lines.append(
                f"| {str(r['timestamp'])[:10]} | {r['views']} | {r['avg_watch_sec'] or '-'}s | "
                f"{r['reels_skip_rate'] or '-'}% | {r['like_count'] or 0} | {cap} | [Open]({r['permalink']}) |"
            )
        lines.append("")

    if comments_rows:
        lines.extend(["### Recent Viewer Comments", "", "| Date | User | Comment | Link |", "| :--- | :--- | :--- | :--- |"])
        for c in sorted(comments_rows, key=lambda x: x["comment_timestamp"], reverse=True)[:15]:
            txt = (c["text"] or "").replace("|", " ")[:80]
            lines.append(
                f"| {str(c['comment_timestamp'])[:10]} | @{c['username']} | {txt} | [Post]({c['media_permalink']}) |"
            )
        lines.append("")

    if warnings:
        lines.append("### API Warnings (safe skips)")
        lines.append("")
        for w in warnings[:12]:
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

    # 3. Account-level insights (7d & 28d total_value + 28d daily time_series + follow_type splits + online_followers)
    until_ts = int(now_utc.timestamp())
    since_7d = int((now_utc - dt.timedelta(days=7)).timestamp())
    since_28d = int((now_utc - dt.timedelta(days=28)).timestamp())

    supported_tv, vals_7d = probe_supported_metrics(
        IG_USER_ID,
        ACCOUNT_TOTAL_VALUE_METRICS,
        extra_params={"period": "day", "metric_type": "total_value", "since": since_7d, "until": until_ts},
        warnings=warnings,
        label="account_7d",
    )
    _, vals_28d = probe_supported_metrics(
        IG_USER_ID,
        supported_tv or ACCOUNT_TOTAL_VALUE_METRICS,
        extra_params={"period": "day", "metric_type": "total_value", "since": since_28d, "until": until_ts},
        warnings=warnings,
        label="account_28d",
    )
    _, ts_28d = probe_supported_metrics(
        IG_USER_ID,
        ACCOUNT_TIME_SERIES_METRICS,
        extra_params={"period": "day", "metric_type": "time_series", "since": since_28d, "until": until_ts},
        warnings=warnings,
        label="account_ts",
    )

    follow_type_28d: dict[str, Any] = {}
    for metric_key in ("views", "reach", "follows_and_unfollows"):
        try:
            ft_resp = api_get(
                f"{IG_USER_ID}/insights",
                {
                    "metric": metric_key,
                    "period": "day",
                    "metric_type": "total_value",
                    "breakdown": "follow_type",
                    "since": since_28d,
                    "until": until_ts,
                },
            )
            if ft_resp.get("data"):
                follow_type_28d[metric_key] = parse_insight_value(ft_resp["data"][0])
        except Exception as exc:
            if len(warnings) < 30:
                warnings.append(f"follow_type [{metric_key}]: {exc}")

    online_followers: list[dict[str, Any]] = []
    try:
        of_resp = api_get(f"{IG_USER_ID}/insights", {"metric": "online_followers", "period": "lifetime"})
        data = of_resp.get("data") or []
        if data:
            online_followers = data[0].get("values", [])
    except Exception as exc:
        warnings.append(f"account [online_followers]: {exc}")

    account_insights = {
        "snapshot_at_utc": now_utc.isoformat(),
        "last_7_days_total_value": vals_7d,
        "last_28_days_total_value": vals_28d,
        "last_28_days_time_series": ts_28d,
        "follow_type_breakdown_28d": follow_type_28d,
        "online_followers": online_followers,
    }
    write_json(STATS_DIR / "account_insights_latest.json", account_insights)

    # 4. Demographics (followers + engaged audience)
    demographics: dict[str, Any] = {
        "snapshot_at_utc": now_utc.isoformat(),
        "follower_demographics": {},
        "engaged_audience_demographics": {},
    }
    for bd in DEMOGRAPHIC_BREAKDOWNS:
        for metric_key in ("follower_demographics", "engaged_audience_demographics"):
            try:
                d_resp = api_get(
                    f"{IG_USER_ID}/insights",
                    {
                        "metric": metric_key,
                        "period": "lifetime",
                        "timeframe": "this_month",
                        "metric_type": "total_value",
                        "breakdown": bd,
                    },
                )
                if d_resp.get("data"):
                    demographics[metric_key][bd] = d_resp["data"][0].get("total_value", {})
            except Exception as exc:
                if len(warnings) < 30:
                    warnings.append(f"demographics [{metric_key}/{bd}]: {exc}")
    write_json(STATS_DIR / "demographics_latest.json", demographics)

    # 5. All media + probe once + parallel insights & comments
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
    comments_rows: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        ins_futures = {}
        for item in remaining:
            product = item.get("media_product_type") or item.get("media_type") or ""
            metrics = (supported_reel_metrics or []) if product == "REELS" else (supported_feed_metrics or [])
            ins_futures[pool.submit(fetch_media_insights_fast, item["id"], metrics)] = item["id"]

        comment_futures = [
            pool.submit(fetch_media_comments, item, snapshot_date)
            for item in media_items
            if to_int(item.get("comments_count")) > 0
        ]

        for fut in concurrent.futures.as_completed(ins_futures):
            insights_by_id[ins_futures[fut]] = fut.result()
        for fut in concurrent.futures.as_completed(comment_futures):
            comments_rows.extend(fut.result())

    # Compute median Reel views for breakout multiple
    reel_view_nums = [
        to_int((insights_by_id.get(i["id"]) or {}).get("views"))
        for i in media_items
        if (i.get("media_product_type") or i.get("media_type")) == "REELS"
        and to_int((insights_by_id.get(i["id"]) or {}).get("views")) > 0
    ]
    median_reel_views = statistics.median(reel_view_nums) if reel_view_nums else 0

    media_rows: list[dict[str, Any]] = []
    for item in media_items:
        product = item.get("media_product_type") or item.get("media_type") or ""
        ins = insights_by_id.get(item["id"]) or {}
        views = to_int(ins.get("views"))
        likes = to_int(item.get("like_count"))
        shares = to_int(ins.get("shares"))
        saved = to_int(ins.get("saved"))
        avg_ms = to_float(ins.get("ig_reels_avg_watch_time"))
        tot_ms = to_float(ins.get("ig_reels_video_view_total_time"))
        skip = to_float(ins.get("reels_skip_rate"))

        media_rows.append(
            {
                "snapshot_date_utc": snapshot_date,
                "id": item.get("id", ""),
                "timestamp": item.get("timestamp", ""),
                "published_ist_hour": parse_ist_hour(item.get("timestamp", "")),
                "media_product_type": product,
                "media_type": item.get("media_type", ""),
                "like_count": likes,
                "comments_count": to_int(item.get("comments_count")),
                "views": ins.get("views", ""),
                "reach": ins.get("reach", ""),
                "saved": ins.get("saved", ""),
                "shares": ins.get("shares", ""),
                "total_interactions": ins.get("total_interactions", ""),
                "ig_reels_avg_watch_time_ms": ins.get("ig_reels_avg_watch_time", ""),
                "avg_watch_sec": round(avg_ms / 1000.0, 2) if avg_ms is not None else "",
                "ig_reels_video_view_total_time_ms": ins.get("ig_reels_video_view_total_time", ""),
                "total_watch_hours": round(tot_ms / 3_600_000.0, 2) if tot_ms is not None else "",
                "reels_skip_rate": round(skip, 1) if skip is not None else "",
                "hook_hold_pct": round(100.0 - skip, 1) if skip is not None else "",
                "views_vs_median": round(views / median_reel_views, 2) if (views > 0 and median_reel_views > 0) else "",
                "like_rate_pct": round((likes / views) * 100.0, 2) if views > 0 else "",
                "share_rate_pct": round((shares / views) * 100.0, 2) if views > 0 else "",
                "save_rate_pct": round((saved / views) * 100.0, 2) if views > 0 else "",
                "viewers": ins.get("viewers", ""),
                "total_views": ins.get("total_views", ""),
                "follows": ins.get("follows", ""),
                "profile_visits": ins.get("profile_visits", ""),
                "permalink": item.get("permalink", ""),
                "caption": (item.get("caption") or "").replace("\n", " ")[:300],
            }
        )

    with (STATS_DIR / "media_latest.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MEDIA_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(media_rows)

    with (STATS_DIR / "comments_latest.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COMMENTS_CSV_FIELDS)
        writer.writeheader()
        writer.writerows(comments_rows)

    # 6. Append-only daily history row
    quota_cfg = quota.get("config") or {}
    watch_secs = [float(r["avg_watch_sec"]) for r in media_rows if r["avg_watch_sec"] != ""]
    skip_rates = [float(r["reels_skip_rate"]) for r in media_rows if r["reels_skip_rate"] != ""]
    history_row = {
        "snapshot_date_utc": snapshot_date,
        "username": profile.get("username", ""),
        "followers_count": profile.get("followers_count", 0),
        "follows_count": profile.get("follows_count", 0),
        "media_count": profile.get("media_count", 0),
        "quota_usage": quota.get("quota_usage", ""),
        "quota_total": quota_cfg.get("quota_total", ""),
        "sum_media_views": sum(to_int(r["views"]) for r in media_rows),
        "median_reel_views": int(median_reel_views),
        "sum_media_reach": sum(to_int(r["reach"]) for r in media_rows),
        "sum_media_likes": sum(to_int(r["like_count"]) for r in media_rows),
        "sum_media_comments": sum(to_int(r["comments_count"]) for r in media_rows),
        "sum_media_shares": sum(to_int(r["shares"]) for r in media_rows),
        "sum_media_saved": sum(to_int(r["saved"]) for r in media_rows),
        "avg_reel_watch_sec": round(statistics.mean(watch_secs), 2) if watch_secs else "",
        "avg_reel_skip_rate": round(statistics.mean(skip_rates), 2) if skip_rates else "",
    }
    append_daily_history(history_row)

    # 7. Rich GitHub Actions Summary
    write_summary(profile, quota, account_insights, demographics, media_rows, comments_rows, warnings, snapshot_date)
    print(
        f"Synced profile + {len(media_rows)} media + {len(comments_rows)} comments "
        f"(account_tv={supported_tv}, reel_metrics={supported_reel_metrics}, warnings={len(warnings)})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```
