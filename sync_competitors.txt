#!/usr/bin/env python3
"""
$0 Competitor Intelligence Collector for @stickmansfacts via Meta Graph API
`business_discovery` endpoint (reuses existing IG_USER_ID & IG_ACCESS_TOKEN).

Tracks 39 curated public Business/Creator accounts across 10 strategic lenses:
- Global 3D & Animated Facts
- India & Tamil Nadu History, Heritage & Infotainment
- Gender-Balanced, Craft, Food Science & Diaspora Bridges

Outputs:
- stats/competitors_summary.csv  (account-level benchmarks & cadence)
- stats/competitors_posts.csv    (recent Reels/posts with opening hooks & virality ratios)
- stats/competitors_raw.json     (full raw snapshot)

Uses Python standard library only. Safe within Meta's 200 calls/hr single-user quota.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

API_HOST = os.environ.get("IG_API_HOST", "https://graph.facebook.com/v22.0").rstrip("/")
IG_USER_ID = os.environ.get("IG_USER_ID", "").strip()
IG_ACCESS_TOKEN = os.environ.get("IG_ACCESS_TOKEN", "").strip()

STATS_DIR = Path("stats")
TIMEOUT_SEC = 25
POSTS_PER_COMPETITOR = 15
RATE_LIMIT_STOP_PCT = 85

# Curated 39-handle benchmark watchlist (easy to edit — keep <= 100 for 200 calls/hr safety)
COMPETITORS: list[tuple[str, str]] = [
    # Global 3D, Stickman & Visual Facts
    ("zackdfilms", "Global_3D_Facts"),
    ("kurzgesagt", "Global_2.5D_Vector"),
    ("naturalhabitatshorts", "Global_3D_Skits"),
    ("todayyearsold", "Global_Visual_Facts"),
    ("interestingengineering", "Global_Engineering"),
    ("howeverythingworks", "Global_Engineering"),
    ("brightside.official", "Global_2D_Facts"),
    ("voxdotcom", "Global_Maps_Explainer"),
    ("theinfographicsshow", "Global_2D_Stick_Facts"),
    ("veritasium_daily", "Global_Science_Facts"),
    ("cleoabram", "Global_Tech_Explainer"),
    ("johnny.harris", "Global_Maps_History"),
    ("mrballen", "Global_Mystery_Story"),
    ("history", "Global_History"),
    ("ancient_origins", "Global_History"),
    ("historyphotographed", "Global_History"),
    # India & Tamil Nadu History, Culture & Infotainment
    ("dhruvrathee", "India_Explainer"),
    ("rajshamani", "India_Clips_Series"),
    ("figuringout.co", "India_Clips_Series"),
    ("beerbiceps", "India_Culture_Podcast"),
    ("nitishrajpute", "India_Investigative"),
    ("thethinkschool", "India_CaseStudy"),
    ("madangowri", "Tamil_Infotainment"),
    ("xmadangowri", "Tamil_Infotainment"),
    ("abhiandniyu", "India_Culture_Civic"),
    ("irfansview.official", "Tamil_Food_Culture"),
    ("_masalalab", "India_Food_Science"),
    ("peppa_foodie", "Tamil_Food_Culture"),
    ("keerthi", "India_History"),
    ("praveenet", "India_Ancient_Tech"),
    ("tamilnadu", "Tamil_Heritage_Stats"),
    ("storiesbyparidhi", "India_Folklore"),
    ("pastuncoveredofficial", "India_Faceless_History"),
    # Gender-Balanced, Craft, Culinary & Diaspora Bridges
    ("ranveer.brar", "Culinary_Heritage"),
    ("masterchefshiprakhanna", "Female_Food_Culture"),
    ("aarti.ravi", "Tamil_Female_Heritage"),
    ("dolly.jain", "Craft_Silk_Heritage"),
    ("tiabhuva", "Diaspora_Tamil_Craft"),
    ("yuvarani_official_", "Tamil_Female_Edu"),
]

IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def api_get(path: str, params: dict[str, Any]) -> tuple[dict[str, Any], dict[str, str]]:
    query = dict(params)
    query["access_token"] = IG_ACCESS_TOKEN
    url = f"{API_HOST}/{path.lstrip('/')}?{urllib.parse.urlencode(query)}"
    req = urllib.request.Request(url, headers={"User-Agent": "StickmanFacts-CompetitorSync/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as resp:
            headers = {k.lower(): v for k, v in resp.headers.items()}
            return json.loads(resp.read().decode("utf-8")), headers
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {e.code}: {raw}") from e


def parse_usage_pct(headers: dict[str, str]) -> int:
    for h in ("x-app-usage", "x-business-use-case-usage"):
        val = headers.get(h)
        if not val:
            continue
        try:
            obj = json.loads(val)
            if isinstance(obj, dict) and "call_count" in obj:
                return int(obj.get("call_count", 0))
        except Exception:
            pass
    return 0


def first_line_hook(caption: str) -> str:
    if not caption:
        return ""
    clean = re.sub(r"\s+", " ", caption.strip())
    # Take first sentence or first 140 chars
    m = re.split(r"(?<=[.!?])\s+", clean, maxsplit=1)
    hook = m[0] if m and len(m[0]) >= 18 else clean[:140]
    return hook[:160]


def to_ist_dt(ts: str) -> dt.datetime | None:
    if not ts:
        return None
    try:
        return dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S%z").astimezone(IST)
    except Exception:
        return None


def fetch_competitor(username: str, include_view_count: bool) -> tuple[dict[str, Any], dict[str, str], bool]:
    media_fields = "id,caption,like_count,comments_count,timestamp,media_type,media_product_type,permalink"
    if include_view_count:
        media_fields += ",view_count"
    fields = (
        f"business_discovery.username({username})"
        f"{{username,name,followers_count,follows_count,media_count,biography,"
        f"media.limit({POSTS_PER_COMPETITOR}){{{media_fields}}}}}"
    )
    try:
        data, headers = api_get(IG_USER_ID, {"fields": fields})
        return data.get("business_discovery", {}), headers, include_view_count
    except RuntimeError as err:
        msg = str(err)
        if include_view_count and "view_count" in msg:
            # Automatically fall back without view_count on v22.0
            return fetch_competitor(username, include_view_count=False)
        raise


def main() -> int:
    if not IG_USER_ID or not IG_ACCESS_TOKEN:
        print("ERROR: IG_USER_ID and IG_ACCESS_TOKEN must be set.", file=sys.stderr)
        return 1

    STATS_DIR.mkdir(parents=True, exist_ok=True)
    snap_date = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")

    summary_rows: list[dict[str, Any]] = []
    post_rows: list[dict[str, Any]] = []
    raw_dump: dict[str, Any] = {"snapshot_date_utc": snap_date, "accounts": {}}

    include_view_count = True
    ok_count = 0
    err_count = 0

    for idx, (handle, lens_group) in enumerate(COMPETITORS, 1):
        try:
            bd, headers, include_view_count = fetch_competitor(handle, include_view_count)
            usage_pct = parse_usage_pct(headers)
            followers = int(bd.get("followers_count") or 0)
            media_count = int(bd.get("media_count") or 0)
            name = (bd.get("name") or "").replace("\n", " ").strip()
            bio = re.sub(r"\s+", " ", (bd.get("biography") or "").strip())[:240]
            media_list = (bd.get("media") or {}).get("data") or []

            likes_list: list[int] = []
            comm_list: list[int] = []
            ist_dts: list[dt.datetime] = []
            ist_hours: list[int] = []

            for m in media_list:
                lk = int(m.get("like_count") or 0)
                cm = int(m.get("comments_count") or 0)
                vc = m.get("view_count")
                ts = m.get("timestamp") or ""
                dt_ist = to_ist_dt(ts)
                if dt_ist:
                    ist_dts.append(dt_ist)
                    ist_hours.append(dt_ist.hour)
                likes_list.append(lk)
                comm_list.append(cm)

                likes_per_1k = round((lk / followers) * 1000, 2) if followers > 0 else 0.0
                post_rows.append({
                    "snapshot_date_utc": snap_date,
                    "username": handle,
                    "lens_group": lens_group,
                    "followers_count": followers,
                    "media_product_type": m.get("media_product_type") or m.get("media_type") or "",
                    "published_ist_hour": f"{dt_ist.hour:02d}:00 IST" if dt_ist else "",
                    "timestamp": ts,
                    "like_count": lk,
                    "comments_count": cm,
                    "view_count": vc if vc is not None else "",
                    "likes_per_1k_followers": likes_per_1k,
                    "hook_first_line": first_line_hook(m.get("caption") or ""),
                    "permalink": m.get("permalink") or "",
                })

            med_likes = round(statistics.median(likes_list), 1) if likes_list else 0
            max_likes = max(likes_list) if likes_list else 0
            med_comms = round(statistics.median(comm_list), 1) if comm_list else 0
            er_pct = round(((med_likes + med_comms) / followers) * 100, 3) if followers > 0 else 0.0

            posts_per_week = ""
            if len(ist_dts) >= 2:
                span_days = max((max(ist_dts) - min(ist_dts)).total_seconds() / 86400.0, 1.0)
                posts_per_week = round((len(ist_dts) - 1) / (span_days / 7.0), 1)

            peak_hr = f"{Counter(ist_hours).most_common(1)[0][0]:02d}:00 IST" if ist_hours else ""

            summary_rows.append({
                "snapshot_date_utc": snap_date,
                "username": handle,
                "lens_group": lens_group,
                "name": name,
                "followers_count": followers,
                "media_count": media_count,
                "posts_sampled": len(media_list),
                "median_likes": med_likes,
                "max_likes": max_likes,
                "median_comments": med_comms,
                "median_er_pct": er_pct,
                "est_posts_per_week": posts_per_week,
                "top_ist_hour": peak_hr,
                "biography": bio,
                "status": "OK",
            })
            raw_dump["accounts"][handle] = bd
            ok_count += 1
            print(f"[{idx:02d}/{len(COMPETITORS)}] OK @{handle}: {followers:,} followers, med_likes={med_likes}, ER={er_pct}% (usage={usage_pct}%)")

            if usage_pct >= RATE_LIMIT_STOP_PCT:
                print(f"Stopping early at {usage_pct}% hourly API usage to protect publishing quota.")
                break

            time.sleep(0.35)
        except Exception as e:
            err_count += 1
            err_short = str(e).replace("\n", " ")[:180]
            summary_rows.append({
                "snapshot_date_utc": snap_date,
                "username": handle,
                "lens_group": lens_group,
                "name": "",
                "followers_count": "",
                "media_count": "",
                "posts_sampled": 0,
                "median_likes": "",
                "max_likes": "",
                "median_comments": "",
                "median_er_pct": "",
                "est_posts_per_week": "",
                "top_ist_hour": "",
                "biography": "",
                "status": f"SKIP: {err_short}",
            })
            print(f"[{idx:02d}/{len(COMPETITORS)}] SKIP @{handle}: {err_short}")

    # Sort summary by followers desc (OK first), posts by likes_per_1k_followers desc
    summary_rows.sort(key=lambda r: (r["status"] != "OK", -(r["followers_count"] or 0)))
    post_rows.sort(key=lambda r: -(r["like_count"] or 0))

    summary_fields = [
        "snapshot_date_utc", "username", "lens_group", "name", "followers_count",
        "media_count", "posts_sampled", "median_likes", "max_likes", "median_comments",
        "median_er_pct", "est_posts_per_week", "top_ist_hour", "biography", "status",
    ]
    with (STATS_DIR / "competitors_summary.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=summary_fields)
        w.writeheader()
        w.writerows(summary_rows)

    post_fields = [
        "snapshot_date_utc", "username", "lens_group", "followers_count",
        "media_product_type", "published_ist_hour", "timestamp", "like_count",
        "comments_count", "view_count", "likes_per_1k_followers", "hook_first_line", "permalink",
    ]
    with (STATS_DIR / "competitors_posts.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=post_fields)
        w.writeheader()
        w.writerows(post_rows)

    (STATS_DIR / "competitors_raw.json").write_text(json.dumps(raw_dump, ensure_ascii=False, indent=2), encoding="utf-8")

    # Write rich GitHub Actions Job Summary
    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        ok_rows = [r for r in summary_rows if r["status"] == "OK"]
        top_er = sorted(ok_rows, key=lambda r: -(r["median_er_pct"] or 0))[:10]
        top_hooks = sorted(post_rows, key=lambda r: -(r["likes_per_1k_followers"] or 0))[:15]
        lines = [
            f"## Competitor Intelligence Sync ({snap_date} UTC)",
            f"- **Tracked OK:** `{ok_count}` / `{len(COMPETITORS)}` accounts (`{err_count}` skipped — personal/private/renamed)",
            f"- **Recent Posts Analyzed:** `{len(post_rows)}` posts (`view_count` supported: `{include_view_count}`)",
            "",
            "### Top 10 Accounts by Median Engagement Rate",
            "| Handle | Lens | Followers | Med Likes | Med Comments | Med ER % | Posts/Wk | Top IST Hr |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
        ]
        for r in top_er:
            lines.append(
                f"| @{r['username']} | {r['lens_group']} | {r['followers_count']:,} | {r['median_likes']} | {r['median_comments']} | {r['median_er_pct']}% | {r['est_posts_per_week']} | {r['top_ist_hour']} |"
            )
        lines += [
            "",
            "### Top 15 Breakout Hooks (Ranked by Likes per 1K Followers)",
            "| Handle | Likes | Comments | Likes/1K | IST Hr | Opening Hook |",
            "| --- | ---: | ---: | ---: | --- | --- |",
        ]
        for p in top_hooks:
            hk = p["hook_first_line"].replace("|", "/")[:95]
            lines.append(
                f"| @{p['username']} | {p['like_count']:,} | {p['comments_count']:,} | {p['likes_per_1k_followers']} | {p['published_ist_hour']} | [{hk}]({p['permalink']}) |"
            )
        with open(summary_file, "a", encoding="utf-8") as sf:
            sf.write("\n".join(lines) + "\n")

    print(f"Done: {ok_count} accounts OK, {err_count} skipped, {len(post_rows)} posts saved.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
