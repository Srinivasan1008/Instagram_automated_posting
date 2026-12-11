#!/usr/bin/env python3
"""
Automated Instagram Reels Batch Publisher for @stickmansfacts
Reads reels_queue.csv, publishes any PENDING Reel whose scheduled IST time has arrived,
and updates Status to PUBLISHED so nothing is double-posted.
Zero external dependencies (Python 3 stdlib only).
"""

import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
QUEUE_FILE = os.environ.get("QUEUE_FILE", "reels_queue.csv")
API_HOST = os.environ.get("IG_API_HOST", "https://graph.instagram.com/v22.0")
MAX_PER_RUN = int(os.environ.get("MAX_PER_RUN", "5"))


def api_call(url, data=None, method="GET"):
    if data is not None:
        encoded = urllib.parse.urlencode(data).encode("utf-8")
        req = urllib.request.Request(url, data=encoded, method=method)
    else:
        req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {e.code} on {url}: {body}") from e


def publish_reel(ig_user_id, token, video_url, cover_url, caption):
    payload = {
        "media_type": "REELS",
        "video_url": video_url,
        "caption": caption,
        "share_to_feed": "true",
        "access_token": token,
    }
    if cover_url:
        payload["cover_url"] = cover_url

    container = api_call(f"{API_HOST}/{ig_user_id}/media", data=payload, method="POST")
    creation_id = container["id"]
    print(f"  Created Reel container: {creation_id}")

    # Poll until Meta finishes downloading & processing the video
    for attempt in range(30):
        time.sleep(10)
        status = api_call(
            f"{API_HOST}/{creation_id}?fields=status_code,status&access_token={token}"
        )
        code = status.get("status_code")
        print(f"  Poll {attempt + 1}/30: {code}")
        if code == "FINISHED":
            break
        if code in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Container processing failed: {status}")
    else:
        raise TimeoutError(f"Container {creation_id} did not finish within 5 minutes")

    published = api_call(
        f"{API_HOST}/{ig_user_id}/media_publish",
        data={"creation_id": creation_id, "access_token": token},
        method="POST",
    )
    print(f"  Published media ID: {published['id']}")
    return published["id"]


def main():
    dry_run = "--dry-run" in sys.argv
    ig_user_id = os.environ.get("IG_USER_ID", "").strip()
    token = os.environ.get("IG_ACCESS_TOKEN", "").strip()

    if not dry_run and (not ig_user_id or not token):
        raise SystemExit("Missing IG_USER_ID or IG_ACCESS_TOKEN environment variables.")

    if not os.path.exists(QUEUE_FILE):
        raise SystemExit(f"Queue file not found: {QUEUE_FILE}")

    with open(QUEUE_FILE, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames or [])
        rows = list(reader)

    if "Status" not in fieldnames:
        fieldnames.append("Status")

    now_ist = datetime.now(IST)
    print(f"Current IST: {now_ist.strftime('%Y-%m-%d %H:%M:%S')}")

    processed = 0
    changed = False

    for idx, row in enumerate(rows, start=1):
        status = (row.get("Status") or "PENDING").strip()
        if status.upper() not in ("", "PENDING"):
            continue

        date_str = (row.get("Date") or "").strip()
        time_str = (row.get("Time") or "00:00:00").strip()
        if len(time_str) == 5:
            time_str += ":00"

        sched_dt = datetime.strptime(f"{date_str} {time_str}", "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=IST
        )
        if now_ist < sched_dt:
            continue

        video_url = (row.get("Picture Url 1") or "").strip()
        cover_url = (row.get("Video Thumbnail Url") or "").strip()
        caption = (row.get("Text") or "").strip()

        print(f"[Row {idx}] Due ({date_str} {time_str} IST): {video_url.rsplit('/', 1)[-1]}")
        if dry_run:
            print(f"  DRY RUN | cover={cover_url.rsplit('/', 1)[-1]} | caption={caption[:60]}...")
            continue

        try:
            media_id = publish_reel(ig_user_id, token, video_url, cover_url, caption)
            row["Status"] = f"PUBLISHED:{media_id}"
            changed = True
            processed += 1
        except Exception as exc:
            print(f"  ERROR: {exc}")
            row["Status"] = f"ERROR:{str(exc)[:120]}"
            changed = True

        if processed >= MAX_PER_RUN:
            print(f"Reached MAX_PER_RUN={MAX_PER_RUN}; stopping this run.")
            break

        time.sleep(5)

    if changed and not dry_run:
        with open(QUEUE_FILE, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        print(f"Updated {QUEUE_FILE}")


if __name__ == "__main__":
    main()
