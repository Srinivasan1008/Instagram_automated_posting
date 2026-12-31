import csv
import json
import os
import random
import re
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload

IG_USER_ID = os.environ["IG_USER_ID"]
IG_ACCESS_TOKEN = os.environ["IG_ACCESS_TOKEN"]
YT_CLIENT_ID = os.environ["YT_CLIENT_ID"]
YT_CLIENT_SECRET = os.environ["YT_CLIENT_SECRET"]
YT_REFRESH_TOKEN = os.environ["YT_REFRESH_TOKEN"]

MAX_UPLOADS = int(os.environ.get("MAX_UPLOADS_PER_RUN", "1"))
UPLOAD_MODE = os.environ.get("YT_UPLOAD_MODE", "unlisted").strip().lower()
SORT_ORDER = os.environ.get("SORT_ORDER", "oldest").strip().lower()
ENABLE_THUMBNAILS = os.environ.get("ENABLE_THUMBNAILS", "false").strip().lower() == "true"

SLOT_HOURS_UTC = [4, 10, 16]
SLOT_MINUTES_UTC = 30

STATE_FILE = Path("stats/yt_uploaded_ids.json")
SKIPPED_FILE = Path("stats/yt_skipped.csv")
MEDIA_STATS_CSV = Path("stats/media_latest.csv")
LOCAL_REELS_DIR = Path("reels")
REELS_QUEUE_CSV = Path("reels_queue.csv")

RETRIABLE_STATUS_CODES = {500, 502, 503, 504}
FATAL_QUOTA_REASONS = {"quotaExceeded", "uploadLimitExceeded", "dailyLimitExceeded"}
MAX_RETRIES = 10


def load_state() -> dict:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {}


def save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


def append_skipped(reel: dict, reason: str) -> None:
    SKIPPED_FILE.parent.mkdir(parents=True, exist_ok=True)
    exists = SKIPPED_FILE.exists()
    existing_ids = set()
    if exists:
        with SKIPPED_FILE.open("r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                existing_ids.add(row.get("ig_id", ""))
    if reel["id"] in existing_ids:
        return

    with SKIPPED_FILE.open("a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["ig_id", "timestamp", "permalink", "reason", "caption_preview"],
        )
        if not exists:
            writer.writeheader()
        writer.writerow({
            "ig_id": reel["id"],
            "timestamp": reel.get("timestamp", ""),
            "permalink": reel.get("permalink", ""),
            "reason": reason,
            "caption_preview": (reel.get("caption") or "").replace("\n", " ")[:120],
        })


def load_views_map() -> dict[str, int]:
    views: dict[str, int] = {}
    if not MEDIA_STATS_CSV.exists():
        return views
    with MEDIA_STATS_CSV.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            ig_id = (row.get("id") or row.get("media_id") or "").strip()
            raw_views = (row.get("views") or row.get("plays") or row.get("view_count") or "0").strip()
            if ig_id:
                try:
                    views[ig_id] = int(float(raw_views))
                except ValueError:
                    views[ig_id] = 0
    return views


def load_local_mp4_index() -> dict[str, Path]:
    index: dict[str, Path] = {}
    if LOCAL_REELS_DIR.exists():
        for mp4 in LOCAL_REELS_DIR.rglob("*.mp4"):
            index[mp4.stem.lower()] = mp4
    return index


def find_local_mp4(reel: dict, mp4_index: dict[str, Path]) -> Path | None:
    ig_id = reel["id"].lower()
    if ig_id in mp4_index:
        return mp4_index[ig_id]
    for stem, path in mp4_index.items():
        if ig_id in stem:
            return path

    caption_head = ((reel.get("caption") or "").strip().splitlines() or [""])[0].strip().lower()
    if caption_head and REELS_QUEUE_CSV.exists():
        with REELS_QUEUE_CSV.open("r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                text = (row.get("Text") or "").strip().lower()
                pic_url = (row.get("Picture Url 1") or "").strip()
                if text and caption_head[:40] in text and pic_url:
                    stem = Path(urllib.parse.urlparse(pic_url).path).stem.lower()
                    if stem in mp4_index:
                        return mp4_index[stem]
    return None


def fetch_all_ig_reels() -> list[dict]:
    reels = []
    params = urllib.parse.urlencode({
        "fields": "id,caption,media_type,media_product_type,media_url,thumbnail_url,permalink,timestamp",
        "limit": 100,
        "access_token": IG_ACCESS_TOKEN,
    })
    url = f"https://graph.facebook.com/v22.0/{IG_USER_ID}/media?{params}"

    while url:
        with urllib.request.urlopen(url, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        for item in data.get("data", []):
            if item.get("media_product_type") == "REELS" or item.get("media_type") == "VIDEO":
                reels.append(item)
        url = data.get("paging", {}).get("next")

    if SORT_ORDER == "top_views":
        views_map = load_views_map()
        reels.sort(key=lambda r: views_map.get(r["id"], 0), reverse=True)
    else:
        reels.sort(key=lambda r: r.get("timestamp", ""), reverse=(SORT_ORDER == "newest"))
    return reels


def build_youtube_client():
    creds = Credentials(
        token=None,
        refresh_token=YT_REFRESH_TOKEN,
        token_uri="https://oauth2.googleapis.com/token",
        client_id=YT_CLIENT_ID,
        client_secret=YT_CLIENT_SECRET,
        scopes=[
            "https://www.googleapis.com/auth/youtube.upload",
            "https://www.googleapis.com/auth/youtube.readonly",
        ],
    )
    return build("youtube", "v3", credentials=creds)


def extract_title_and_tags(caption: str, ig_id: str) -> tuple[str, list[str]]:
    raw = (caption or "").strip()
    first_line = raw.splitlines()[0].strip() if raw else f"StickmanFacts {ig_id}"
    clean_title = re.sub(r"\s*#\S+", "", first_line).strip() or f"StickmanFacts {ig_id}"

    suffix = " #Shorts"
    if len(clean_title) + len(suffix) > 100:
        clean_title = clean_title[: 100 - len(suffix)].rstrip()
    title = f"{clean_title}{suffix}"

    found = re.findall(r"#([A-Za-z0-9_]+)", raw)
    tags: list[str] = []
    seen = set()
    total_len = 0
    for tag in found + ["Shorts", "StickmanFacts"]:
        key = tag.lower()
        if key in seen:
            continue
        if total_len + len(tag) + 1 > 480:
            break
        seen.add(key)
        tags.append(tag)
        total_len += len(tag) + 1

    return title, tags


def next_publish_slot(used_iso_slots: set[str], min_lead_minutes: int = 20) -> str:
    now = datetime.now(timezone.utc) + timedelta(minutes=min_lead_minutes)
    day = now.date()

    for day_offset in range(0, 400):
        current_date = day + timedelta(days=day_offset)
        for hour in SLOT_HOURS_UTC:
            candidate = datetime(
                current_date.year, current_date.month, current_date.day,
                hour, SLOT_MINUTES_UTC, 0, tzinfo=timezone.utc,
            )
            if candidate <= now:
                continue
            iso = candidate.strftime("%Y-%m-%dT%H:%M:%SZ")
            if iso not in used_iso_slots:
                used_iso_slots.add(iso)
                return iso

    raise RuntimeError("No available publishAt slot found within 400 days.")


def http_error_reason(err: HttpError) -> str:
    try:
        payload = json.loads(err.content.decode("utf-8"))
        errors = payload.get("error", {}).get("errors", [])
        if errors:
            return errors[0].get("reason", "")
    except Exception:
        pass
    return ""


def resumable_upload(request) -> dict:
    response = None
    retry = 0
    while response is None:
        try:
            status, response = request.next_chunk()
            if status:
                print(f"  Upload progress: {int(status.progress() * 100)}%")
        except HttpError as e:
            reason = http_error_reason(e)
            if reason in FATAL_QUOTA_REASONS:
                raise RuntimeError(f"FATAL_QUOTA: {reason}") from e
            if e.resp.status in RETRIABLE_STATUS_CODES and retry < MAX_RETRIES:
                retry += 1
                wait = (2 ** retry) + random.uniform(0, 1)
                print(f"  HTTP {e.resp.status} — retry {retry}/{MAX_RETRIES} in {wait:.1f}s")
                time.sleep(wait)
            else:
                raise
        except Exception as e:
            if retry < MAX_RETRIES:
                retry += 1
                wait = (2 ** retry) + random.uniform(0, 1)
                print(f"  Transient error ({e}) — retry {retry}/{MAX_RETRIES} in {wait:.1f}s")
                time.sleep(wait)
            else:
                raise
    return response


def wait_and_set_thumbnail(youtube, video_id: str, thumb_url: str, max_wait_s: int = 180) -> None:
    deadline = time.time() + max_wait_s
    while time.time() < deadline:
        info = youtube.videos().list(part="processingDetails", id=video_id).execute()
        items = info.get("items", [])
        proc_status = items[0].get("processingDetails", {}).get("processingStatus") if items else None
        if proc_status == "succeeded":
            break
        if proc_status == "failed":
            print(f"  Skipping thumbnail: video processing failed for {video_id}")
            return
        print(f"  Waiting for processing ({proc_status}) before setting thumbnail...")
        time.sleep(15)
    else:
        print(f"  Skipping thumbnail: timed out waiting for {video_id}")
        return

    with tempfile.NamedTemporaryFile(suffix=".jpg", delete=True) as tmp_thumb:
        urllib.request.urlretrieve(thumb_url, tmp_thumb.name)
        youtube.thumbnails().set(
            videoId=video_id,
            media_body=MediaFileUpload(tmp_thumb.name, mimetype="image/jpeg"),
        ).execute()
    print(f"  Custom thumbnail attached to {video_id}")


def upload_video_file(youtube, video_path: Path, reel: dict, publish_at: str | None) -> str:
    caption = (reel.get("caption") or "").strip()
    title, tags = extract_title_and_tags(caption, reel["id"])
    description = f"{caption}\n\n#Shorts #StickmanFacts".strip()

    status_block: dict = {"selfDeclaredMadeForKids": False}
    if UPLOAD_MODE == "scheduled" and publish_at:
        status_block["privacyStatus"] = "private"
        status_block["publishAt"] = publish_at
    else:
        status_block["privacyStatus"] = UPLOAD_MODE

    body = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": tags,
            "categoryId": "27",
        },
        "status": status_block,
    }

    media = MediaFileUpload(str(video_path), mimetype="video/mp4", chunksize=5 * 1024 * 1024, resumable=True)
    req = youtube.videos().insert(part="snippet,status", body=body, media_body=media)
    resp = resumable_upload(req)
    return resp["id"]


def main():
    state = load_state()
    used_slots = {v["publish_at"] for v in state.values() if v.get("publish_at")}
    mp4_index = load_local_mp4_index()
    reels = fetch_all_ig_reels()
    pending = [r for r in reels if r["id"] not in state]

    print(f"IG Reels found: {len(reels)} | Already uploaded: {len(state)} | Pending: {len(pending)}")
    if not pending:
        return

    youtube = build_youtube_client()
    uploaded = 0

    for reel in pending:
        if uploaded >= MAX_UPLOADS:
            break

        ig_id = reel["id"]
        local_mp4 = find_local_mp4(reel, mp4_index)
        media_url = reel.get("media_url")

        if not local_mp4 and not media_url:
            print(f"SKIP {ig_id}: no local MP4 and Meta omitted media_url (likely licensed audio)")
            append_skipped(reel, "missing_media_url_and_local_mp4")
            continue

        publish_at = next_publish_slot(used_slots) if UPLOAD_MODE == "scheduled" else None
        source = "repo_local_mp4" if local_mp4 else "ig_graph_media_url"
        print(f"Uploading {ig_id} via {source} | mode={UPLOAD_MODE} | publishAt={publish_at or 'immediate'}")

        try:
            if local_mp4:
                yt_id = upload_video_file(youtube, local_mp4, reel, publish_at)
            else:
                with tempfile.NamedTemporaryFile(suffix=".mp4", delete=True) as tmp:
                    urllib.request.urlretrieve(media_url, tmp.name)
                    yt_id = upload_video_file(youtube, Path(tmp.name), reel, publish_at)

            if ENABLE_THUMBNAILS and reel.get("thumbnail_url"):
                try:
                    wait_and_set_thumbnail(youtube, yt_id, reel["thumbnail_url"])
                except HttpError as te:
                    print(f"  Thumbnail error (non-fatal): {te}")

            state[ig_id] = {
                "youtube_id": yt_id,
                "ig_timestamp": reel.get("timestamp"),
                "source": source,
                "mode": UPLOAD_MODE,
                "publish_at": publish_at,
            }
            save_state(state)
            uploaded += 1
            print(f"SUCCESS -> https://youtube.com/shorts/{yt_id}")

        except RuntimeError as e:
            if "FATAL_QUOTA" in str(e):
                print(f"Stopping batch cleanly: {e}")
                break
            append_skipped(reel, str(e)[:120])
        except Exception as e:
            print(f"ERROR on {ig_id}: {e}")
            append_skipped(reel, str(e)[:120])

    print(f"Batch complete. Uploaded {uploaded} Short(s).")


if __name__ == "__main__":
    main()
