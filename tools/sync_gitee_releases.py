#!/usr/bin/env python3
"""Sync new Gitee releases (and their APK assets) to GitHub automatically.

Designed for scheduled, unattended runs (GitHub Actions cron or local task scheduler).
Only the Python standard library is required. Re-running is safe: existing releases
and assets are skipped, so a failed run can simply be retried.

Token resolution (first non-empty wins):
    GITHUB_PAT, RELEASE_SYNC_TOKEN, GITHUB_TOKEN

Usage:
    python tools/sync_gitee_releases.py
    python tools/sync_gitee_releases.py --check-only
    python tools/sync_gitee_releases.py --include-extra-tags
"""

import argparse
import datetime
import json
import os
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

GITEE_RELEASES_API = "https://gitee.com/api/v5/repos/yangyachao-X/maidong-ktv/releases?per_page=100"
GITEE_TAGS_API = "https://gitee.com/api/v5/repos/yangyachao-X/maidong-ktv/tags?per_page=100"
EXTRA_TAG_NAMES = ("1.0", "1.2.0", "1.2.1")
GITHUB_API = "https://api.github.com/repos/52liulian/maidong-ktv"
GITHUB_UPLOAD_API = "https://uploads.github.com/repos/52liulian/maidong-ktv/releases"
APK_MAGIC = b"PK\x03\x04"

TOKEN = ""
LOG_FILE = None
CACHE_DIR = os.path.join(tempfile.gettempdir(), "maidong-ktv-apk-cache")


def log(message):
    line = f"[{datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {message}".replace(TOKEN, "***")
    print(line, flush=True)
    if LOG_FILE:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write(line + "\n")
            if os.path.getsize(LOG_FILE) > 1024 * 1024:
                with open(LOG_FILE, "r", encoding="utf-8") as f:
                    lines = f.readlines()
                with open(LOG_FILE, "w", encoding="utf-8") as f:
                    f.writelines(lines[-300:])
        except OSError as e:
            print(f"Warning: could not write log file: {e}", file=sys.stderr)


def resolve_token():
    for key in ("GITHUB_PAT", "RELEASE_SYNC_TOKEN", "GITHUB_TOKEN"):
        value = os.environ.get(key, "").strip()
        if value:
            return value
    return ""


def github_request(url, method="GET", payload=None, binary=None, content_type=None, retries=3):
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "maidong-ktv-release-sync",
        "Authorization": "Bearer " + TOKEN,
    }
    data = None
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    elif binary is not None:
        data = binary
        headers["Content-Type"] = content_type or "application/octet-stream"
        headers["Content-Length"] = str(len(binary))

    last_error = None
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                text = resp.read().decode("utf-8")
                return resp.status, json.loads(text) if text else {}
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="replace")
            err = RuntimeError(f"GitHub {method} {url} failed ({e.code}): {detail}")
            if e.code in (401, 403, 404, 422):
                raise err
            last_error = err
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last_error = RuntimeError(f"GitHub {method} {url} network error: {e}")
        if attempt < retries:
            time.sleep(2 ** attempt)
    raise last_error


def fetch_gitee_json(api_url, source_file=None, label="Gitee data"):
    if source_file:
        with open(source_file, encoding="utf-8") as f:
            return json.load(f)
    req = urllib.request.Request(api_url, headers={"User-Agent": "maidong-ktv-release-sync"})
    with urllib.request.urlopen(req, timeout=45) as resp:
        return json.load(resp)


def fetch_github_releases():
    releases = []
    page = 1
    while True:
        _, data = github_request(f"{GITHUB_API}/releases?per_page=100&page={page}")
        if not isinstance(data, list) or not data:
            break
        releases.extend(data)
        if len(data) < 100:
            break
        page += 1
    return releases


def build_items(gitee_releases, gitee_tags=None, include_extra_tags=False, only_tags=None):
    items = []
    if include_extra_tags and gitee_tags:
        release_tags = {r["tag_name"] for r in gitee_releases}
        tags_by_name = {t["name"]: t for t in gitee_tags}
        for tag in EXTRA_TAG_NAMES:
            if tag in release_tags or tag not in tags_by_name:
                continue
            message = (tags_by_name[tag].get("message") or "").replace("\r", "").strip()
            items.append({
                "tag_name": tag,
                "name": f"麦动 KTV {tag}",
                "body": message,
                "prerelease": False,
                "assets": [],
            })
    for r in gitee_releases:
        items.append(r)
    if only_tags:
        wanted = set(only_tags)
        items = [it for it in items if it["tag_name"] in wanted]
    return items


def apk_size(url):
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=45) as resp:
        value = resp.headers.get("Content-Length")
        return int(value) if value else None


def download_apk(url, expected_path, expected_size=None):
    if os.path.exists(expected_path):
        size = os.path.getsize(expected_path)
        if size > 0 and (expected_size is None or size == expected_size):
            with open(expected_path, "rb") as f:
                if f.read(4) == APK_MAGIC:
                    return expected_path
    tmp_path = expected_path + ".part"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=240) as resp, open(tmp_path, "wb") as out:
        while True:
            chunk = resp.read(1024 * 1024)
            if not chunk:
                break
            out.write(chunk)
    size = os.path.getsize(tmp_path)
    with open(tmp_path, "rb") as f:
        magic = f.read(4)
    if magic != APK_MAGIC:
        os.remove(tmp_path)
        raise RuntimeError(f"Downloaded file is not a valid APK/ZIP: {url}")
    if expected_size and size != expected_size:
        os.remove(tmp_path)
        raise RuntimeError(f"APK size mismatch for {url}: got {size}, expected {expected_size}")
    os.replace(tmp_path, expected_path)
    return expected_path


def main():
    global TOKEN, LOG_FILE
    parser = argparse.ArgumentParser(description="Sync new Gitee releases to GitHub.")
    parser.add_argument("--source-file", default=None, help="Local Gitee releases JSON cache")
    parser.add_argument("--tags-file", default=None, help="Local Gitee tags JSON cache (with --include-extra-tags)")
    parser.add_argument("--include-extra-tags", action="store_true", help="Also create releases for 1.0, 1.2.0, 1.2.1")
    parser.add_argument("--only-tags", default=None, help="Comma-separated tag names to sync only")
    parser.add_argument("--check-only", action="store_true", help="Show pending work without writing anything")
    parser.add_argument("--log-file", default=None, help="Log file path (default: sync.log when running locally)")
    args = parser.parse_args()

    TOKEN = resolve_token()
    if not TOKEN:
        print("ERROR: no GitHub token found. Set GITHUB_PAT, RELEASE_SYNC_TOKEN or GITHUB_TOKEN.", file=sys.stderr)
        sys.exit(2)

    if args.log_file:
        LOG_FILE = args.log_file
    elif not os.environ.get("GITHUB_ACTIONS"):
        LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sync.log")

    gitee_releases = fetch_gitee_json(GITEE_RELEASES_API, args.source_file, "Gitee releases")
    gitee_tags = None
    if args.include_extra_tags:
        gitee_tags = fetch_gitee_json(GITEE_TAGS_API, args.tags_file, "Gitee tags")
    only_tags = [t.strip() for t in args.only_tags.split(",")] if args.only_tags else None
    items = build_items(gitee_releases, gitee_tags, args.include_extra_tags, only_tags)

    existing = fetch_github_releases()
    by_tag = {r["tag_name"]: r for r in existing}
    latest_gitee_tag = gitee_releases[-1]["tag_name"] if gitee_releases else None

    pending_releases = [it for it in items if it["tag_name"] not in by_tag]
    pending_assets = []
    for it in items:
        gh = by_tag.get(it["tag_name"])
        if not gh:
            continue
        have = {a["name"] for a in gh.get("assets", [])}
        for asset in it.get("assets", []):
            if asset["name"].endswith(".apk") and asset["name"] not in have:
                pending_assets.append((it["tag_name"], gh["id"], asset))

    if not pending_releases and not pending_assets:
        log(f"No new releases to sync. Checked {len(items)} Gitee releases against {len(existing)} GitHub releases.")
        return

    log(f"Pending: {len(pending_releases)} new release(s), {len(pending_assets)} APK asset(s).")
    for it in pending_releases:
        log(f"  + release {it['tag_name']} - {it.get('name') or it['tag_name']}")
    for tag, _, asset in pending_assets:
        log(f"  + asset {tag}/{asset['name']}")

    if args.check_only:
        return

    os.makedirs(CACHE_DIR, exist_ok=True)
    created = 0
    uploaded = 0
    try:
        for it in pending_releases:
            tag = it["tag_name"]
            body = (it.get("body") or "").replace("\r\n", "\n")
            payload = {
                "tag_name": tag,
                "name": it.get("name") or tag,
                "body": body,
                "draft": False,
                "prerelease": bool(it.get("prerelease")),
                "make_latest": "true" if tag == latest_gitee_tag else "false",
            }
            _, gh = github_request(GITHUB_API + "/releases", method="POST", payload=payload)
            by_tag[tag] = gh
            created += 1
            log(f"[CREATED] {tag} - {gh.get('name')} (release {gh['id']})")

        for tag, release_id, asset in pending_assets:
            name = asset["name"]
            expected_size = apk_size(asset["browser_download_url"])
            local_path = os.path.join(CACHE_DIR, f"{tag}__{name}")
            download_apk(asset["browser_download_url"], local_path, expected_size)
            with open(local_path, "rb") as f:
                binary = f.read()
            url = f"{GITHUB_UPLOAD_API}/{release_id}/assets?name={urllib.parse.quote(name)}"
            _, result = github_request(
                url,
                method="POST",
                binary=binary,
                content_type="application/vnd.android.package-archive",
            )
            uploaded += 1
            log(f"[ASSET] {tag}/{name} -> {result.get('browser_download_url')}")
    finally:
        if os.path.isdir(CACHE_DIR):
            shutil.rmtree(CACHE_DIR, ignore_errors=True)

    log(f"DONE. Created {created} release(s), uploaded {uploaded} APK asset(s).")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log(f"ERROR: {exc}")
        sys.exit(1)
