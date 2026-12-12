#!/usr/bin/env python3
"""Pull the contract transactions USAspending changed since the last run into S3 (raw / bronze layer).

USAspending reloads its database every night, but the Award Data Archive that ingest/ pulls is
rebuilt only once a month. This job fills the gap. It asks USAspending's bulk download API for every
prime contract transaction whose `last_modified_date` falls in a date window, waits for the file to
be generated, and lands the CSV next to the archive files:

  s3://<bucket>/raw/changes/contracts/load_date=YYYY-MM-DD/<member>.csv.gz   what Spark reads
  s3://<bucket>/_live/manifest/contracts_<load_date>.json                    window, rows, files
  s3://<bucket>/_live/state.json                                             last day loaded

Window: from (last day loaded - lookback + 1) to yesterday (UTC). USAspending keeps filling in
recent days for a while (the newest day is nearly empty at first), so each run pulls the last
`--lookback-days` days again. The silver step keeps only the newest version of each transaction,
so the overlap is harmless. A long gap is caught up over several runs, at most `--max-days` each.
The last day loaded never passes the newest `last_modified_date` actually received: when USAspending
falls behind (its refresh paused 4-8 Dec 2026), the days it has not published yet stay in the next
window instead of slipping out of the lookback.

Runs as an AWS Glue Python shell job (Python 3.9: standard library + boto3) or on any machine with
AWS credentials. It writes only under raw/changes/ and _live/.

Examples:
  python3 live/fetch_changes.py --bucket fedspend --dry-run        # print the plan, change nothing
  python3 live/fetch_changes.py --bucket fedspend                  # nightly run
  python3 live/fetch_changes.py --bucket fedspend --since 2026-11-01   # backfill from a given day
"""
import argparse
import csv
import datetime as dt
import gzip
import io
import json
import os
import re
import shutil
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

API = "https://api.usaspending.gov/api/v2"
DOWNLOAD_DOMAIN = "usaspending.gov"
SAFE_ZIP_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._()-]*\.zip")
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
DOWNLOAD_API = API + "/bulk_download/awards/"
STATUS_API = API + "/download/status"
USER_AGENT = "fedspend-class-project/1.0 (nightly changes; low request rate)"
API_MIN_INTERVAL_S = 3.0           # at most one API call every 3 seconds
BACKOFF_S = [10, 20, 40, 80, 160]  # waits between retries of a failed call
POLL_S, MAX_POLL_S = 15, 120       # ask whether the file is ready every 15 s, slowing down to every 2 min
GENERATION_TIMEOUT_S = 2 * 3600    # 11 days of contract changes took 7 minutes to build (2026-12-06)

DATASET = "contracts"
STATE_KEY = "_live/state.json"
ARCHIVE_MANIFEST_KEY = "_ingest/manifest/contracts_FY2026.json"  # tells when the archive was built
CHANGES_PREFIX = "raw/changes/"

# Contract and IDV award type codes (USAspending lookups), plus "-1" (not specified). A zip can also hold
# an assistance CSV; only the contracts member is kept.
AWARD_TYPES = ["A", "B", "C", "D", "IDV_A", "IDV_B", "IDV_B_A", "IDV_B_B", "IDV_B_C", "IDV_C", "IDV_D",
               "IDV_E", "-1"]
MEMBER_MARKER = "_Contracts_PrimeTransactions_"
ALL_AGENCIES = [{"type": "awarding", "tier": "toptier", "name": "All"}]  # the API needs at least one

_last_api_call = [0.0]


def log(msg):
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{stamp}Z] {msg}", flush=True)


# ---------------------------------------------------------------- planning (pure)
def parse_date(text):
    return dt.datetime.strptime(text, "%Y-%m-%d").date()


def plan_window(today, loaded_through=None, since=None, lookback_days=7, max_days=31):
    """Return (start, end) dates to request, or None when there is nothing new.

    end is yesterday. start is `since` when given (first run or a manual backfill), otherwise the
    day after `loaded_through` minus `lookback_days` (days USAspending may still be filling in).
    Windows longer than `max_days` are cut short; the next run carries on from there.
    """
    if lookback_days < 0 or max_days < 1 or max_days <= lookback_days:
        raise ValueError("need lookback_days >= 0 and max_days > lookback_days")
    end = today - dt.timedelta(days=1)
    if since is not None:
        start = since
    elif loaded_through is not None:
        if loaded_through >= end:
            return None
        start = loaded_through + dt.timedelta(days=1 - lookback_days)
    else:
        raise ValueError("no state yet: pass --since (the day the archive files were built)")
    if start > end:
        return None
    return start, min(end, start + dt.timedelta(days=max_days - 1))


def next_mark(loaded_through, start, end, newest):
    """High-water mark after loading start..end, given `newest`, the day of the newest record received.

    The mark is the last day the data actually reaches: min(end, newest). It only changes when the
    window covers the current mark without a gap, so an old backfill never moves it. When USAspending
    is behind, the mark can step back to the newest day it has published, so those days are asked for
    again. A load with no rows (`newest` None) leaves the mark where it was.
    """
    if newest is None:
        return loaded_through if loaded_through is not None else start - dt.timedelta(days=1)
    reached = min(end, newest)
    if loaded_through is None:
        return reached
    if start <= loaded_through + dt.timedelta(days=1) and end >= loaded_through:
        return reached
    return loaded_through


def newest_modified_day(lines):
    """Day of the newest `last_modified_date` in a contracts CSV (iterable of text lines), or None if no rows.

    Uses the csv module, so quoted fields with line breaks are read as one record.
    """
    csv.field_size_limit(1 << 24)  # description fields can be long
    reader = csv.reader(lines)
    header = next(reader, None) or []
    if "last_modified_date" not in header:
        raise RuntimeError("contracts CSV has no last_modified_date column")
    col, newest = header.index("last_modified_date"), None
    for row in reader:
        value = row[col][:10] if len(row) > col else ""
        if DAY.fullmatch(value) and (newest is None or value > newest):
            newest = value
    return parse_date(newest) if newest else None


def archive_start(manifest):
    """The build date in the archive file name (…_Full_YYYYMMDD.zip), or None."""
    m = re.search(r"_Full_(\d{8})\.zip$", (manifest or {}).get("file_name", ""))
    return dt.datetime.strptime(m.group(1), "%Y%m%d").date() if m else None


def request_body(start, end):
    """Request for contract rows last modified on days start..end inclusive.

    The API's end_date is exclusive (tested 2026-12-06: 12-02..12-02 returned 0 rows, 12-02..12-03
    returned all 17,555 rows of 12-02), so it is sent as the day after `end`.
    """
    date_range = {"start_date": start.isoformat(), "end_date": (end + dt.timedelta(days=1)).isoformat()}
    return {"filters": {"prime_award_types": AWARD_TYPES, "date_type": "last_modified_date",
                        "date_range": date_range, "agencies": ALL_AGENCIES},
            "file_format": "csv"}


def changes_prefix(load_date):
    return f"{CHANGES_PREFIX}{DATASET}/load_date={load_date}/"


def pick_members(names):
    """Contract CSV members of the download zip (large results are split into _1, _2, …)."""
    return sorted(n for n in names if n.lower().endswith(".csv") and MEMBER_MARKER in os.path.basename(n))


def total_size(headers, already_have):
    """Full file size from a 206's Content-Range (…/total) or a 200's Content-Length; None if unknown."""
    content_range = headers.get("Content-Range") if headers else None
    if content_range and "/" in content_range and content_range.rsplit("/", 1)[1].isdigit():
        return int(content_range.rsplit("/", 1)[1])
    length = headers.get("Content-Length") if headers else None
    return already_have + int(length) if length and length.isdigit() else None


# ---------------------------------------------------------------- USAspending API
def api_call(url, body=None):
    """GET (body None) or POST JSON; at most one call per API_MIN_INTERVAL_S; back off on errors."""
    data = json.dumps(body).encode() if body is not None else None
    err = ""
    for attempt in range(len(BACKOFF_S) + 1):
        wait = API_MIN_INTERVAL_S - (time.time() - _last_api_call[0])
        if wait > 0:
            time.sleep(wait)
        delay = None
        try:
            req = urllib.request.Request(url, data=data, headers={
                "Content-Type": "application/json", "User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=120) as r:
                payload = json.load(r)
            _last_api_call[0] = time.time()
            return payload
        except urllib.error.HTTPError as e:
            _last_api_call[0] = time.time()
            if e.code in (400, 404, 422):  # a bad request won't fix itself by retrying
                detail = e.read().decode("utf-8", "replace")[:500] if e.fp else ""
                raise RuntimeError(f"USAspending rejected the request (HTTP {e.code}): {detail}") from e
            retry_after = e.headers.get("Retry-After") if e.headers else None
            delay = int(retry_after) if (retry_after or "").isdigit() else None
            err = f"HTTP {e.code}"
        except (urllib.error.URLError, OSError, ValueError) as e:  # network error, timeout, bad JSON
            _last_api_call[0] = time.time()
            err = repr(e)
        if attempt == len(BACKOFF_S):
            break
        delay = delay or BACKOFF_S[attempt]
        log(f"{url}: {err}; backing off {delay}s")
        time.sleep(delay)
    raise RuntimeError(f"USAspending API failed after retries: {url}: {err}")


def wait_for_file(file_name, poll_s=POLL_S, max_poll_s=MAX_POLL_S, timeout_s=GENERATION_TIMEOUT_S):
    """Poll the download status until USAspending has built the file; return the final status.

    The wait between polls doubles from `poll_s` up to `max_poll_s`, so a long build costs few calls.
    """
    deadline = time.time() + timeout_s
    url = f"{STATUS_API}?file_name={urllib.parse.quote(file_name)}"
    wait = poll_s
    while True:
        status = api_call(url)
        state = status.get("status")
        if state == "finished":
            return status
        if wait >= max_poll_s:  # once polls are slow, say where things stand each time
            log(f"{file_name}: still {state} after {float(status.get('seconds_elapsed') or 0):.0f}s")
        if state == "failed":
            raise RuntimeError(f"USAspending could not build {file_name}: {status.get('message')}")
        if time.time() >= deadline:
            raise RuntimeError(f"{file_name} not ready after {timeout_s}s (last status {state!r})")
        time.sleep(wait)
        wait = min(wait * 2, max_poll_s)


def check_download(file_name, url):
    """Refuse a file unless it is a plain .zip name served over https from usaspending.gov.

    The name becomes a local path and the link is fetched, so neither is trusted blindly.
    """
    if not SAFE_ZIP_NAME.fullmatch(file_name or ""):
        raise ValueError(f"unexpected file name from USAspending: {file_name!r}")
    check_link(url)


def check_link(url):
    """Refuse a link unless it is https on usaspending.gov (or a subdomain)."""
    parts = urllib.parse.urlsplit(url or "")
    host = (parts.hostname or "").lower()
    if parts.scheme != "https" or not (host == DOWNLOAD_DOMAIN or host.endswith("." + DOWNLOAD_DOMAIN)):
        raise ValueError(f"unexpected download link from USAspending: {url!r}")


class UsaspendingRedirects(urllib.request.HTTPRedirectHandler):
    """Follow a redirect only to another https link on usaspending.gov (no downgrade, no other host)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        check_link(newurl)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_download_opener = urllib.request.build_opener(UsaspendingRedirects)


def download(url, dest, attempts=4):
    """Download to `dest`, resuming after a dropped connection; check the size and every member's CRC.

    A broken or wrong-sized file is deleted and downloaded again from the start.
    """
    for attempt in range(attempts):
        have = os.path.getsize(dest) if os.path.exists(dest) else 0
        headers = {"User-Agent": USER_AGENT}
        if have:
            headers["Range"] = f"bytes={have}-"
        try:
            req = urllib.request.Request(url, headers=headers)
            with _download_opener.open(req, timeout=300) as r:
                resumed = bool(have) and getattr(r, "status", 200) == 206
                expected = total_size(r.headers, have if resumed else 0)
                with open(dest, "ab" if resumed else "wb") as f:
                    shutil.copyfileobj(r, f, 1 << 20)
            got = os.path.getsize(dest)
            try:
                if expected is not None and got != expected:
                    raise RuntimeError(f"size mismatch: got {got}, expected {expected}")
                with zipfile.ZipFile(dest) as z:
                    bad = z.testzip()
                if bad:
                    raise RuntimeError(f"corrupt member {bad}")
            except (RuntimeError, zipfile.BadZipFile):
                os.unlink(dest)  # don't resume onto a broken file
                raise
            return got
        except (urllib.error.URLError, OSError, RuntimeError, zipfile.BadZipFile) as e:
            if attempt == attempts - 1:
                raise
            log(f"download {url} interrupted ({e!r}); retrying in {BACKOFF_S[attempt]}s")
            time.sleep(BACKOFF_S[attempt])


# ---------------------------------------------------------------- S3
class S3Store:
    """The few S3 operations this job needs (boto3 is imported only when the job really runs)."""

    def __init__(self, bucket, client=None):
        if client is None:
            import boto3
            client = boto3.client("s3")
        self.bucket, self.client = bucket, client

    def get_json(self, key):
        try:
            body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except Exception as e:  # botocore ClientError: only "not found" means "nothing there yet"
            code = getattr(e, "response", {}).get("Error", {}).get("Code")
            if code in ("NoSuchKey", "404"):
                return None
            raise
        return json.loads(body)

    def put_json(self, key, obj):
        self.client.put_object(Bucket=self.bucket, Key=key, ContentType="application/json",
                               Body=json.dumps(obj, indent=2, default=str).encode())

    def upload_file(self, path, key):
        self.client.upload_file(path, self.bucket, key,
                                ExtraArgs={"ContentType": "text/csv", "ContentEncoding": "gzip"})

    def delete_prefix(self, prefix):
        if not prefix.startswith(CHANGES_PREFIX):  # this job only ever replaces its own landing folders
            raise ValueError(f"refusing to delete outside {CHANGES_PREFIX}: {prefix}")
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        keys = [{"Key": o["Key"]} for page in pages for o in page.get("Contents", [])]
        for i in range(0, len(keys), 1000):
            self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": keys[i:i + 1000]})


# ---------------------------------------------------------------- one load
def land_zip(zip_path, load_date, store, workdir):
    """gzip each contracts CSV member and upload it; re-landing the same load date replaces it."""
    prefix = changes_prefix(load_date)
    store.delete_prefix(prefix)
    out = []
    with zipfile.ZipFile(zip_path) as z:
        for name in pick_members(z.namelist()):
            base = os.path.basename(name)
            gz_path = os.path.join(workdir, base + ".gz")
            with z.open(name) as src, gzip.open(gz_path, "wb", compresslevel=6) as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
            with z.open(name) as raw:
                newest = newest_modified_day(io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace",
                                                              newline=""))
            key = prefix + base + ".gz"
            store.upload_file(gz_path, key)
            out.append({"name": name, "uncompressed_bytes": z.getinfo(name).file_size,
                        "gzip_bytes": os.path.getsize(gz_path), "s3_key": key,
                        "newest_modified": newest.isoformat() if newest else None})
            os.unlink(gz_path)
    return out


def fetch(start, end, load_date, store, workdir):
    manifest_key = f"_live/manifest/{DATASET}_{load_date}.json"
    record = {"dataset": DATASET, "load_date": load_date, "window": [start.isoformat(), end.isoformat()],
              "status": "in_progress", "started_utc": dt.datetime.now(dt.timezone.utc).isoformat()}
    store.put_json(manifest_key, record)
    zip_path = None
    try:
        log(f"requesting contract transactions modified {start} to {end}")
        requested = api_call(DOWNLOAD_API, request_body(start, end))
        record["file_name"] = requested["file_name"]
        store.put_json(manifest_key, record)  # so a long wait can be checked from outside
        log(f"USAspending is building {requested['file_name']}")
        status = wait_for_file(requested["file_name"])
        rows = int(status.get("total_rows") or 0)
        log(f"{requested['file_name']} ready, {rows:,} rows")
        check_download(requested["file_name"], status.get("file_url"))
        zip_path = os.path.join(workdir, requested["file_name"])
        zip_bytes = download(status["file_url"], zip_path)
        members = land_zip(zip_path, load_date, store, workdir)
        if rows and not members:
            raise RuntimeError(f"{requested['file_name']} has {rows} rows but no contracts CSV")
        newest = max((m["newest_modified"] for m in members if m["newest_modified"]), default=None)
        record.update({"status": "landed", "file_name": requested["file_name"], "rows": rows,
                       "zip_bytes": zip_bytes, "members": members, "newest_modified": newest,
                       "finished_utc": dt.datetime.now(dt.timezone.utc).isoformat()})
        store.put_json(manifest_key, record)
        log(f"landed {len(members)} file(s) under {changes_prefix(load_date)}")
        return record
    except Exception as e:
        record.update({"status": "failed", "error": str(e)[-3000:],
                       "finished_utc": dt.datetime.now(dt.timezone.utc).isoformat()})
        store.put_json(manifest_key, record)
        raise
    finally:
        if zip_path and os.path.exists(zip_path):
            os.unlink(zip_path)


# ---------------------------------------------------------------- run
def run(args, store, today):
    state = store.get_json(STATE_KEY) or {}
    loaded = parse_date(state["loaded_through"]) if state.get("loaded_through") else None
    since = parse_date(args.since) if args.since else None
    if since is None and loaded is None:  # first run: start a little before the archive was built
        built = archive_start(store.get_json(ARCHIVE_MANIFEST_KEY))
        since = built - dt.timedelta(days=args.lookback_days) if built else None
    window = plan_window(today, loaded, since, args.lookback_days, args.max_days)
    if window is None:
        log(f"up to date (loaded through {loaded}); nothing to fetch")
        return {"status": "up_to_date", "state": state}
    start, end = window
    load_date = today.isoformat()
    log(f"window {start} to {end}, load_date {load_date}")
    if args.dry_run:
        print(json.dumps(request_body(start, end)))
        return {"status": "dry_run", "window": [start.isoformat(), end.isoformat()]}

    workdir = tempfile.mkdtemp(prefix="fedspend-live-")
    try:
        record = fetch(start, end, load_date, store, workdir)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    newest = parse_date(record["newest_modified"]) if record.get("newest_modified") else None
    mark = next_mark(loaded, start, end, newest)
    if newest is None or newest < end:
        log(f"USAspending data reaches only {newest} (window ends {end}); loaded through {mark}, "
            f"so the missing days are asked for again next run")
    state = {"loaded_through": mark.isoformat(), "last_window": [start.isoformat(), end.isoformat()],
             "newest_modified": record.get("newest_modified"),
             "last_load_date": load_date, "last_rows": record["rows"],
             "updated_utc": dt.datetime.now(dt.timezone.utc).isoformat()}
    store.put_json(STATE_KEY, state)
    return {"status": "landed", "record": record, "state": state}


def parse_args(argv):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bucket", default="fedspend")
    p.add_argument("--since", help="first day to pull, YYYY-MM-DD (default: day after the last run)")
    p.add_argument("--lookback-days", type=int, default=7, help="already-loaded days to pull again")
    p.add_argument("--max-days", type=int, default=31, help="longest window one run requests")
    p.add_argument("--dry-run", action="store_true", help="print the window and request only")
    # Glue passes its own arguments (--JOB_ID, --scriptLocation, …) too: ignore what we don't know.
    return p.parse_known_args(argv)[0]


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    store = S3Store(args.bucket)
    result = run(args, store, dt.datetime.now(dt.timezone.utc).date())
    log(f"finished: {result['status']}")


if __name__ == "__main__":
    main()
