#!/usr/bin/env python3
"""Pull the USAspending Award Data Archive into S3 (raw / bronze layer).

For each (award type, fiscal year):
  1. ask USAspending's file-listing API for the current "Full" zip URL (rate-limited, with backoff)
  2. download the zip to local disk (resumable) and verify size + CRCs
  3. upload the untouched zip to   s3://<bucket>/raw/zips/<type>/<file>.zip
  4. stream every CSV inside through gzip into
                                    s3://<bucket>/raw/csv/<type>/fy=<YYYY>/<member>.csv.gz
     (nothing unzipped touches disk; line counts are captured on the way)
  5. write a manifest record to    s3://<bucket>/_ingest/manifest/<type>_FY<YYYY>.json

Re-running is safe: any (type, year) whose manifest says "done" is skipped.

Runs on Amazon Linux 2023 (Python 3.9+, standard library only). Needs on PATH:
curl, unzip, pigz, aws (AWS CLI v2), bash.

Example:
  python3 ingest.py --bucket fedspend --types contracts --years 2007-2026
"""
import argparse
import datetime as dt
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed

LIST_API = "https://api.usaspending.gov/api/v2/bulk_download/list_monthly_files/"
USER_AGENT = "fedspend-class-project/1.0 (bulk archive ingest; low request rate)"
API_MIN_INTERVAL_S = 3.0          # at most one listing call every 3 seconds
BACKOFF_S = [10, 20, 40, 80, 160]  # waits between retries of a failed listing call

DOWNLOAD_DOMAIN = "usaspending.gov"
_SAFE_ZIP_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._()-]*\.zip")

_api_lock = threading.Lock()
_last_api_call = [0.0]
_print_lock = threading.Lock()


def log(msg):
    stamp = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    with _print_lock:
        print(f"[{stamp}Z] {msg}", flush=True)


def run(cmd, **kw):
    """Run a command; raise with its stderr on failure."""
    res = subprocess.run(cmd, capture_output=True, text=True, **kw)
    if res.returncode != 0:
        shown = cmd if isinstance(cmd, str) else " ".join(cmd)
        raise RuntimeError(f"command failed ({res.returncode}): {shown}\n{res.stderr.strip()[-2000:]}")
    return res.stdout


# ---------------------------------------------------------------- USAspending API
def check_download(file_name, url):
    """Refuse a listed file unless it is a plain .zip name served over https from usaspending.gov.

    The name becomes a local path and an S3 key and the link is fetched, so neither is trusted blindly.
    """
    if not _SAFE_ZIP_NAME.fullmatch(file_name or ""):
        raise ValueError(f"unexpected file name from USAspending: {file_name!r}")
    parts = urllib.parse.urlsplit(url or "")
    host = (parts.hostname or "").lower()
    if parts.scheme != "https" or not (host == DOWNLOAD_DOMAIN or host.endswith("." + DOWNLOAD_DOMAIN)):
        raise ValueError(f"unexpected download link from USAspending: {url!r}")


def list_full_file(award_type, fy):
    """Return (file_name, url) of the 'Full' archive zip for one type/year, or None if none exists."""
    body = json.dumps({"agency": "all", "fiscal_year": fy, "type": award_type}).encode()
    for attempt in range(len(BACKOFF_S) + 1):
        with _api_lock:  # serialize API calls and space them out
            wait = API_MIN_INTERVAL_S - (time.time() - _last_api_call[0])
            if wait > 0:
                time.sleep(wait)
            try:
                req = urllib.request.Request(LIST_API, data=body, headers={
                    "Content-Type": "application/json", "User-Agent": USER_AGENT})
                with urllib.request.urlopen(req, timeout=60) as r:
                    files = json.load(r)["monthly_files"]
                _last_api_call[0] = time.time()
                full = [f for f in files if f.get("fiscal_year") == fy and "_Full_" in f["file_name"]]
                return (full[0]["file_name"], full[0]["url"]) if full else None
            except urllib.error.HTTPError as e:
                _last_api_call[0] = time.time()
                retry_after = e.headers.get("Retry-After") if e.headers else None
                delay = int(retry_after) if (retry_after or "").isdigit() else None
                err = f"HTTP {e.code}"
            except Exception as e:  # network error, timeout, bad JSON
                _last_api_call[0] = time.time()
                delay, err = None, repr(e)
        if attempt == len(BACKOFF_S):
            raise RuntimeError(f"listing API failed for {award_type} FY{fy} after retries: {err}")
        delay = delay or BACKOFF_S[attempt]
        log(f"listing API {award_type} FY{fy}: {err}; backing off {delay}s")
        time.sleep(delay)


def parse_content_length(headers_text, url=""):
    """Return the final Content-Length from curl's dumped headers (after any redirects)."""
    sizes = [int(line.split(":", 1)[1]) for line in headers_text.splitlines()
             if line.lower().startswith("content-length:")]
    if not sizes:
        raise RuntimeError(f"no Content-Length for {url}")
    return sizes[-1]


# ---------------------------------------------------------------- circuit breaker
# Stop starting new years after repeated failures, instead of hammering a server that is refusing us.
_breaker_lock = threading.Lock()
_breaker = {"consecutive_failures": 0, "open": False, "limit": 2}


def breaker_record(ok):
    with _breaker_lock:
        if ok:
            _breaker["consecutive_failures"] = 0
            return
        _breaker["consecutive_failures"] += 1
        if _breaker["consecutive_failures"] >= _breaker["limit"] and not _breaker["open"]:
            _breaker["open"] = True
            log(f"circuit breaker open after {_breaker['consecutive_failures']} failures in a row: "
                "not starting any more years this run")


def breaker_is_open():
    with _breaker_lock:
        return _breaker["open"]


# ---------------------------------------------------------------- S3 helpers
def s3_get_json(bucket, key):
    res = subprocess.run(["aws", "s3", "cp", f"s3://{bucket}/{key}", "-", "--only-show-errors"],
                         capture_output=True, text=True)
    if res.returncode != 0:
        return None
    try:
        return json.loads(res.stdout)
    except ValueError:
        return None


def s3_put_json(bucket, key, obj):
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(obj, f, indent=2)
        tmp = f.name
    try:
        run(["aws", "s3", "cp", tmp, f"s3://{bucket}/{key}", "--only-show-errors",
             "--content-type", "application/json"])
    finally:
        os.unlink(tmp)


# ---------------------------------------------------------------- one unit of work
def ingest_one(award_type, fy, args):
    """Process one type/year: skip if done, respect the circuit breaker, pause politely afterwards."""
    manifest_key = f"_ingest/manifest/{award_type}_FY{fy}.json"
    prior = s3_get_json(args.bucket, manifest_key)
    if prior and prior.get("status") == "done" and not args.force:
        log(f"{award_type} FY{fy}: already done, skipping")
        return prior
    if breaker_is_open():
        log(f"{award_type} FY{fy}: not started (circuit breaker open); a later run will pick it up")
        return {"type": award_type, "fy": fy, "status": "skipped", "reason": "circuit breaker open"}

    result = _ingest_unit(award_type, fy, args, manifest_key)
    if result["status"] in ("done", "failed"):
        breaker_record(result["status"] == "done")
        pause = getattr(args, "pause_seconds", 0) or 0
        if pause and not breaker_is_open():
            log(f"pausing {pause}s before the next download (rate-limit courtesy)")
            time.sleep(pause)
    return result


def _ingest_unit(award_type, fy, args, manifest_key):
    try:
        listed = list_full_file(award_type, fy)
    except Exception as e:  # API down for this year: record it and let the other years carry on
        record = {"type": award_type, "fy": fy, "status": "failed", "error": str(e)[-3000:],
                  "finished_utc": dt.datetime.utcnow().isoformat() + "Z"}
        s3_put_json(args.bucket, manifest_key, record)
        log(f"{award_type} FY{fy}: FAILED at listing: {e}")
        return record
    if listed is None:
        log(f"{award_type} FY{fy}: no Full archive file published, skipping")
        return {"type": award_type, "fy": fy, "status": "not_published"}
    file_name, url = listed
    started = time.time()
    record = {"type": award_type, "fy": fy, "file_name": file_name, "source_url": url,
              "started_utc": dt.datetime.utcnow().isoformat() + "Z", "status": "in_progress"}
    s3_put_json(args.bucket, manifest_key, record)

    local = os.path.join(args.workdir, os.path.basename(file_name))
    try:
        check_download(file_name, url)
        # 1. download in ONE request (headers captured with -D, no separate HEAD) and verify
        log(f"{award_type} FY{fy}: downloading {file_name}")
        headers_file = local + ".headers"
        t0 = time.time()
        if os.path.exists(local):
            os.unlink(local)
        run(["curl", "-fSL", "--proto", "=https", "--proto-redir", "=https",  # https only, redirects too
             "--retry", "3", "--retry-delay", "60", "--connect-timeout", "30", "-A", USER_AGENT,
             "-D", headers_file, "-o", local, url])
        with open(headers_file) as f:
            expected = parse_content_length(f.read(), url)
        os.unlink(headers_file)
        got = os.path.getsize(local)
        if got != expected:
            raise RuntimeError(f"size mismatch for {file_name}: got {got}, expected {expected}")
        dl_s = max(time.time() - t0, 0.001)
        run(["unzip", "-tqq", local])  # CRC check of every member
        log(f"{award_type} FY{fy}: downloaded and verified in {dl_s:.0f}s ({expected / dl_s / 1e6:.0f} MB/s)")

        # 2. upload the untouched zip
        zip_key = f"raw/zips/{award_type}/{file_name}"
        run(["aws", "s3", "cp", local, f"s3://{args.bucket}/{zip_key}", "--only-show-errors"])

        # 3. stream each CSV member -> pigz -> S3, counting lines on the way
        with zipfile.ZipFile(local) as z:
            members = [i for i in z.infolist() if i.filename.lower().endswith(".csv")]
        out_members = []
        for info in members:
            base = os.path.basename(info.filename)
            csv_key = f"raw/csv/{award_type}/fy={fy}/{base}.gz"
            count_file = os.path.join(args.workdir, f".{base}.lines")
            pipeline = (
                "set -o pipefail; "
                f"unzip -p {shlex.quote(local)} {shlex.quote(info.filename)} "
                f"| tee >(wc -l > {shlex.quote(count_file)}) "
                f"| pigz -{int(args.gzip_level)} -p {int(args.pigz_threads)} "
                f"| aws s3 cp - {shlex.quote(f's3://{args.bucket}/{csv_key}')} --only-show-errors "
                f"--expected-size {info.file_size} --content-type text/csv --content-encoding gzip"
            )
            t1 = time.time()
            run(["bash", "-c", pipeline])
            lines = None
            for _ in range(60):  # the tee'd `wc -l` can finish a moment after the pipeline
                if os.path.exists(count_file):
                    txt = open(count_file).read().strip()
                    if txt:
                        lines = int(txt)
                        break
                time.sleep(0.5)
            if lines is None:
                raise RuntimeError(f"line count missing for {base}")
            os.unlink(count_file)
            out_members.append({"name": info.filename, "uncompressed_bytes": info.file_size,
                                "lines": lines, "s3_key": csv_key})
            log(f"{award_type} FY{fy}: {base} -> {lines:,} lines, "
                f"{info.file_size / 1e9:.2f} GB in {time.time() - t1:.0f}s")

        record.update({
            "status": "done", "zip_key": zip_key, "zip_bytes": expected,
            "csv_files": len(out_members),
            "uncompressed_bytes": sum(m["uncompressed_bytes"] for m in out_members),
            "lines": sum(m["lines"] for m in out_members),
            "members": out_members,
            "finished_utc": dt.datetime.utcnow().isoformat() + "Z",
            "seconds": round(time.time() - started, 1),
        })
        s3_put_json(args.bucket, manifest_key, record)
        log(f"{award_type} FY{fy}: DONE {len(out_members)} csv files, {record['lines']:,} lines, "
            f"{record['seconds']:.0f}s total")
        return record
    except Exception as e:
        record.update({"status": "failed", "error": str(e)[-3000:],
                       "finished_utc": dt.datetime.utcnow().isoformat() + "Z"})
        s3_put_json(args.bucket, manifest_key, record)
        log(f"{award_type} FY{fy}: FAILED: {e}")
        return record
    finally:
        if os.path.exists(local) and not args.keep_local:
            os.unlink(local)


def parse_years(spec):
    years = []
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-")
            years.extend(range(int(a), int(b) + 1))
        else:
            years.append(int(part))
    return years


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bucket", required=True)
    p.add_argument("--types", default="contracts")
    p.add_argument("--years", default="2007-2026", help="e.g. 2024 or 2007-2026 or 2019,2020")
    p.add_argument("--workdir", default="/data/ingest")
    p.add_argument("--concurrency", type=int, default=2, help="zips processed at once (downloads in flight)")
    p.add_argument("--pigz-threads", type=int, default=max(1, (os.cpu_count() or 2) // 2))
    p.add_argument("--gzip-level", type=int, default=6)
    p.add_argument("--force", action="store_true", help="redo units already marked done")
    p.add_argument("--keep-local", action="store_true", help="keep downloaded zips on disk")
    p.add_argument("--pause-seconds", type=int, default=0, help="wait after each year (rate-limit courtesy)")
    p.add_argument("--max-consecutive-failures", type=int, default=2,
                   help="stop starting new years after this many failures in a row")
    args = p.parse_args()
    _breaker["limit"] = args.max_consecutive_failures

    os.makedirs(args.workdir, exist_ok=True)
    units = [(t, y) for t in args.types.split(",") for y in parse_years(args.years)]
    log(f"starting: {len(units)} units, concurrency={args.concurrency}, bucket={args.bucket}")

    results = []
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = {pool.submit(ingest_one, t, y, args): (t, y) for t, y in units}
        for fut in as_completed(futures):
            results.append(fut.result())

    done = [r for r in results if r.get("status") == "done"]
    failed = [r for r in results if r.get("status") == "failed"]
    log(f"finished: {len(done)} done, {len(failed)} failed, "
        f"{sum(1 for r in results if r.get('status') == 'not_published')} not published, "
        f"{sum(1 for r in results if r.get('status') == 'skipped')} skipped by circuit breaker")
    for r in failed:
        log(f"  FAILED {r['type']} FY{r['fy']}: {r.get('error', '')[:300]}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
