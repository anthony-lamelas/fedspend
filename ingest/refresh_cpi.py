#!/usr/bin/env python3
"""Add newly published CPI months to s3://<bucket>/reference/cpi/cpi_monthly.csv.

The monthly CPI (CPI-U, all items, seasonally adjusted) is published by the Bureau of Labor
Statistics (BLS) around the middle of each month. ingest/fetch_reference.py loaded the full history
once, from FRED (series CPIAUCSL). This job keeps it current:

  1. read the current file from S3
  2. download the series again: FRED first, then the BLS API (series CUSR0000SA0, the same numbers)
     when FRED cannot be reached (FRED times out for requests from AWS machines)
  3. merge: newly downloaded months win (BLS revises recent seasonally adjusted values each
     February), months the download did not cover are kept
  4. refuse to write if the result would lose a month, go back in time, or move a past value by
     more than 5% (a sign of a wrong series or a broken download)
  5. write the source response to reference/cpi/raw/ and the merged file, only if something changed

After it, run the silver job for reference tables (fedspend-silver --dataset reference); the nightly
gold run then rebuilds cpi_fy with the new months.

Runs as an AWS Glue Python shell job (Python 3.9: standard library + boto3) or on any machine with
AWS credentials. It writes only under reference/cpi/.

Examples:
  python3 ingest/refresh_cpi.py --bucket fedspend --dry-run    # fetch and compare, write nothing
  python3 ingest/refresh_cpi.py --bucket fedspend
"""
import argparse
import datetime as dt
import json
import sys
import time
import urllib.request

FRED_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=CPIAUCSL"
BLS_URL = "https://api.bls.gov/publicAPI/v1/timeseries/data/"
BLS_SERIES = "CUSR0000SA0"  # CPI-U, all items, U.S. city average, seasonally adjusted (= FRED CPIAUCSL)
BLS_YEARS = 3               # the keyless v1 API returns at most 10 years per request
CSV_KEY = "reference/cpi/cpi_monthly.csv"
RAW_PREFIX = "reference/cpi/raw/"
MAX_REVISION = 0.05         # a past month may move at most 5% (real revisions are far below 1%)
USER_AGENT = "fedspend-class-project/1.0 (monthly CPI refresh; one request a month)"


def log(msg):
    print(f"[cpi] {msg}", flush=True)


# ---------------------------------------------------------------- parsing (pure)
def month_key(year, month):
    return f"{int(year):04d}-{int(month):02d}-01"


def parse_csv(text):
    """{'YYYY-MM-01': value} from our file ('date,cpi') or FRED's ('observation_date,CPIAUCSL').

    Rows whose value is blank or '.' (FRED's mark for a missing month) are skipped.
    """
    lines = [ln.strip() for ln in text.strip().splitlines() if ln.strip()]
    if not lines or "," not in lines[0]:
        raise ValueError("not a two-column CSV")
    out = {}
    for ln in lines[1:]:
        date, _, value = ln.partition(",")
        value = value.strip()
        if value in ("", "."):
            continue
        y, m, _ = date.strip().split("-")
        out[month_key(y, m)] = float(value)
    return out


def parse_bls(payload):
    """{'YYYY-MM-01': value} from a BLS API JSON response.

    Skips the annual average (period M13) and months BLS marks as not available ('-').
    """
    if payload.get("status") != "REQUEST_SUCCEEDED":
        raise ValueError(f"BLS request failed: {payload.get('status')} {payload.get('message')}")
    out = {}
    for series in payload["Results"]["series"]:
        for row in series["data"]:
            period = row["period"]
            if not period.startswith("M") or period == "M13":
                continue
            try:
                value = float(row["value"])
            except ValueError:
                continue
            out[month_key(row["year"], period[1:])] = value
    return out


def merge(existing, fresh):
    merged = dict(existing)
    merged.update(fresh)
    return merged


def check(existing, merged, max_revision=MAX_REVISION):
    """Raise ValueError if the merged series looks wrong; return the list of new months."""
    lost = sorted(set(existing) - set(merged))
    if lost:
        raise ValueError(f"would drop months: {lost[:5]}")
    if existing and max(merged) < max(existing):
        raise ValueError("latest month would go back in time")
    bad = [k for k, v in merged.items() if not v > 0]
    if bad:
        raise ValueError(f"non-positive values: {bad[:5]}")
    moved = [k for k in existing if abs(merged[k] / existing[k] - 1) > max_revision]
    if moved:
        raise ValueError(f"past values moved more than {max_revision:.0%}: {moved[:5]}")
    return sorted(set(merged) - set(existing))


def to_csv(series):
    return "date,cpi\n" + "".join(f"{k},{series[k]!r}\n" for k in sorted(series))


def bls_request(end_year, years=BLS_YEARS):
    return {"seriesid": [BLS_SERIES], "startyear": str(end_year - years + 1), "endyear": str(end_year)}


# ---------------------------------------------------------------- network
def http(url, body=None, timeout=60, attempts=3, wait_s=10):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"User-Agent": USER_AGENT}
    if data is not None:
        headers["Content-Type"] = "application/json"
    last = None
    for attempt in range(attempts):
        if attempt:
            time.sleep(wait_s * attempt)
        try:
            req = urllib.request.Request(url, data=data, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # timeout, HTTP error, DNS: retry, then give up
            last = e
            log(f"{url.split('/')[2]}: {e} (try {attempt + 1} of {attempts})")
    raise RuntimeError(f"could not reach {url}: {last}")


def fetch(today, get=http):
    """(source name, raw bytes, {month: value}); FRED first, BLS if FRED fails."""
    try:
        raw = get(FRED_URL, timeout=30, attempts=2)
        return "fred", raw, parse_csv(raw.decode("utf-8"))
    except Exception as e:
        log(f"FRED failed ({e}); trying BLS")
    raw = get(BLS_URL, body=bls_request(today.year))
    return "bls", raw, parse_bls(json.loads(raw))


class S3:
    def __init__(self, bucket):
        import boto3  # only when really running
        self.bucket, self.client = bucket, boto3.client("s3")

    def get_text(self, key):
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read().decode("utf-8")

    def put(self, key, data, content_type):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)
        log(f"wrote s3://{self.bucket}/{key}")


def run(store, today, dry_run=False, get=http):
    existing = parse_csv(store.get_text(CSV_KEY))
    source, raw, fresh = fetch(today, get=get)
    log(f"{source}: {len(fresh)} months, latest {max(fresh)}; current file latest {max(existing)}")
    merged = merge(existing, fresh)
    new_months = check(existing, merged)
    revised = sorted(k for k in existing if merged[k] != existing[k])
    log(f"new months: {new_months or 'none'}; revised: {len(revised)}")
    if not new_months and not revised:
        log("no change; nothing written")
        return {"source": source, "new_months": [], "revised": 0, "written": False}
    if dry_run:
        log("dry run; nothing written")
        return {"source": source, "new_months": new_months, "revised": len(revised), "written": False}
    stamp = today.isoformat()
    if source == "fred":
        store.put(f"{RAW_PREFIX}CPIAUCSL.csv", raw, "text/csv")
    else:
        store.put(f"{RAW_PREFIX}bls_{BLS_SERIES}_{stamp}.json", raw, "application/json")
    store.put(CSV_KEY, to_csv(merged).encode("utf-8"), "text/csv")
    return {"source": source, "new_months": new_months, "revised": len(revised), "written": True}


def parse_args(argv):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bucket", required=True)
    p.add_argument("--dry-run", action="store_true", help="fetch and compare, write nothing")
    args, _ = p.parse_known_args(argv)  # Glue adds its own arguments
    return args


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    result = run(S3(args.bucket), dt.datetime.now(dt.timezone.utc).date(), dry_run=args.dry_run)
    log(json.dumps(result))


if __name__ == "__main__":
    main()
