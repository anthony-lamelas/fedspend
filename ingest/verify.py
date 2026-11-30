#!/usr/bin/env python3
"""Check what landed in S3 against the ingest manifests and print a totals table.

Run from any machine with AWS CLI access to the bucket:
  python verify.py --bucket fedspend --profile <your-profile>
"""
import argparse
import json
import subprocess
import sys
from collections import defaultdict


def aws(args, profile, region):
    cmd = ["aws", *args, "--output", "json"]
    if profile:
        cmd += ["--profile", profile]
    if region:
        cmd += ["--region", region]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        sys.exit(res.stderr)
    return json.loads(res.stdout) if res.stdout.strip() else {}


def list_objects(bucket, prefix, profile, region):
    out, token = [], None
    while True:
        args = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix]
        if token:
            args += ["--continuation-token", token]
        page = aws(args, profile, region)
        out += page.get("Contents", [])
        token = page.get("NextContinuationToken")
        if not token:
            return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", required=True)
    p.add_argument("--profile")
    p.add_argument("--region", default="us-east-2")
    args = p.parse_args()

    objs = {o["Key"]: o["Size"] for o in list_objects(args.bucket, "", args.profile, args.region)}
    manifests = []
    for key in sorted(k for k in objs if k.startswith("_ingest/manifest/")):
        cmd = ["aws", "s3", "cp", f"s3://{args.bucket}/{key}", "-", "--region", args.region]
        if args.profile:
            cmd += ["--profile", args.profile]
        res = subprocess.run(cmd, capture_output=True, text=True)
        manifests.append(json.loads(res.stdout))

    problems = []
    totals = defaultdict(lambda: defaultdict(int))
    print(f"{'type':<11} {'FY':>4} {'status':<12} {'zip GB':>7} {'csv':>4} "
          f"{'unzipped GB':>11} {'lines':>12}  check")
    for m in sorted(manifests, key=lambda m: (m["type"], m["fy"])):
        check = "ok"
        if m["status"] == "done":
            if objs.get(m["zip_key"]) != m["zip_bytes"]:
                check = "ZIP MISSING/SIZE"
            missing = [x["s3_key"] for x in m["members"] if x["s3_key"] not in objs]
            if missing:
                check = f"{len(missing)} CSV MISSING"
            t = totals[m["type"]]
            t["files"] += 1
            t["zip"] += m["zip_bytes"]
            t["csv"] += m["csv_files"]
            t["unc"] += m["uncompressed_bytes"]
            t["lines"] += m["lines"]
            t["gz"] += sum(objs.get(x["s3_key"], 0) for x in m["members"])
        elif m["status"] != "not_published":
            check = m.get("error", "")[:60]
        if check != "ok":
            problems.append(f"{m['type']} FY{m['fy']}: {check}")
        print(f"{m['type']:<11} {m['fy']:>4} {m['status']:<12} {m.get('zip_bytes', 0) / 1e9:>7.2f} "
              f"{m.get('csv_files', 0):>4} {m.get('uncompressed_bytes', 0) / 1e9:>11.1f} "
              f"{m.get('lines', 0):>12,}  {check}")

    print()
    for t, v in totals.items():
        print(f"TOTAL {t:<11} zips={v['files']:>2}  zip={v['zip'] / 1e9:6.1f} GB  "
              f"csv files={v['csv']:>3}  unzipped={v['unc'] / 1e9:6.1f} GB  "
              f"stored csv.gz={v['gz'] / 1e9:5.1f} GB  lines={v['lines']:,}")
    ref = sorted(k for k in objs if k.startswith("reference/") and "/raw/" not in k)
    print(f"\nreference tables: {', '.join(ref) or 'none'}")
    stored = sum(objs.values())
    monthly = stored / 1e9 * 0.023
    print(f"bucket total: {len(objs):,} objects, {stored / 1e9:.1f} GB  "
          f"(~${monthly:.2f}/month at S3 Standard)")
    if problems:
        print("\nPROBLEMS:\n  " + "\n  ".join(problems))
        sys.exit(1)
    print("\nall manifests check out")


if __name__ == "__main__":
    main()
