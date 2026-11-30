#!/usr/bin/env python3
"""Fetch small reference tables into s3://<bucket>/reference/.

For each table: store the untouched source file(s) under reference/<name>/raw/,
then write one tidy CSV that Spark / Athena can read directly.

  cpi                  FRED CPIAUCSL (CPI-U, all items, monthly, seasonally adjusted)
  population           Census state population estimates 2000-2025 (three vintages)
  naics                Census NAICS code lists, 2007 / 2012 / 2017 / 2022 editions
  assistance_listings  SAM.gov Assistance Listings (formerly CFDA) public extract

Needs: pandas, openpyxl (xlsx), xlrd (xls), and the AWS CLI on PATH.
Example:  python3 fetch_reference.py --bucket fedspend
"""
import argparse
import io
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.request

import pandas as pd

USER_AGENT = "fedspend-class-project/1.0 (reference tables; low request rate)"

SOURCES = {
    "cpi": [("CPIAUCSL.csv", "https://fred.stlouisfed.org/graph/fredgraph.csv?id=CPIAUCSL")],
    "population": [
        ("st-est00int-alldata.csv", "https://www2.census.gov/programs-surveys/popest/datasets/2000-2010/intercensal/state/st-est00int-alldata.csv"),
        ("nst-est2019-alldata.csv", "https://www2.census.gov/programs-surveys/popest/datasets/2010-2019/national/totals/nst-est2019-alldata.csv"),
        ("NST-EST2025-ALLDATA.csv", "https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/state/totals/NST-EST2025-ALLDATA.csv"),
    ],
    "naics": [
        ("naics07.xls", "https://www.census.gov/naics/reference_files_tools/2007/naics07.xls"),
        ("2-digit_2012_Codes.xls", "https://www.census.gov/naics/2012NAICS/2-digit_2012_Codes.xls"),
        ("2-6_digit_2017_Codes.xlsx", "https://www.census.gov/naics/2017NAICS/2-6%20digit_2017_Codes.xlsx"),
        ("2-6_digit_2022_Codes.xlsx", "https://www.census.gov/naics/2022NAICS/2-6%20digit_2022_Codes.xlsx"),
    ],
    "assistance_listings": [
        ("AssistanceListings_DataGov_PUBLIC_CURRENT.csv",
         "https://sam.gov/api/prod/fileextractservices/v1/api/download/Assistance%20Listings/datagov/AssistanceListings_DataGov_PUBLIC_CURRENT.csv?privacy=Public"),
    ],
}

FIPS_TO_USPS = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT", "10": "DE",
    "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN", "19": "IA",
    "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD", "25": "MA", "26": "MI", "27": "MN",
    "28": "MS", "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH", "34": "NJ", "35": "NM",
    "36": "NY", "37": "NC", "38": "ND", "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA",
    "54": "WV", "55": "WI", "56": "WY", "72": "PR",
}


def log(msg):
    print(f"[reference] {msg}", flush=True)


def download(url):
    for attempt, wait in enumerate([0, 10, 30, 60]):
        time.sleep(wait)
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=180) as r:
                return r.read()
        except Exception as e:
            log(f"download failed ({e}); retry {attempt + 1}")
    raise RuntimeError(f"could not download {url}")


LOCAL_DIR = None  # set by --local-dir: write files there instead of S3 (for testing)


def s3_put_bytes(bucket, key, data):
    if LOCAL_DIR:
        path = os.path.join(LOCAL_DIR, key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
        return
    with tempfile.NamedTemporaryFile(delete=False) as f:
        f.write(data)
        tmp = f.name
    try:
        subprocess.run(["aws", "s3", "cp", tmp, f"s3://{bucket}/{key}", "--only-show-errors"], check=True)
    finally:
        os.unlink(tmp)


def s3_put_csv(bucket, key, df):
    s3_put_bytes(bucket, key, df.to_csv(index=False).encode("utf-8"))
    log(f"wrote s3://{bucket}/{key} ({len(df):,} rows)")


# ---------------------------------------------------------------- tidy builders
def tidy_cpi(raw):
    df = pd.read_csv(io.BytesIO(raw["CPIAUCSL.csv"]))
    df.columns = ["date", "cpi"]
    df["cpi"] = pd.to_numeric(df["cpi"], errors="coerce")
    return df.dropna()


def _pop_wide_to_long(df, years, vintage):
    df = df.copy()
    df["state_fips"] = df["STATE"].astype(int).map(lambda x: f"{x:02d}")
    df = df[df["state_fips"].isin(FIPS_TO_USPS)]
    rows = []
    for _, r in df.iterrows():
        for y in years:
            rows.append({"state_fips": r["state_fips"], "state_code": FIPS_TO_USPS[r["state_fips"]],
                         "state_name": r["NAME"], "year": y, "population": int(r[f"POPESTIMATE{y}"]),
                         "source_vintage": vintage})
    return pd.DataFrame(rows)


def tidy_population(raw):
    a = pd.read_csv(io.BytesIO(raw["st-est00int-alldata.csv"]), encoding="latin-1")
    a = a[(a["SEX"] == 0) & (a["ORIGIN"] == 0) & (a["RACE"] == 0) & (a["AGEGRP"] == 0) & (a["STATE"] != 0)]
    b = pd.read_csv(io.BytesIO(raw["nst-est2019-alldata.csv"]), encoding="latin-1")
    b = b[b["SUMLEV"].astype(int) == 40]
    c = pd.read_csv(io.BytesIO(raw["NST-EST2025-ALLDATA.csv"]), encoding="latin-1")
    c = c[c["SUMLEV"].astype(int) == 40]
    out = pd.concat([
        _pop_wide_to_long(a, range(2000, 2010), "2000-2010 intercensal"),
        _pop_wide_to_long(b, range(2010, 2020), "Vintage 2019"),
        _pop_wide_to_long(c, range(2020, 2026), "Vintage 2025"),
    ], ignore_index=True)
    return out.sort_values(["state_fips", "year"]).reset_index(drop=True)


def _find_code_title(df):
    """Return (code_col, title_col) by header text; NAICS sheets label them '<year> NAICS ... Code/Title'."""
    # Whole words only, so a banner like "2022 NAICS Codes and Titles" is not mistaken for a header.
    code = next((c for c in df.columns if re.search(r"\bcode\b", str(c), re.I)), None)
    title = next((c for c in df.columns if re.search(r"\btitle\b", str(c), re.I)), None)
    if code is not None and code == title:
        return None, None
    return code, title


def _excel_engine(data):
    """Pick the pandas Excel engine from the file's first bytes, not its name."""
    if data[:2] == b"PK":  # .xlsx is a zip container
        return "openpyxl"
    if data[:4] == b"\xd0\xcf\x11\xe0":  # legacy .xls (OLE2 compound file)
        return "xlrd"
    raise RuntimeError("unrecognized spreadsheet format (expected .xls or .xlsx)")


def _read_naics_sheet(data, fname):
    engine = _excel_engine(data)
    for header in range(0, 5):  # some sheets have a title row above the header
        df = pd.read_excel(io.BytesIO(data), header=header, dtype=str, engine=engine)
        code, title = _find_code_title(df)
        if code is not None and title is not None:
            return df[[code, title]].rename(columns={code: "code", title: "title"})
    raise RuntimeError(f"could not find code/title columns in {fname}")


def tidy_naics(raw):
    versions = {"naics07.xls": 2007, "2-digit_2012_Codes.xls": 2012,
                "2-6_digit_2017_Codes.xlsx": 2017, "2-6_digit_2022_Codes.xlsx": 2022}
    frames = []
    for fname, ver in versions.items():
        df = _read_naics_sheet(raw[fname], fname)
        df["code"] = df["code"].astype(str).str.strip().str.replace(r"\.0$", "", regex=True)
        # 2017/2022 files flag some titles with a trailing superscript-style 'T' ("Soybean FarmingT");
        # drop it only when it follows a lowercase letter or ')', so real words are untouched.
        titles = df["title"].astype(str).str.strip()
        df["title"] = titles.str.replace(r"(?<=[a-z)])T$", "", regex=True).str.strip()
        df = df[df["code"].str.match(r"^\d{2}(-\d{2})?\d*$")]
        df["level"] = df["code"].map(lambda c: 2 if "-" in c else len(c))
        df.insert(0, "naics_version", ver)
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def tidy_assistance_listings(raw):
    data = raw["AssistanceListings_DataGov_PUBLIC_CURRENT.csv"]
    try:
        df = pd.read_csv(io.BytesIO(data), dtype=str, encoding="utf-8")
    except UnicodeDecodeError:
        df = pd.read_csv(io.BytesIO(data), dtype=str, encoding="latin-1")
    keep = {"Program Number": "program_number", "Program Title": "program_title",
            "Popular Name (020)": "popular_name", "Federal Agency (030)": "federal_agency",
            "Types of Assistance (060)": "types_of_assistance"}
    missing = [c for c in keep if c not in df.columns]
    if missing:
        raise RuntimeError(f"Assistance Listings columns changed; missing {missing}")
    return df[list(keep)].rename(columns=keep)


BUILDERS = {"cpi": ("cpi_monthly.csv", tidy_cpi),
            "population": ("state_population.csv", tidy_population),
            "naics": ("naics_codes.csv", tidy_naics),
            "assistance_listings": ("assistance_listings.csv", tidy_assistance_listings)}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bucket", required=True)
    p.add_argument("--tables", default=",".join(SOURCES))
    p.add_argument("--local-dir", help="write to this local folder instead of S3 (testing)")
    args = p.parse_args()
    global LOCAL_DIR
    LOCAL_DIR = args.local_dir

    failures = []
    for name in args.tables.split(","):
        try:
            raw = {}
            for fname, url in SOURCES[name]:
                log(f"{name}: downloading {fname}")
                raw[fname] = download(url)
                s3_put_bytes(args.bucket, f"reference/{name}/raw/{fname}", raw[fname])
                time.sleep(2)  # be polite to the source servers
            out_name, builder = BUILDERS[name]
            s3_put_csv(args.bucket, f"reference/{name}/{out_name}", builder(raw))
        except Exception as e:
            failures.append(name)
            log(f"{name}: FAILED: {e}")
    log(f"done; failures: {failures or 'none'}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
