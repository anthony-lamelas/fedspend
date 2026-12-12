"""Unit tests for live/fetch_changes.py. No network, no AWS: urllib, S3 and sleeps are faked."""
import argparse
import datetime as dt
import email.message
import gzip
import io
import json
import urllib.error
import urllib.request
import zipfile

import pytest

from live import fetch_changes as fc

D = dt.date


# ---------------------------------------------------------------- plan_window / next_mark
def test_nightly_window_repulls_the_lookback_days_up_to_yesterday():
    assert fc.plan_window(D(2026, 12, 6), loaded_through=D(2026, 12, 4), lookback_days=7) == \
        (D(2026, 11, 28), D(2026, 12, 5))


def test_window_is_none_when_already_loaded_through_yesterday():
    assert fc.plan_window(D(2026, 12, 6), loaded_through=D(2026, 12, 5)) is None


def test_since_overrides_state_for_first_run_or_backfill():
    assert fc.plan_window(D(2026, 12, 6), loaded_through=D(2026, 12, 5), since=D(2026, 12, 1)) == \
        (D(2026, 12, 1), D(2026, 12, 5))


def test_long_gap_is_cut_to_max_days_and_caught_up_next_run():
    start, end = fc.plan_window(D(2026, 12, 6), since=D(2026, 10, 1), max_days=31)
    assert (start, end) == (D(2026, 10, 1), D(2026, 10, 31))
    next_start, _ = fc.plan_window(D(2026, 12, 6), loaded_through=end, lookback_days=7, max_days=31)
    assert next_start == D(2026, 10, 25)


def test_no_state_and_no_since_is_an_error():
    with pytest.raises(ValueError, match="--since"):
        fc.plan_window(D(2026, 12, 6))


@pytest.mark.parametrize("lookback, max_days", [(-1, 31), (7, 7), (0, 0)])
def test_window_settings_that_could_never_make_progress_are_rejected(lookback, max_days):
    with pytest.raises(ValueError):
        fc.plan_window(D(2026, 12, 6), since=D(2026, 12, 1), lookback_days=lookback, max_days=max_days)


@pytest.mark.parametrize("loaded, start, end, newest, expected", [
    (None, D(2026, 11, 1), D(2026, 11, 30), D(2026, 11, 30), D(2026, 11, 30)),  # first load
    (D(2026, 12, 4), D(2026, 11, 28), D(2026, 12, 5), D(2026, 12, 5), D(2026, 12, 5)),  # nightly: moves on
    (D(2026, 12, 5), D(2026, 11, 1), D(2026, 11, 10), D(2026, 11, 10), D(2026, 12, 5)),  # old backfill
    (D(2026, 12, 1), D(2026, 12, 4), D(2026, 12, 5), D(2026, 12, 5), D(2026, 12, 1)),  # gap before start
])
def test_high_water_mark_moves_over_contiguous_days_and_ignores_old_backfills(loaded, start, end, newest,
                                                                              expected):
    assert fc.next_mark(loaded, start, end, newest) == expected


def test_mark_stops_at_the_newest_record_when_usaspending_is_behind():
    # 9 Dec 2026: window 1-8 Dec, but USAspending's data still ended on 4 Dec
    assert fc.next_mark(D(2026, 12, 7), D(2026, 12, 1), D(2026, 12, 8), D(2026, 12, 4)) == D(2026, 12, 4)


def test_mark_steps_back_to_the_newest_record_so_unpublished_days_are_requested_again():
    # the mark had already run ahead to 8 Dec while the data stopped at 4 Dec
    assert fc.next_mark(D(2026, 12, 8), D(2026, 12, 2), D(2026, 12, 9), D(2026, 12, 4)) == D(2026, 12, 4)
    start, _ = fc.plan_window(D(2026, 12, 11), loaded_through=D(2026, 12, 4))
    assert start <= D(2026, 12, 4)  # the next window still covers the last published day


def test_load_with_no_rows_leaves_the_mark_where_it_was():
    assert fc.next_mark(D(2026, 12, 7), D(2026, 12, 1), D(2026, 12, 8), None) == D(2026, 12, 7)
    assert fc.next_mark(None, D(2026, 12, 1), D(2026, 12, 8), None) == D(2026, 11, 30)


def test_newest_modified_day_reads_the_latest_date_across_multiline_records():
    text = ('contract_transaction_unique_key,transaction_description,last_modified_date\n'
            'T1,"short",2026-12-03 10:00:00\n'
            'T2,"two\nlines, with a 2026-12-09 date",2026-12-04 00:04:33.123\n'
            'T3,"bad date",not-a-date\n'
            'T4,"blank",\n')
    assert fc.newest_modified_day(io.StringIO(text, newline="")) == D(2026, 12, 4)


def test_newest_modified_day_is_none_for_a_file_with_only_a_header():
    assert fc.newest_modified_day(io.StringIO("last_modified_date\n")) is None


def test_newest_modified_day_fails_loudly_without_the_column():
    with pytest.raises(RuntimeError, match="last_modified_date"):
        fc.newest_modified_day(io.StringIO("contract_transaction_unique_key\nT1\n"))


# ---------------------------------------------------------------- small helpers
def test_archive_start_reads_the_build_date_from_the_file_name():
    assert fc.archive_start({"file_name": "FY2026_All_Contracts_Full_20261106.zip"}) == D(2026, 11, 6)
    assert fc.archive_start(None) is None
    assert fc.archive_start({"file_name": "something_else.zip"}) is None


def test_request_body_asks_for_changed_contracts_through_the_last_day_inclusive():
    f = fc.request_body(D(2026, 11, 28), D(2026, 12, 5))["filters"]
    assert f["date_type"] == "last_modified_date"
    # the API's end_date is exclusive, so day 12-05 needs end_date 12-06
    assert f["date_range"] == {"start_date": "2026-11-28", "end_date": "2026-12-06"}
    assert "A" in f["prime_award_types"] and "IDV_E" in f["prime_award_types"]
    assert "02" not in f["prime_award_types"]
    assert f["agencies"], "the API rejects an empty agency list"


def test_pick_members_keeps_only_contract_csvs_in_order():
    names = ["All_Contracts_PrimeTransactions_2026-12-06_H04M28S18_2.csv",
             "All_Contracts_PrimeTransactions_2026-12-06_H04M28S18_1.csv",
             "All_Assistance_PrimeTransactions_2026-12-06_H04M28S18_1.csv",
             "Data_Dictionary_Crosswalk.xlsx"]
    assert fc.pick_members(names) == names[1::-1]


def _headers(**kv):
    h = email.message.Message()
    for k, v in kv.items():
        h[k.replace("_", "-")] = v
    return h


def test_total_size_comes_from_content_range_or_content_length():
    assert fc.total_size(_headers(Content_Range="bytes 100-199/200", Content_Length="100"), 100) == 200
    assert fc.total_size(_headers(Content_Length="300"), 0) == 300
    assert fc.total_size(_headers(), 0) is None


# ---------------------------------------------------------------- api_call / wait_for_file
def _response(payload):
    return io.BytesIO(json.dumps(payload).encode())


def _http_error(code, retry_after=None, body=b""):
    headers = email.message.Message()
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    return urllib.error.HTTPError(fc.DOWNLOAD_API, code, "error", headers, io.BytesIO(body))


@pytest.fixture
def sleeps(monkeypatch):
    calls = []
    monkeypatch.setattr(fc.time, "sleep", lambda s: calls.append(s))
    monkeypatch.setattr(fc, "_last_api_call", [0.0])
    return calls


def _urlopen_sequence(monkeypatch, outcomes):
    seen = []

    def fake(req, timeout):
        seen.append(req)
        out = outcomes.pop(0)
        if isinstance(out, Exception):
            raise out
        return _response(out)
    monkeypatch.setattr(fc.urllib.request, "urlopen", fake)
    return seen


def test_api_call_posts_json_with_the_project_user_agent(monkeypatch, sleeps):
    seen = _urlopen_sequence(monkeypatch, [{"file_name": "x.zip"}])
    assert fc.api_call(fc.DOWNLOAD_API, {"a": 1}) == {"file_name": "x.zip"}
    assert json.loads(seen[0].data) == {"a": 1}
    assert seen[0].get_header("User-agent") == fc.USER_AGENT


def test_api_call_honors_retry_after_then_succeeds(monkeypatch, sleeps):
    _urlopen_sequence(monkeypatch, [_http_error(429, retry_after=42), {"ok": True}])
    assert fc.api_call(fc.STATUS_API) == {"ok": True}
    assert 42 in sleeps


def test_api_call_retries_a_non_json_reply(monkeypatch, sleeps):
    """The status endpoint sometimes answers with an HTML error page instead of JSON."""
    outcomes = [ValueError("Expecting value"), {"status": "running"}]
    _urlopen_sequence(monkeypatch, outcomes)
    assert fc.api_call(fc.STATUS_API) == {"status": "running"}


def test_api_call_backs_off_on_network_errors_and_gives_up(monkeypatch, sleeps):
    _urlopen_sequence(monkeypatch, [urllib.error.URLError("down")] * (len(fc.BACKOFF_S) + 1))
    with pytest.raises(RuntimeError, match="after retries"):
        fc.api_call(fc.STATUS_API)
    assert [s for s in sleeps if s in fc.BACKOFF_S] == fc.BACKOFF_S


def test_api_call_does_not_retry_a_rejected_request(monkeypatch, sleeps):
    seen = _urlopen_sequence(monkeypatch, [_http_error(400, body=b'{"detail": "bad filter"}')])
    with pytest.raises(RuntimeError, match="bad filter"):
        fc.api_call(fc.DOWNLOAD_API, {})
    assert len(seen) == 1


def test_wait_for_file_polls_less_often_the_longer_it_waits(monkeypatch, sleeps):
    _urlopen_sequence(monkeypatch, [{"status": "running"}] * 5 + [{"status": "finished", "total_rows": 5}])
    assert fc.wait_for_file("x.zip", poll_s=15, max_poll_s=120)["total_rows"] == 5
    assert [s for s in sleeps if s >= 15] == [15, 30, 60, 120, 120]


def test_wait_for_file_raises_when_usaspending_reports_failure(monkeypatch, sleeps):
    _urlopen_sequence(monkeypatch, [{"status": "failed", "message": "boom"}])
    with pytest.raises(RuntimeError, match="boom"):
        fc.wait_for_file("x.zip")


def test_wait_for_file_gives_up_after_the_timeout(monkeypatch, sleeps):
    _urlopen_sequence(monkeypatch, [{"status": "running"}] * 3)
    clock = iter([0, 0, 0, 5000, 5000, 5000, 5000])
    monkeypatch.setattr(fc.time, "time", lambda: next(clock))
    with pytest.raises(RuntimeError, match="not ready"):
        fc.wait_for_file("x.zip", timeout_s=3600)


# ---------------------------------------------------------------- download (resume)
def _zip_bytes(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, text in members.items():
            z.writestr(name, text)
    return buf.getvalue()


class _Body(io.BytesIO):
    """A urlopen response: readable, a context manager, with .status and .headers; can drop mid-way."""

    def __init__(self, data, status=200, headers=None, fail_after=None):
        super().__init__(data)
        self.status, self.headers, self.fail_after = status, headers or _headers(), fail_after

    def read(self, n=-1):
        if self.fail_after is not None and self.tell() >= self.fail_after:
            raise ConnectionResetError("connection reset by peer")
        if self.fail_after is not None:
            n = min(n if n > 0 else self.fail_after, self.fail_after - self.tell())
        return super().read(n)


def test_download_resumes_after_a_dropped_connection(monkeypatch, sleeps, tmp_path):
    data = _zip_bytes({"All_Contracts_PrimeTransactions_X_1.csv": "k\n" + "v\n" * 5000})
    half = len(data) // 2
    seen = []

    def fake(req, timeout):
        seen.append(req.get_header("Range"))
        if len(seen) == 1:
            return _Body(data, headers=_headers(Content_Length=str(len(data))), fail_after=half)
        start = int(req.get_header("Range").split("=")[1].rstrip("-"))
        return _Body(data[start:], status=206,
                     headers=_headers(Content_Range=f"bytes {start}-{len(data) - 1}/{len(data)}"))
    monkeypatch.setattr(fc._download_opener, "open", fake)
    dest = tmp_path / "x.zip"
    assert fc.download("https://files.example/x.zip", str(dest)) == len(data)
    assert seen == [None, f"bytes={half}-"]
    assert dest.read_bytes() == data


def test_download_starts_over_when_the_file_is_corrupt(monkeypatch, sleeps, tmp_path):
    good = _zip_bytes({"a.csv": "x\n"})
    replies = [_Body(b"not a zip at all"), _Body(good)]
    monkeypatch.setattr(fc._download_opener, "open", lambda req, timeout: replies.pop(0))
    dest = tmp_path / "x.zip"
    assert fc.download("https://files.example/x.zip", str(dest)) == len(good)
    assert dest.read_bytes() == good


# ---------------------------------------------------------------- S3 fakes and landing
class FakeStore:
    def __init__(self, objects=None):
        self.objects = dict(objects or {})

    def get_json(self, key):
        return json.loads(self.objects[key]) if key in self.objects else None

    def put_json(self, key, obj):
        self.objects[key] = json.dumps(obj, default=str)

    def upload_file(self, path, key):
        with open(path, "rb") as f:
            self.objects[key] = f.read()

    def delete_prefix(self, prefix):
        assert prefix.startswith(fc.CHANGES_PREFIX)
        for k in [k for k in self.objects if k.startswith(prefix)]:
            del self.objects[k]


def test_land_zip_gzips_contract_members_and_replaces_an_earlier_landing(tmp_path):
    zpath = tmp_path / "x.zip"
    zpath.write_bytes(_zip_bytes({
        "All_Contracts_PrimeTransactions_X_1.csv": "contract_transaction_unique_key,last_modified_date\n"
                                                   "T1,2026-12-05 08:00:00\n",
        "All_Assistance_PrimeTransactions_X_1.csv": "assistance_transaction_unique_key\nA1\n"}))
    store = FakeStore({"raw/changes/contracts/load_date=2026-12-06/stale.csv.gz": b"old"})
    out = fc.land_zip(str(zpath), "2026-12-06", store, str(tmp_path))
    key = "raw/changes/contracts/load_date=2026-12-06/All_Contracts_PrimeTransactions_X_1.csv.gz"
    assert [m["s3_key"] for m in out] == [key]
    assert out[0]["newest_modified"] == "2026-12-05"
    assert gzip.decompress(store.objects[key]).decode() == \
        "contract_transaction_unique_key,last_modified_date\nT1,2026-12-05 08:00:00\n"
    assert "raw/changes/contracts/load_date=2026-12-06/stale.csv.gz" not in store.objects


def test_s3_store_refuses_to_delete_outside_the_changes_folder():
    with pytest.raises(ValueError):
        fc.S3Store("fedspend", client=object()).delete_prefix("silver/contracts/")


def _args(**kw):
    base = dict(since=None, lookback_days=7, max_days=31, dry_run=False)
    base.update(kw)
    return argparse.Namespace(**base)


@pytest.fixture
def fake_usaspending(monkeypatch):
    """api_call / wait_for_file / download replaced by fakes that build a small zip per request."""
    requests = []

    def api_call(url, body=None):
        requests.append(body)
        return {"file_name": f"req{len(requests)}.zip"}

    def wait_for_file(name):
        return {"status": "finished", "file_url": f"https://files.usaspending.gov/generated_downloads/{name}",
                "total_rows": 1}

    def download(url, dest):
        # complete data: the newest record was modified on the last day asked for (end_date is exclusive)
        last_day = D.fromisoformat(requests[-1]["filters"]["date_range"]["end_date"]) - dt.timedelta(days=1)
        with open(dest, "wb") as f:
            f.write(_zip_bytes({"All_Contracts_PrimeTransactions_X_1.csv":
                                f"k,last_modified_date\nv,{last_day} 09:00:00\n"}))
        return 10

    monkeypatch.setattr(fc, "api_call", api_call)
    monkeypatch.setattr(fc, "wait_for_file", wait_for_file)
    monkeypatch.setattr(fc, "download", download)
    return requests


def test_run_lands_the_window_then_moves_the_high_water_mark(fake_usaspending):
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-04"})})
    assert fc.run(_args(), store, D(2026, 12, 6))["status"] == "landed"
    assert store.get_json(fc.STATE_KEY)["loaded_through"] == "2026-12-05"
    m = store.get_json("_live/manifest/contracts_2026-12-06.json")
    assert m["status"] == "landed" and m["window"] == ["2026-11-28", "2026-12-05"]
    assert any(k.startswith("raw/changes/contracts/load_date=2026-12-06/") for k in store.objects)


def test_run_marks_only_as_far_as_usaspending_data_reaches(fake_usaspending, monkeypatch):
    def stale_download(url, dest):  # USAspending's files still end on 4 Dec
        with open(dest, "wb") as f:
            f.write(_zip_bytes({"All_Contracts_PrimeTransactions_X_1.csv":
                                "k,last_modified_date\nv,2026-12-04 00:04:33\n"}))
        return 10
    monkeypatch.setattr(fc, "download", stale_download)
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-08"})})
    fc.run(_args(), store, D(2026, 12, 10))
    state = store.get_json(fc.STATE_KEY)
    assert state["loaded_through"] == "2026-12-04" and state["newest_modified"] == "2026-12-04"
    assert store.get_json("_live/manifest/contracts_2026-12-10.json")["newest_modified"] == "2026-12-04"
    # the next night's window still starts on or before 4 Dec
    assert fc.plan_window(D(2026, 12, 11), loaded_through=D(2026, 12, 4))[0] <= D(2026, 12, 4)


def test_first_run_starts_a_lookback_before_the_archive_build_date(fake_usaspending):
    store = FakeStore({fc.ARCHIVE_MANIFEST_KEY: json.dumps(
        {"file_name": "FY2026_All_Contracts_Full_20261106.zip"})})
    fc.run(_args(), store, D(2026, 12, 6))
    assert fake_usaspending[0]["filters"]["date_range"]["start_date"] == "2026-10-30"


def test_failed_load_leaves_state_unchanged_and_marks_manifest_failed(fake_usaspending, monkeypatch):
    def broken(url, dest):
        raise RuntimeError("network gone")
    monkeypatch.setattr(fc, "download", broken)
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-04"})})
    with pytest.raises(RuntimeError):
        fc.run(_args(), store, D(2026, 12, 6))
    assert store.get_json(fc.STATE_KEY)["loaded_through"] == "2026-12-04"
    assert store.get_json("_live/manifest/contracts_2026-12-06.json")["status"] == "failed"


def test_backfill_of_an_old_period_does_not_move_the_mark_back(fake_usaspending):
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-04"})})
    fc.run(_args(since="2026-11-01", max_days=10), store, D(2026, 12, 6))
    assert store.get_json(fc.STATE_KEY)["loaded_through"] == "2026-12-04"


def test_dry_run_makes_no_requests_and_writes_nothing(fake_usaspending, capsys):
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-04"})})
    before = dict(store.objects)
    assert fc.run(_args(dry_run=True), store, D(2026, 12, 6))["status"] == "dry_run"
    assert fake_usaspending == [] and store.objects == before
    assert "last_modified_date" in capsys.readouterr().out


def test_up_to_date_run_does_nothing(fake_usaspending):
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-05"})})
    assert fc.run(_args(), store, D(2026, 12, 6))["status"] == "up_to_date"
    assert fake_usaspending == []


def test_glue_arguments_we_do_not_know_are_ignored():
    args = fc.parse_args(["--bucket", "fedspend", "--JOB_ID", "j_1", "--scriptLocation", "s3://x"])
    assert args.bucket == "fedspend" and args.lookback_days == 7


def test_check_download_accepts_usaspending_generated_files():
    fc.check_download("All_PrimeTransactions_2026-12-08_H11M00S59519100.zip",
                      "https://files.usaspending.gov/generated_downloads/All_PrimeTransactions_2026-12-08_H11M00S59519100.zip")


@pytest.mark.parametrize("name, url", [
    ("../../tmp/x.zip", "https://files.usaspending.gov/x.zip"),
    ("x.zip", "http://files.usaspending.gov/x.zip"),
    ("x.zip", "https://usaspending.gov.evil.example/x.zip"),
    ("x.zip", None),
])
def test_check_download_rejects_unexpected_names_and_links(name, url):
    with pytest.raises(ValueError):
        fc.check_download(name, url)


@pytest.mark.parametrize("target", [
    "http://files.usaspending.gov/x.zip",
    "https://evil.example/x.zip",
    "https://usaspending.gov.evil.example/x.zip",
])
def test_download_refuses_a_redirect_off_usaspending_or_to_http(target):
    req = urllib.request.Request("https://files.usaspending.gov/x.zip")
    with pytest.raises(ValueError):
        fc.UsaspendingRedirects().redirect_request(req, None, 302, "Found", {}, target)


def test_download_follows_a_redirect_within_usaspending():
    req = urllib.request.Request("https://files.usaspending.gov/x.zip")
    new = fc.UsaspendingRedirects().redirect_request(req, None, 302, "Found", {},
                                                     "https://www.usaspending.gov/y.zip")
    assert new.full_url == "https://www.usaspending.gov/y.zip"


def test_run_refuses_a_file_link_off_usaspending_and_keeps_state(fake_usaspending, monkeypatch):
    monkeypatch.setattr(fc, "wait_for_file", lambda name: {"status": "finished", "file_url": "https://evil.example/x.zip",
                                                           "total_rows": 1})
    store = FakeStore({fc.STATE_KEY: json.dumps({"loaded_through": "2026-12-04"})})
    with pytest.raises(ValueError):
        fc.run(_args(), store, D(2026, 12, 6))
    assert store.get_json(fc.STATE_KEY)["loaded_through"] == "2026-12-04"
    assert store.get_json("_live/manifest/contracts_2026-12-06.json")["status"] == "failed"
