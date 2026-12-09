"""Unit tests for ingest/ingest.py. No network, no AWS: urllib, subprocess helpers and sleeps are mocked."""
import argparse
import email.message
import io
import json
import urllib.error

import pytest

import ingest


# ---------------------------------------------------------------- parse_years
@pytest.mark.parametrize("spec, expected", [
    ("2024", [2024]),
    ("2007-2009", [2007, 2008, 2009]),
    ("2019,2021-2022", [2019, 2021, 2022]),
])
def test_parse_years_handles_single_ranges_and_lists(spec, expected):
    assert ingest.parse_years(spec) == expected


# ---------------------------------------------------------------- list_full_file
LISTING = {"monthly_files": [
    {"fiscal_year": 2024, "file_name": "FY2024_All_Contracts_Full_20261106.zip",
     "url": "https://files.usaspending.gov/award_data_archive/FY2024_All_Contracts_Full_20261106.zip"},
    {"fiscal_year": None, "file_name": "FY(All)_All_Contracts_Delta_20261106.zip",
     "url": "https://files.usaspending.gov/award_data_archive/FY(All)_All_Contracts_Delta_20261106.zip"},
    {"fiscal_year": 2023, "file_name": "FY2023_All_Contracts_Full_20261106.zip",
     "url": "https://files.usaspending.gov/award_data_archive/FY2023_All_Contracts_Full_20261106.zip"},
]}


def _response(payload):
    return io.BytesIO(json.dumps(payload).encode())  # supports `with` and .read() like a urlopen response


def _http_error(code, retry_after=None):
    headers = email.message.Message()
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    return urllib.error.HTTPError(ingest.LIST_API, code, "error", headers, None)


@pytest.fixture
def sleeps(monkeypatch):
    """Record every time.sleep call instead of actually sleeping."""
    calls = []
    monkeypatch.setattr(ingest.time, "sleep", lambda s: calls.append(s))
    monkeypatch.setattr(ingest, "_last_api_call", [0.0])
    return calls


def test_list_full_file_picks_full_zip_for_requested_year(monkeypatch, sleeps):
    monkeypatch.setattr(ingest.urllib.request, "urlopen", lambda req, timeout: _response(LISTING))
    name, url = ingest.list_full_file("contracts", 2024)
    assert name == "FY2024_All_Contracts_Full_20261106.zip"
    assert url.endswith("/FY2024_All_Contracts_Full_20261106.zip")


def test_list_full_file_returns_none_when_year_not_published(monkeypatch, sleeps):
    only_delta = {"monthly_files": [LISTING["monthly_files"][1]]}
    monkeypatch.setattr(ingest.urllib.request, "urlopen", lambda req, timeout: _response(only_delta))
    assert ingest.list_full_file("contracts", 2001) is None


def test_list_full_file_sends_identifying_user_agent(monkeypatch, sleeps):
    seen = {}

    def fake_urlopen(req, timeout):
        seen["ua"] = req.get_header("User-agent")
        seen["body"] = json.loads(req.data)
        return _response(LISTING)

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)
    ingest.list_full_file("contracts", 2024)
    assert seen["ua"] == ingest.USER_AGENT
    assert seen["body"] == {"agency": "all", "fiscal_year": 2024, "type": "contracts"}


def test_list_full_file_honors_retry_after_on_http_429(monkeypatch, sleeps):
    responses = iter([_http_error(429, retry_after=7), _response(LISTING)])

    def fake_urlopen(req, timeout):
        item = next(responses)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)
    name, _ = ingest.list_full_file("contracts", 2024)
    assert name.startswith("FY2024")
    assert 7 in sleeps  # waited exactly what the server asked for


def test_list_full_file_uses_exponential_backoff_without_retry_after(monkeypatch, sleeps):
    responses = iter([_http_error(503), OSError("connection reset"), _response(LISTING)])

    def fake_urlopen(req, timeout):
        item = next(responses)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(ingest.urllib.request, "urlopen", fake_urlopen)
    ingest.list_full_file("contracts", 2024)
    backoffs = [s for s in sleeps if s in ingest.BACKOFF_S]
    assert backoffs == ingest.BACKOFF_S[:2]  # 10s, then 20s


def test_list_full_file_gives_up_after_all_retries(monkeypatch, sleeps):
    def always_fail(req, timeout):
        raise _http_error(500)

    monkeypatch.setattr(ingest.urllib.request, "urlopen", always_fail)
    with pytest.raises(RuntimeError, match="after retries"):
        ingest.list_full_file("contracts", 2024)
    assert [s for s in sleeps if s in ingest.BACKOFF_S] == ingest.BACKOFF_S


# ---------------------------------------------------------------- parse_content_length
def test_parse_content_length_reads_final_value_after_redirects():
    headers = (
        "HTTP/1.1 301 Moved Permanently\r\nContent-Length: 162\r\nLocation: https://cdn.example/f.zip\r\n\r\n"
        "HTTP/2 200\r\ncontent-type: application/zip\r\ncontent-length: 1858000000\r\n\r\n"
    )
    assert ingest.parse_content_length(headers) == 1858000000


def test_parse_content_length_raises_when_missing():
    with pytest.raises(RuntimeError, match="no Content-Length"):
        ingest.parse_content_length("HTTP/2 200\r\ncontent-type: text/html\r\n\r\n", "https://x/y.zip")


# ---------------------------------------------------------------- ingest_one
def _args(**kw):
    base = dict(bucket="test-bucket", workdir="/tmp/ingest", force=False, keep_local=False,
                gzip_level=6, pigz_threads=1)
    base.update(kw)
    return argparse.Namespace(**base)


def test_ingest_one_skips_years_already_marked_done(monkeypatch):
    done = {"type": "contracts", "fy": 2024, "status": "done", "lines": 123}
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: done)

    def must_not_be_called(*a, **k):
        raise AssertionError("should not contact USAspending for a finished year")

    monkeypatch.setattr(ingest, "list_full_file", must_not_be_called)
    assert ingest.ingest_one("contracts", 2024, _args()) is done


def test_ingest_one_redoes_finished_year_with_force(monkeypatch):
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: {"status": "done"})
    monkeypatch.setattr(ingest, "list_full_file", lambda t, fy: None)  # stop right after the lookup
    result = ingest.ingest_one("contracts", 2024, _args(force=True))
    assert result["status"] == "not_published"


def test_ingest_one_reports_unpublished_year_without_writing_manifest(monkeypatch):
    writes = []
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "s3_put_json", lambda bucket, key, obj: writes.append(key))
    monkeypatch.setattr(ingest, "list_full_file", lambda t, fy: None)
    result = ingest.ingest_one("contracts", 2001, _args())
    assert result == {"type": "contracts", "fy": 2001, "status": "not_published"}
    assert writes == []


def test_ingest_one_records_failure_in_manifest(monkeypatch, tmp_path):
    writes = []
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "s3_put_json", lambda bucket, key, obj: writes.append(dict(obj)))
    monkeypatch.setattr(ingest, "list_full_file", lambda t, fy: ("FY2024_X_Full_1.zip", "https://files.usaspending.gov/award_data_archive/FY2024_X_Full_1.zip"))

    def broken_download(cmd):
        raise RuntimeError("command failed (22): curl ... server returned 403")

    monkeypatch.setattr(ingest, "run", broken_download)
    result = ingest.ingest_one("contracts", 2024, _args(workdir=str(tmp_path)))
    assert result["status"] == "failed" and "403" in result["error"]
    assert [w["status"] for w in writes] == ["in_progress", "failed"]


def test_ingest_one_records_listing_api_failure_instead_of_crashing_the_run(monkeypatch):
    """Regression: a listing-API outage for one year must be recorded as failed, not abort every year."""
    writes = []
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "s3_put_json", lambda bucket, key, obj: writes.append(dict(obj)))

    def api_down(t, fy):
        raise RuntimeError("listing API failed for contracts FY2017 after retries: RemoteDisconnected")

    monkeypatch.setattr(ingest, "list_full_file", api_down)
    result = ingest.ingest_one("contracts", 2017, _args())
    assert result["status"] == "failed" and "listing API failed" in result["error"]
    assert writes and writes[-1]["status"] == "failed"  # visible in the manifest, so a rerun picks it up


# ---------------------------------------------------------------- circuit breaker and pause
@pytest.fixture
def breaker(monkeypatch):
    monkeypatch.setattr(ingest, "_breaker", {"consecutive_failures": 0, "open": False, "limit": 2})
    return ingest._breaker


def test_breaker_opens_after_consecutive_failures_and_resets_on_success(breaker):
    ingest.breaker_record(False)
    ingest.breaker_record(True)   # a success in between resets the count
    ingest.breaker_record(False)
    assert not ingest.breaker_is_open()
    ingest.breaker_record(False)  # second failure in a row
    assert ingest.breaker_is_open()


def test_open_breaker_skips_remaining_years_without_contacting_usaspending(monkeypatch, breaker):
    breaker["open"] = True
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)

    def must_not_be_called(*a, **k):
        raise AssertionError("must not call USAspending while the breaker is open")

    monkeypatch.setattr(ingest, "list_full_file", must_not_be_called)
    result = ingest.ingest_one("contracts", 2017, _args())
    assert result["status"] == "skipped"


def test_two_failed_years_open_the_breaker(monkeypatch, breaker, sleeps):
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "s3_put_json", lambda bucket, key, obj: None)

    def api_down(t, fy):
        raise RuntimeError("listing API failed after retries")

    monkeypatch.setattr(ingest, "list_full_file", api_down)
    statuses = [ingest.ingest_one("contracts", fy, _args())["status"] for fy in (2016, 2017, 2018)]
    assert statuses == ["failed", "failed", "skipped"]


def test_pause_is_honored_after_a_year_but_not_once_breaker_opens(monkeypatch, breaker, sleeps):
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "_ingest_unit",
                        lambda t, fy, args, key: {"type": t, "fy": fy, "status": "done"})
    ingest.ingest_one("contracts", 2016, _args(pause_seconds=180))
    assert 180 in sleeps

    sleeps.clear()
    monkeypatch.setattr(ingest, "_ingest_unit",
                        lambda t, fy, args, key: {"type": t, "fy": fy, "status": "failed"})
    ingest.ingest_one("contracts", 2017, _args(pause_seconds=180))
    ingest.ingest_one("contracts", 2018, _args(pause_seconds=180))  # opens the breaker
    assert sleeps == [180]  # paused after the first failure, not after the one that opened it


# ---------------------------------------------------------------- download checks
@pytest.mark.parametrize("name, url", [
    ("FY2024_All_Contracts_Full_20261106.zip",
     "https://files.usaspending.gov/award_data_archive/FY2024_All_Contracts_Full_20261106.zip"),
    ("FY(All)_All_Contracts_Delta_20261106.zip", "https://usaspending.gov/x.zip"),
])
def test_check_download_accepts_usaspending_archive_files(name, url):
    ingest.check_download(name, url)


@pytest.mark.parametrize("name, url", [
    ("../etc/cron.d/x.zip", "https://files.usaspending.gov/a.zip"),     # path traversal
    ("x.zip; rm -rf /", "https://files.usaspending.gov/a.zip"),       # shell characters
    ("-rf.zip", "https://files.usaspending.gov/a.zip"),               # looks like an option
    ("data.csv", "https://files.usaspending.gov/a.zip"),              # not a zip
    (None, "https://files.usaspending.gov/a.zip"),
    ("a.zip", "http://files.usaspending.gov/a.zip"),                  # not https
    ("a.zip", "https://evil.example/a.zip"),                          # other host
    ("a.zip", "https://usaspending.gov.evil.example/a.zip"),          # look-alike host
    ("a.zip", "file:///etc/passwd"),
    ("a.zip", None),
])
def test_check_download_rejects_unexpected_names_and_links(name, url):
    with pytest.raises(ValueError):
        ingest.check_download(name, url)


def test_ingest_one_refuses_a_link_off_usaspending_without_downloading(monkeypatch, tmp_path, breaker):
    writes, commands = [], []
    monkeypatch.setattr(ingest, "s3_get_json", lambda bucket, key: None)
    monkeypatch.setattr(ingest, "s3_put_json", lambda bucket, key, obj: writes.append(dict(obj)))
    monkeypatch.setattr(ingest, "list_full_file", lambda t, fy: ("FY2024_X_Full_1.zip", "https://evil.example/x.zip"))
    monkeypatch.setattr(ingest, "run", lambda cmd: commands.append(cmd))
    result = ingest.ingest_one("contracts", 2024, _args(workdir=str(tmp_path)))
    assert result["status"] == "failed" and "unexpected download link" in result["error"]
    assert commands == []
