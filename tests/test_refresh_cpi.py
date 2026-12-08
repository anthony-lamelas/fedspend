"""Unit tests for ingest/refresh_cpi.py (no network, no AWS: downloads and S3 are faked)."""
import datetime as dt
import json

import pytest
import refresh_cpi as rc

CURRENT = "date,cpi\n2025-09-01,324.245\n2025-11-01,325.063\n2026-09-01,336.298\n2026-10-01,337.476\n"
FRED = ("observation_date,CPIAUCSL\n2025-09-01,324.245\n2025-10-01,.\n2025-11-01,325.063\n"
        "2026-09-01,336.3\n2026-10-01,337.476\n2026-11-01,338.1\n")
TODAY = dt.date(2026, 12, 20)


def _bls(rows, status="REQUEST_SUCCEEDED"):
    data = [{"year": y, "period": p, "value": v} for y, p, v in rows]
    series = [{"seriesID": rc.BLS_SERIES, "data": data}]
    return {"status": status, "message": [], "Results": {"series": series}}


class FakeStore:
    def __init__(self, text=CURRENT):
        self.files = {rc.CSV_KEY: text.encode()}

    def get_text(self, key):
        return self.files[key].decode()

    def put(self, key, data, content_type):
        self.files[key] = data


def _fred_ok(url, body=None, **kw):
    assert url == rc.FRED_URL
    return FRED.encode()


def _fred_down_bls_ok(url, body=None, **kw):
    if url == rc.FRED_URL:
        raise RuntimeError("timed out")
    assert body == {"seriesid": [rc.BLS_SERIES], "startyear": "2024", "endyear": "2026"}
    return json.dumps(_bls([("2026", "M11", "338.1"), ("2026", "M10", "337.476"),
                            ("2025", "M10", "-"), ("2025", "M13", "322.0")])).encode()


# ---------------------------------------------------------------- parsing
def test_parse_csv_reads_our_file_and_freds_and_skips_missing_months():
    assert rc.parse_csv(CURRENT)["2026-10-01"] == pytest.approx(337.476)
    fred = rc.parse_csv(FRED)
    assert "2025-10-01" not in fred          # '.' = not published (October 2025)
    assert max(fred) == "2026-11-01"


def test_parse_csv_rejects_a_non_csv_page():
    with pytest.raises(ValueError):
        rc.parse_csv("<html>blocked</html>")


def test_parse_bls_skips_annual_average_and_unavailable_months():
    got = rc.parse_bls(_bls([("2026", "M11", "338.1"), ("2025", "M13", "322.0"), ("2025", "M10", "-")]))
    assert got == {"2026-11-01": 338.1}


def test_parse_bls_raises_when_the_request_failed():
    with pytest.raises(ValueError, match="BLS request failed"):
        rc.parse_bls(_bls([], status="REQUEST_NOT_PROCESSED"))


def test_bls_request_covers_the_last_three_years():
    assert rc.bls_request(2026) == {"seriesid": ["CUSR0000SA0"], "startyear": "2024", "endyear": "2026"}


# ---------------------------------------------------------------- merge and checks
def test_merge_adds_new_months_takes_revisions_and_keeps_uncovered_months():
    merged = rc.merge({"2020-01-01": 258.0, "2026-09-01": 336.298},
                      {"2026-09-01": 336.3, "2026-10-01": 337.5})
    assert merged == {"2020-01-01": 258.0, "2026-09-01": 336.3, "2026-10-01": 337.5}


def test_check_returns_the_new_months():
    assert rc.check({"2026-09-01": 336.0}, {"2026-09-01": 336.1, "2026-10-01": 337.0}) == ["2026-10-01"]


@pytest.mark.parametrize("merged, msg", [
    ({"2026-10-01": 337.0}, "drop months"),
    ({"2026-09-01": 336.0, "2026-10-01": -1.0}, "non-positive"),
    ({"2026-09-01": 500.0, "2026-10-01": 337.0}, "moved more than"),
])
def test_check_refuses_suspicious_results(merged, msg):
    with pytest.raises(ValueError, match=msg):
        rc.check({"2026-09-01": 336.0, "2026-10-01": 337.0}, merged)


def test_to_csv_sorts_and_round_trips():
    text = rc.to_csv({"2026-10-01": 337.476, "1947-01-01": 21.48})
    assert text == "date,cpi\n1947-01-01,21.48\n2026-10-01,337.476\n"
    assert rc.parse_csv(text) == {"2026-10-01": 337.476, "1947-01-01": 21.48}


# ---------------------------------------------------------------- run
def test_run_uses_fred_and_writes_new_month_and_raw_file():
    store = FakeStore()
    result = rc.run(store, TODAY, get=_fred_ok)
    assert result == {"source": "fred", "new_months": ["2026-11-01"], "revised": 1, "written": True}
    out = rc.parse_csv(store.get_text(rc.CSV_KEY))
    assert out["2026-11-01"] == pytest.approx(338.1) and out["2026-09-01"] == pytest.approx(336.3)
    assert store.files["reference/cpi/raw/CPIAUCSL.csv"] == FRED.encode()


def test_run_falls_back_to_bls_when_fred_is_unreachable():
    store = FakeStore()
    result = rc.run(store, TODAY, get=_fred_down_bls_ok)
    assert result["source"] == "bls" and result["new_months"] == ["2026-11-01"]
    assert "reference/cpi/raw/bls_CUSR0000SA0_2026-12-20.json" in store.files
    out = rc.parse_csv(store.get_text(rc.CSV_KEY))
    assert out["2025-09-01"] == pytest.approx(324.245)   # months BLS did not return are kept


def test_run_writes_nothing_when_nothing_changed():
    store = FakeStore(rc.to_csv(rc.parse_csv(FRED)))
    before = dict(store.files)
    assert rc.run(store, TODAY, get=_fred_ok)["written"] is False
    assert store.files == before


def test_dry_run_writes_nothing():
    store = FakeStore()
    before = dict(store.files)
    assert rc.run(store, TODAY, dry_run=True, get=_fred_ok)["new_months"] == ["2026-11-01"]
    assert store.files == before


def test_run_fails_when_both_sources_are_down():
    def down(url, body=None, **kw):
        raise RuntimeError("timed out")
    with pytest.raises(RuntimeError):
        rc.run(FakeStore(), TODAY, get=down)


def test_http_retries_then_raises(monkeypatch):
    calls = []

    def boom(req, timeout):
        calls.append(req.full_url)
        raise OSError("timed out")
    monkeypatch.setattr(rc.urllib.request, "urlopen", boom)
    monkeypatch.setattr(rc.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="could not reach"):
        rc.http(rc.BLS_URL, body={"x": 1}, attempts=3)
    assert len(calls) == 3
