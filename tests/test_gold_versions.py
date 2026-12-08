"""Iceberg version housekeeping (gold/versions.py) against a fake Spark: no AWS, no Iceberg needed."""
import datetime as dt
import re

import pytest

from gold import versions

T = "glue_catalog.fedspend_gold.agency_fy"


class FakeIceberg:
    """Answers the handful of SQL statements gold/versions.py sends, for one table."""

    def __init__(self, history=(), tags=None, exists=True, replace_drops_tags=False):
        self.history = list(history)               # (made_current_at, snapshot_id)
        self.tags = dict(tags or {})
        self.exists = exists
        self.replace_drops_tags = replace_drops_tags
        self.statements = []

    def replace(self):
        """What a createOrReplace does: a new current snapshot; maybe (old Iceberg) drop the tags."""
        self.history.append((dt.datetime(2026, 12, 8, 11, 0), 999))
        if self.replace_drops_tags:
            self.tags = {}

    def sql(self, query):
        self.statements.append(query)
        rows = []
        if query.endswith(".refs"):
            if not self.exists:
                raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found")
            main = max(self.history)[1] if self.history else None
            rows = [{"name": "main", "snapshot_id": main}] + [
                {"name": n, "snapshot_id": s} for n, s in self.tags.items()]
        elif query.endswith(".history"):
            rows = [{"t": t.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3], "snapshot_id": s} for t, s in self.history]
        elif query.startswith("ALTER TABLE"):
            m = re.search(r"CREATE TAG IF NOT EXISTS `(\w+)` AS OF VERSION (\d+)", query)
            self.tags.setdefault(m.group(1), int(m.group(2)))
        return type("Result", (), {"collect": lambda _self: rows})()


HISTORY = [(dt.datetime(2026, 12, 1, 5, 4, 29), 111),     # first build
           (dt.datetime(2026, 12, 1, 5, 22, 5), 222),     # current when the report's queries were pinned
           (dt.datetime(2026, 12, 6, 21, 27, 47), 333),
           (dt.datetime(2026, 12, 7, 10, 15, 41), 444)]


def test_snapshot_at_picks_the_version_current_at_that_moment():
    assert versions.snapshot_at(HISTORY, dt.datetime(2026, 12, 1, 5, 22, 37)) == 222
    assert versions.snapshot_at(HISTORY, dt.datetime(2026, 12, 1, 5, 22, 5)) == 222   # made at that instant
    assert versions.snapshot_at(HISTORY, dt.datetime(2026, 11, 30)) is None           # table did not exist


def test_report_versions_use_the_pinned_times():
    assert versions.report_as_of("agency_fy") == dt.datetime(2026, 12, 1, 5, 22, 37, 357000)
    assert versions.report_as_of("contract_risk_predictions") == dt.datetime(2026, 12, 4)


def test_expire_keeps_the_last_36_hours_and_the_current_version():
    assert versions.expire_cutoff(dt.datetime(2026, 12, 8, 11, 0)) == "2026-12-06 23:00:00"
    sql = versions.expire_sql("glue_catalog", "fedspend_gold.agency_fy", "2026-12-06 23:00:00")
    assert sql == ("CALL glue_catalog.system.expire_snapshots(table => 'fedspend_gold.agency_fy', "
                   "older_than => TIMESTAMP '2026-12-06 23:00:00', retain_last => 1)")


def test_tag_sql_names_the_exact_version():
    assert versions.tag_sql(T, "report_2026_12", 222) == \
        f"ALTER TABLE {T} CREATE TAG IF NOT EXISTS `report_2026_12` AS OF VERSION 222"


def test_protect_tags_the_report_version_once():
    lake = FakeIceberg(HISTORY)
    refs = versions.protect(lake, T, "agency_fy")
    assert refs[versions.REPORT_TAG] == 222
    versions.protect(lake, T, "agency_fy")
    assert sum(s.startswith("ALTER TABLE") for s in lake.statements) == 1


def test_protect_skips_a_new_table_and_one_built_after_the_report():
    assert versions.protect(FakeIceberg(exists=False), T, "agency_fy") == {}
    later = FakeIceberg([(dt.datetime(2026, 12, 7), 555)])
    assert versions.REPORT_TAG not in versions.protect(later, T, "agency_fy")


def test_tags_survive_a_replace_even_if_iceberg_drops_them():
    lake = FakeIceberg(HISTORY, replace_drops_tags=True)
    before = versions.protect(lake, T, "agency_fy")
    lake.replace()
    versions.restore_tags(lake, T, before)
    assert lake.tags == {versions.REPORT_TAG: 222}


def test_restore_fails_loudly_when_a_tag_cannot_be_kept():
    class Stubborn(FakeIceberg):
        def sql(self, query):
            if query.startswith("ALTER TABLE"):
                return type("Result", (), {"collect": lambda _self: []})()   # tag silently not created
            return super().sql(query)

    lake = Stubborn(HISTORY, tags={versions.REPORT_TAG: 222}, replace_drops_tags=True)
    before = versions.refs(lake, T)
    lake.replace()
    with pytest.raises(RuntimeError, match="not expiring anything"):
        versions.restore_tags(lake, T, before)


def test_refs_re_raises_errors_other_than_a_missing_table():
    class Broken(FakeIceberg):
        def sql(self, query):
            raise RuntimeError("AccessDenied")

    with pytest.raises(RuntimeError, match="AccessDenied"):
        versions.refs(Broken(), T)
