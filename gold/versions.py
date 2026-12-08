"""Iceberg version housekeeping for gold tables.

Every rebuild writes a full new version of a table (`createOrReplace`). Kept forever, that grows
storage by a full copy of each table per night. So after a run whose checks all passed:
- versions younger than KEEP_HOURS stay (tonight's and last night's, so a bad night can be undone);
- versions with a protected tag stay forever (the report's numbers come from those);
- everything else is expired, and Iceberg deletes the data files only those versions used.

Tags: the report's numbers were computed on the versions current at REPORT_AS_OF. `protect()` tags
that version (once) before each write, and `restore_tags()` re-creates a tag if a replace ever drops it.
Expired history can no longer be found by time (`FOR TIMESTAMP AS OF`), so the report queries pin
the tagged versions by id (`FOR VERSION AS OF <snapshot_id>`; ids are in `"<table>$refs"`).
"""
import datetime as dt

KEEP_HOURS = 36  # a nightly run happens ~24 h after the last, so this keeps tonight + last night
REPORT_TAG = "report_2026_12"
REPORT_AS_OF = "2026-12-01 05:22:37.357"  # UTC; the time the report's gold queries were pinned to
REPORT_AS_OF_BY_TABLE = {"contract_risk_predictions": "2026-12-04 00:00:00"}  # ML run of 2026-12-03


def report_as_of(short_name: str) -> dt.datetime:
    text = REPORT_AS_OF_BY_TABLE.get(short_name, REPORT_AS_OF)
    return dt.datetime.fromisoformat(text)


def snapshot_at(history: list, as_of: dt.datetime):
    """Snapshot id that was current at `as_of`, from (made_current_at, snapshot_id) rows; None if none."""
    earlier = [(t, sid) for t, sid in history if t <= as_of]
    return max(earlier)[1] if earlier else None


def expire_cutoff(now: dt.datetime, keep_hours: int = KEEP_HOURS) -> str:
    return (now - dt.timedelta(hours=keep_hours)).strftime("%Y-%m-%d %H:%M:%S")


def tag_sql(table: str, tag: str, snapshot_id: int) -> str:
    return f"ALTER TABLE {table} CREATE TAG IF NOT EXISTS `{tag}` AS OF VERSION {int(snapshot_id)}"


def expire_sql(catalog: str, table_ident: str, older_than: str) -> str:
    # retain_last => 1 keeps the current version even if it is older than the cutoff
    return (f"CALL {catalog}.system.expire_snapshots(table => '{table_ident}', "
            f"older_than => TIMESTAMP '{older_than}', retain_last => 1)")


# ---------------------------------------------------------------- Spark (Iceberg) calls
def refs(spark, table: str) -> dict:
    """Tag/branch name -> snapshot id; {} if the table does not exist yet."""
    try:
        rows = spark.sql(f"SELECT name, snapshot_id FROM {table}.refs").collect()
        return {r["name"]: r["snapshot_id"] for r in rows}
    except Exception as e:  # noqa: BLE001 - a missing table raises AnalysisException
        if "not found" in str(e).lower() or "cannot be found" in str(e).lower():
            return {}
        raise


def protect(spark, table: str, short_name: str) -> dict:
    """Tag the report's version of `table` if it exists and is not tagged yet. Returns the table's refs."""
    current = refs(spark, table)
    if not current or REPORT_TAG in current:
        return current
    # format in SQL (session time zone is UTC) so the driver's own time zone never shifts the times
    query = (f"SELECT date_format(made_current_at, 'yyyy-MM-dd HH:mm:ss.SSS') AS t, snapshot_id "
             f"FROM {table}.history")
    history = [(dt.datetime.fromisoformat(r["t"]), r["snapshot_id"]) for r in spark.sql(query).collect()]
    sid = snapshot_at(history, report_as_of(short_name))
    if sid is not None:
        spark.sql(tag_sql(table, REPORT_TAG, sid))
    return refs(spark, table)


def restore_tags(spark, table: str, before: dict):
    """After a replace: re-create any tag that was there before (its snapshot is still kept until expiry)."""
    after = refs(spark, table)
    for name, sid in before.items():
        if name != "main" and name not in after:
            spark.sql(tag_sql(table, name, sid))
    missing = [n for n in before if n != "main" and n not in refs(spark, table)]
    if missing:
        raise RuntimeError(f"{table}: tags {missing} could not be kept; not expiring anything")


def expire(spark, catalog: str, table_ident: str, now: dt.datetime = None):
    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    return spark.sql(expire_sql(catalog, table_ident, expire_cutoff(now))).collect()
