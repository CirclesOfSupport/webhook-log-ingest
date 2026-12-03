"""run_ingest: oldest first in both modes, stored rows skipped, collisions refused, unique
staging names (synthetic rows, no network, no BigQuery)."""
import datetime as dt
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import textit_webhook_ingest as ing  # noqa: E402


class FakeResp:
    text = "<html></html>"

    def raise_for_status(self):
        return None


class FakeSession:
    def __init__(self):
        self.fetched = []

    def get(self, url, timeout=30):
        self.fetched.append(url)
        return FakeResp()


class FakeRow:
    def __init__(self, n, d):
        self.n, self.d = n, d


class FakeQuery:
    def __init__(self, rows):
        self.rows = rows

    def result(self):
        return self.rows


class FakeClient:
    def __init__(self):
        self.merged = []

    def query(self, sql):
        n = len(self.merged)
        return FakeQuery([FakeRow(n, n)])


def uuid_for(i):
    return f"00000000-0000-7000-8000-{i:012d}"


def rows(ids):
    t = dt.datetime(2026, 12, 3, tzinfo=dt.timezone.utc)
    return [{"httplog_id": i, "log_uuid": uuid_for(i), "detail_path": f"/flow/webhooks/{uuid_for(i)}/",
             "fired_at": t, "status_code": 200} for i in ids]


def run(monkeypatch, list_ids, stored, backfill, stored_uuid=None):
    client = FakeClient()
    session = FakeSession()
    monkeypatch.setattr(ing, "bq_client", lambda: client)
    monkeypatch.setattr(ing, "get_stored",
                        lambda c, lo, hi: {i: (stored_uuid or {}).get(i, uuid_for(i)) for i in stored})
    monkeypatch.setattr(ing, "parse_detail", lambda html, hid: {"httplog_id": hid})
    monkeypatch.setattr(ing, "DETAIL_DELAY_SEC", 0)

    def merge(c, table, batch, schema, cols):
        if table == ing.T_LOG:
            client.merged.extend(r["httplog_id"] for r in batch)
        return len(batch)

    monkeypatch.setattr(ing, "merge_rows", merge)
    ing.run_ingest(session, rows(list_ids), "https://example", 10, backfill=backfill)
    return [int(u.rstrip("/").split("-")[-1]) for u in session.fetched], client.merged


def test_backfill_fetches_oldest_first(monkeypatch):
    fetched, merged = run(monkeypatch, [109, 108, 107, 106, 105, 104], {108, 105}, backfill=True)
    assert fetched == [104, 106, 107, 109]
    assert sorted(merged) == [104, 106, 107, 109]


def test_incremental_fetches_oldest_first_and_skips_stored(monkeypatch):
    # the page window reaches below the watermark (the lookback); stored rows are skipped
    fetched, merged = run(monkeypatch, [109, 108, 107, 106, 105], {107, 105}, backfill=False)
    assert fetched == [106, 108, 109]


def test_detail_comes_from_the_rows_own_link(monkeypatch):
    client = FakeClient()
    session = FakeSession()
    monkeypatch.setattr(ing, "bq_client", lambda: client)
    monkeypatch.setattr(ing, "get_stored", lambda c, lo, hi: {})
    monkeypatch.setattr(ing, "parse_detail", lambda html, hid: {"httplog_id": hid})
    monkeypatch.setattr(ing, "merge_rows", lambda c, t, b, s, u: len(b))
    monkeypatch.setattr(ing, "DETAIL_DELAY_SEC", 0)
    ing.run_ingest(session, rows([5]), "https://textit.com", 10)
    assert session.fetched == [f"https://textit.com/flow/webhooks/{uuid_for(5)}/"]


def test_stored_id_with_another_call_fails_loud(monkeypatch):
    with pytest.raises(ing.IngestAborted, match="INTEGRITY FAILURE"):
        run(monkeypatch, [109, 108], {108}, backfill=True, stored_uuid={108: uuid_for(999)})


class StagingClient:
    def __init__(self):
        self.created, self.sql = [], []

    def create_table(self, t):
        self.created.append(t.table_id)

    def load_table_from_json(self, rows, tmp_id, job_config=None):
        self.loaded = rows
        return FakeQuery([])

    def query(self, sql):
        self.sql.append(sql)
        return FakeQuery([])

    def delete_table(self, tmp_id, not_found_ok=False):
        pass


def test_staging_names_are_unique_within_a_second(monkeypatch):
    monkeypatch.setattr(ing.time, "time", lambda: 1794859497.0)
    c = StagingClient()
    batch = [{"httplog_id": 1, "log_uuid": uuid_for(1)}]
    ing.merge_rows(c, ing.T_LOG, batch, ing.LOG_SCHEMA, ing.LOG_UPDATE_COLS)
    ing.merge_rows(c, ing.T_LOG, batch, ing.LOG_SCHEMA, ing.LOG_UPDATE_COLS)
    assert len(set(c.created)) == 2
    assert all(t.startswith("_tmp_webhook_log_1794859497_") for t in c.created)
    assert "`log_uuid`" in c.sql[0] and "T.`log_uuid` = S.`log_uuid`" in c.sql[0]


def test_batch_collision_fails_loud():
    c = StagingClient()
    batch = [{"httplog_id": 1, "log_uuid": uuid_for(1)}, {"httplog_id": 1, "log_uuid": uuid_for(2)}]
    with pytest.raises(ing.IngestAborted, match="INTEGRITY FAILURE"):
        ing.merge_rows(c, ing.T_LOG, batch, ing.LOG_SCHEMA, ing.LOG_UPDATE_COLS)


def test_batch_page_drift_duplicate_still_deduped():
    c = StagingClient()
    batch = [{"httplog_id": 1, "log_uuid": uuid_for(1)}, {"httplog_id": 1, "log_uuid": uuid_for(1)}]
    assert ing.merge_rows(c, ing.T_LOG, batch, ing.LOG_SCHEMA, ing.LOG_UPDATE_COLS) == 1


class SqlClient:
    def __init__(self):
        self.sql = None

    def query(self, sql):
        self.sql = sql
        return FakeQuery([])


def test_stored_check_prunes_by_date_for_new_ids_only():
    c = SqlClient()
    lo = 1_796_305_261_566 << 15
    ing.get_stored(c, lo, lo + 99)
    assert c.sql.count("TIMESTAMP_MILLIS(1796305261566)") == 2
    ing.get_stored(c, 100, 200)
    assert "TIMESTAMP_MILLIS" not in c.sql and "webhook_log_detail" in c.sql
