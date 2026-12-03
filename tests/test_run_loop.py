"""/run paging: floor, watermark less lookback, end of log, 404s, repeated cursor (fakes only)."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

import main  # noqa: E402
import textit_webhook_failures as tw  # noqa: E402
from fakes import PagedSession, Resp, ms_of, utc, v7  # noqa: E402

FLOOR = utc(2026, 12, 2, 20, 0, 32, 208601)


def setup(monkeypatch, uuids, watermark, size=3, overrides=None):
    session = PagedSession(uuids, size=size, overrides=overrides)
    got = {}
    monkeypatch.setattr(main, "make_session", lambda: session)
    monkeypatch.setattr(main, "get_watermark", lambda c: watermark)
    monkeypatch.setattr(main, "bq_client", lambda: None)
    monkeypatch.setattr(main, "FIRED_AT_FLOOR", FLOOR)

    def fake_ingest(sess, rows, base, max_pages, dry_run=False, backfill=False):
        got["rows"], got["backfill"] = rows, backfill

    monkeypatch.setattr(main, "run_ingest", fake_ingest)
    return session, got


def post(body=None):
    with main.app.test_client() as c:
        r = c.post("/run", json=body or {})
        return r.status_code, r.get_json()


def minutes_after_floor(*mins):
    return [v7(ms_of(FLOOR) + int(m * 60_000), 7) for m in mins]


def test_first_runs_stop_at_the_floor(monkeypatch):
    # old integer watermark: the floor is the stop; rows at or before it are not ingested
    us = minutes_after_floor(50, 40, 30, 20, 10) + [v7(ms_of(FLOOR) - 1000), v7(ms_of(FLOOR) - 5000)]
    session, got = setup(monkeypatch, us, watermark=134_796_071)
    code, body = post()
    assert code == 200, body
    assert {r["log_uuid"] for r in got["rows"]} == set(us[:5])
    assert all(r["fired_at"] > FLOOR for r in got["rows"])
    assert body["pages"] == 2 and body["rows_scanned"] == 6
    assert not any("after=" + us[-1] in g for g in session.gets)


def test_incremental_pages_down_to_watermark_less_lookback(monkeypatch):
    us = minutes_after_floor(300, 250, 200, 190, 180, 160, 150, 120, 100)
    wm = tw.derive_httplog_id(us[2])               # stored up to minute 200
    monkeypatch.setattr(main, "LOOKBACK_MINUTES", 30)
    session, got = setup(monkeypatch, us, watermark=wm)
    code, body = post()
    assert code == 200, body
    # stop id = minute 170: pages 1 (300-200), 2 (190-160) reach it; page 3 not read
    assert body["pages"] == 2
    assert {r["log_uuid"] for r in got["rows"]} == set(us[:6])


def test_end_of_log_is_the_page_without_a_next_link(monkeypatch):
    us = minutes_after_floor(30, 20, 10, 5)
    session, got = setup(monkeypatch, us, watermark=None)
    code, body = post({"backfill": True, "max_pages": 50})
    assert code == 200 and body["pages"] == 2 and len(got["rows"]) == 4


def test_first_page_404_fails_loud_as_cookie_expired(monkeypatch):
    session, got = setup(monkeypatch, [], watermark=1,
                         overrides={tw.page_url(None): Resp(404, "Not Found")})
    code, body = post()
    assert code == 500 and body["reason"] == "cookie_expired"
    assert "rows" not in got


def test_later_404_fails_loud_not_end_of_log(monkeypatch):
    us = minutes_after_floor(50, 40, 30, 20, 10)
    session, got = setup(monkeypatch, us, watermark=None,
                         overrides={tw.page_url(us[2]): Resp(404, "Not Found")})
    code, body = post({"backfill": True})
    assert code == 500 and body["reason"] == "parser_stale"
    assert "rows" not in got


def test_repeated_cursor_fails_loud(monkeypatch):
    from fakes import list_page
    us = minutes_after_floor(50, 40, 30, 20)
    loop = Resp(text=list_page(us[2:4], next_after=us[1]))
    session, got = setup(monkeypatch, us, watermark=None, size=2,
                         overrides={tw.page_url(us[1]): loop})
    code, body = post({"backfill": True, "max_pages": 10})
    assert code == 500 and body["reason"] == "parser_stale"


def test_page_one_empty_still_fails_loud(monkeypatch):
    session, got = setup(monkeypatch, [], watermark=1)
    code, body = post()
    assert code == 500 and body["reason"] == "cookie_expired"
