"""The /flow/webhooks/ list: rows, cursor, derived ids, 404 meaning (synthetic pages, no network)."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

import textit_webhook_failures as tw  # noqa: E402
from fakes import BASE_MS, PagedSession, Resp, list_page, row_html, utc, v7  # noqa: E402


def test_rows_parse_from_the_template_layout():
    a, b = v7(BASE_MS + 2, 5, 9), v7(BASE_MS + 1)
    html = list_page([], next_after=b, rows=[
        row_html(a, status="200", elapsed="1,234ms"),
        row_html(b, status="--", elapsed="--", flow=None, warning=True),
    ])
    rows, nxt = tw.parse_rows(html)
    assert nxt == b
    assert [r["log_uuid"] for r in rows] == [a, b]
    assert rows[0]["status_code"] == 200 and rows[0]["elapsed_ms"] == 1234
    assert rows[0]["flow_name"] == "LIVE: Test Flow"
    assert rows[0]["flow_uuid"] == "11111111-2222-4333-8444-555555555555"
    assert rows[0]["webhook_url"] == "https://example.run.app/write"
    assert rows[0]["detail_path"] == f"/flow/webhooks/{a}/"
    assert rows[1]["status_code"] is None and rows[1]["elapsed_ms"] is None
    assert rows[1]["flow_name"] == "" and rows[1]["flow_uuid"] == ""
    assert rows[0]["fired_at"] == tw.fired_at_from_uuid(a)
    assert rows[0]["httplog_id"] > rows[1]["httplog_id"]


def test_last_page_has_no_cursor():
    rows, nxt = tw.parse_rows(list_page([v7(BASE_MS)]))
    assert len(rows) == 1 and nxt is None


def test_empty_log_row_is_not_a_row():
    rows, nxt = tw.parse_rows(list_page([]))
    assert rows == [] and nxt is None


def test_non_v7_row_fails_loud():
    v4 = "0b8f6a2e-4d3c-4b2a-9e1f-123456789abc"
    with pytest.raises(tw.ParserStale):
        tw.parse_rows(list_page([v4]))


def test_old_layout_row_fails_loud():
    html = list_page([], rows=["<tr><td><a href='/httplog/read/123/'>u</a></td><td>200</td>"
                               "<td>5ms</td><td></td><td>t</td></tr>"])
    with pytest.raises(tw.ParserStale):
        tw.parse_rows(html)


def test_cursor_without_after_fails_loud():
    html = list_page([v7(BASE_MS)]).replace('<div class="disabled"><temba-icon name="arrow_right">',
                                            '<a href="/flow/webhooks/?page=2"><temba-icon name="arrow_right">')
    with pytest.raises(tw.ParserStale):
        tw.parse_rows(html)


def test_derived_id_layout():
    # gocommon's own test vector: 01910efd-5890-71e2-... is 2024-08-01 17:29:30 UTC
    u = "01910efd-5890-71e2-98c7-1f0d5859f77e"
    assert tw.fired_at_from_uuid(u).replace(microsecond=0) == utc(2024, 8, 1, 17, 29, 30)
    n = int(u.replace("-", ""), 16)
    hid = tw.derive_httplog_id(u)
    assert hid >> 15 == n >> 80                    # milliseconds
    assert (hid >> 3) & 0xFFF == (n >> 64) & 0xFFF  # rand_a
    assert hid & 0x7 == (n >> 59) & 0x7            # top 3 bits of rand_b
    assert tw.OLD_ID_MAX < hid < 2 ** 63


def test_derived_id_keeps_list_order():
    us = [v7(BASE_MS + ms, ra, rb) for ms, ra, rb in
          [(0, 0, 0), (0, 0, 1 << 59), (0, 1, 0), (1, 0, 0), (1, 4095, (1 << 62) - 1), (2, 0, 0)]]
    ids = [tw.derive_httplog_id(u) for u in us]
    assert ids == sorted(ids) and sorted(us) == us
    assert len(set(ids)) == len(ids)


def test_first_page_404_is_a_dead_cookie():
    s = PagedSession([], overrides={tw.page_url(None): Resp(404, "Not Found")})
    with pytest.raises(tw.CookieError):
        tw.get_page(s, None)


def test_login_redirect_is_a_dead_cookie():
    login = Resp(200, '<form><input type="password" name="password"></form>',
                 url="https://textit.com/accounts/login/?next=/flow/webhooks/")
    s = PagedSession([], overrides={tw.page_url(None): login})
    with pytest.raises(tw.CookieError):
        tw.get_page(s, None)


def test_later_404_with_first_page_up_is_a_paging_error():
    us = [v7(BASE_MS + i) for i in range(5, 0, -1)]
    s = PagedSession(us, overrides={tw.page_url(us[2]): Resp(404, "Not Found")})
    with pytest.raises(tw.PagingError):
        tw.get_page(s, us[2])


def test_later_404_with_first_page_down_is_a_dead_cookie():
    us = [v7(BASE_MS + i) for i in range(5, 0, -1)]
    s = PagedSession(us, overrides={tw.page_url(us[2]): Resp(404, "Not Found"),
                                    tw.page_url(None): Resp(404, "Not Found")})
    with pytest.raises(tw.CookieError):
        tw.get_page(s, us[2])


def test_live_time_cell_gives_microseconds():
    # TextIt's live page: <temba-date value="..."> 0-1 ms after the UUID's milliseconds
    u = v7(1_796_305_261_566, 1)
    cell = '<temba-date value="2026-12-03T13:41:01.566244+00:00" display="datetime"></temba-date>'
    rows, _ = tw.parse_rows(list_page([], rows=[row_html(u, time_cell=cell)]))
    assert rows[0]["fired_at"] == utc(2026, 12, 3, 13, 41, 1, 566244)
    assert tw.fired_at_from_uuid(u) == utc(2026, 12, 3, 13, 41, 1, 566000)


def test_time_cell_far_from_the_uuid_fails_loud():
    u = v7(1_796_305_261_566, 1)
    cell = '<temba-date value="2026-12-03T15:41:01.566244+00:00"></temba-date>'
    with pytest.raises(tw.ParserStale):
        tw.parse_rows(list_page([], rows=[row_html(u, time_cell=cell)]))
