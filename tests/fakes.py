"""Synthetic TextIt webhook-log pages and fakes shared by the tests (no network, no BigQuery)."""
import datetime as dt
import uuid

BASE_MS = 1_764_806_400_000  # 2025-12-04T00:00:00Z


def v7(ms, rand_a=0, rand_b=0):
    """A UUID v7 with the given milliseconds and random parts."""
    n = (ms << 80) | (0x7 << 76) | ((rand_a & 0xFFF) << 64) | (0b10 << 62) | (rand_b & ((1 << 62) - 1))
    return str(uuid.UUID(int=n))


def ms_of(when):
    return int(when.timestamp() * 1000)


def row_html(u, status="200", elapsed="1,234ms", flow=("LIVE: Test Flow", "11111111-2222-4333-8444-555555555555"),
             url="https://example.run.app/write", warning=False, time_cell="December 2, 2026 14:00"):
    flow_td = ""
    if flow:
        flow_td = (f"<a href='/flow/editor/{flow[1]}/'>\n<temba-label type=\"flow\" primary clickable>\n"
                   f"{flow[0]}\n</temba-label>\n</a>")
    return (f'<tr class="{"warning" if warning else ""}">'
            f"<td class=\"clickable\"><a href='/flow/webhooks/{u}/' class=\"linked\">{url}</a></td>"
            f"<td class=\"clickable\"><a href='/flow/webhooks/{u}/' class=\"linked\">{status}</a></td>"
            f'<td class="whitespace-nowrap">\n{elapsed}\n</td>'
            f'<td class="clickable">{flow_td}</td>'
            f'<td class="text-right whitespace-nowrap">{time_cell}</td></tr>')


def list_page(uuids, next_after=None, rows=None):
    """A page shaped like RapidPro templates/flows/flow_webhooks.html + short_pagination.html."""
    body = "".join(rows if rows is not None else [row_html(u) for u in uuids])
    if not body:
        body = '<tr><td colspan="99" class="text-center">No webhook calls yet</td></tr>'
    nxt = (f'<a href="/flow/webhooks/?after={next_after}" class="linked"><temba-icon name="arrow_right"></temba-icon></a>'
           if next_after else '<div class="disabled"><temba-icon name="arrow_right"></temba-icon></div>')
    return ('<html><body><div class="mt-4"><div class="paging flex"><div class="paging-controls">'
            '<div class="paging-previous mr-2"><div class="disabled"></div></div>'
            f'<div class="paging-next">{nxt}</div></div></div></div>'
            '<div class="flex-grow"><table class="list lined header scrolled"><thead><tr>'
            '<th>URL</th><th>Status</th><th>Elapsed</th><th>Flow</th><th>Time</th></tr></thead>'
            f'<tbody>{body}</tbody></table></div></body></html>')


class Resp:
    def __init__(self, status_code=200, text="", url="https://textit.com/flow/webhooks/"):
        self.status_code, self.text, self.url, self.headers = status_code, text, url, {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class PagedSession:
    """Serves a newest-first list of UUIDs in pages of `size`, cursor-paged by ?after=."""

    def __init__(self, uuids, size=3, overrides=None):
        self.uuids, self.size, self.overrides = list(uuids), size, overrides or {}
        self.gets = []

    def get(self, url, timeout=30):
        self.gets.append(url)
        if url in self.overrides:
            return self.overrides[url]
        after = url.split("after=")[1] if "after=" in url else None
        start = self.uuids.index(after) + 1 if after else 0
        chunk = self.uuids[start:start + self.size]
        nxt = chunk[-1] if start + self.size < len(self.uuids) else None
        return Resp(text=list_page(chunk, nxt), url=url)


def utc(*a):
    return dt.datetime(*a, tzinfo=dt.timezone.utc)
