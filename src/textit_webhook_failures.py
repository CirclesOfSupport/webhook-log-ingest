"""
textit_webhook_failures.py

Pulls TextIt's UI webhook log (textit.com/flow/webhooks/) -- the ONLY
source of webhook status codes + elapsed times. From 2026-12-02 TextIt keeps
webhook calls in a new store: each call is keyed by a UUID v7 (no integer id),
the list is paged by ?after=<uuid of the last row>, and calls expire after 7
days. The old /httplog/webhooks/ list is gone (404 for everyone). The API does not expose it
(TESTED 2026-07-11: the workspace advertises 24 endpoints; http_logs and
webhook_events both 404). So we page the authenticated HTML console and parse it.

AUTH: an authenticated console page, not the API. Needs a logged-in browser
session cookie, which a HUMAN captures (DevTools > Application > Cookies) and
writes to Secret Manager:

    gcloud secrets versions add textit-session-cookie --data-file=-
    # paste:  sessionid=xxxx; csrftoken=yyyy      then Ctrl-D (or Ctrl-Z, Enter on Windows)

Programmatic login is IMPOSSIBLE (AWS WAF -- see get_cookie()). This manual step
cannot be removed; it can only be relocated, which is what Secret Manager does.

Run modes are unchanged from the local version -- --ingest, --backfill, --dry-run,
--days, --flow, --url, --status-class, etc. See parse_args(). In Cloud Run the job
is invoked by main.py, which supplies the incremental-ingest arguments.
"""
from __future__ import annotations
import argparse, csv, os, re, sys, time, uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse, parse_qs

import requests
from bs4 import BeautifulSoup

BASE = os.getenv("TEXTIT_BASE_URL", "https://textit.com").rstrip("/")
LOG_PATH = "/flow/webhooks/"


def parse_args():
    p = argparse.ArgumentParser(description="Pull + filter TextIt webhook HTTP log")
    p.add_argument("--days", type=int)
    p.add_argument("--since")
    p.add_argument("--flow", action="append", default=[])
    p.add_argument("--flow-uuid", action="append", default=[])
    p.add_argument("--url")
    p.add_argument("--status-class",
                   choices=["non2xx", "4xx", "5xx", "timeout", "all"],
                   default="non2xx")
    p.add_argument("--include-success", action="store_true")
    p.add_argument("--max-pages", type=int, default=1000)
    p.add_argument("--prefix", default="textit_webhook_failures")
    p.add_argument("--verbose", action="store_true")
    # --- BigQuery ingest mode ---
    p.add_argument("--ingest", action="store_true",
                   help="Ingest into BigQuery (OPS.webhook_log + webhook_log_detail) "
                        "instead of writing a CSV. Incremental: stops at the highest "
                        "httplog_id already stored. Idempotent (MERGE).")
    p.add_argument("--backfill", action="store_true",
                   help="With --ingest: page PAST already-stored rows into older history "
                        "instead of stopping at the watermark. Required for the initial "
                        "backfill -- incremental mode is a ceiling and can only move forward. "
                        "Skips the detail fetch for rows already in BQ. Resumable; bounded "
                        "by --max-pages.")
    p.add_argument("--dry-run", action="store_true",
                   help="With --ingest: fetch + parse + mask, print what WOULD be written, "
                        "write NOTHING to BigQuery.")
    return p.parse_args()


class CookieError(RuntimeError):
    """Session cookie missing, empty, or rejected (401/403). Raised (not
    a process exit) so the Flask /run handler catches it and returns a clean
    500 with a structured ingest_failed log line, instead of taking down the
    gunicorn worker."""


def get_cookie() -> str:
    """
    The TextIt session cookie, from Secret Manager.

    WHY SECRET MANAGER AND NOT AN ENV VAR / CREDENTIAL MANAGER:
      1. Windows Credential Manager LOST this credential on 2026-07-13 at ~17:30 --
         not expired, ABSENT. `cmdkey /list` returned `* NONE *` and six consecutive
         hourly runs failed. No audit trail, undiagnosable. Secret Manager does not
         silently drop secrets, and it versions every write.
      2. A Cloud Run env var is PLAINTEXT to anyone with roles/run.viewer via a
         read-only `gcloud run services describe`. This cookie is a live TextIt
         session -- full console access to subscriber PII. It does not go in an env var.

    Reads the LATEST version every run, so refreshing the cookie is a single
    `gcloud secrets versions add` with no redeploy.

    WHY A HUMAN STILL HAS TO REFRESH IT (settled 2026-07-13, do not re-litigate):
      TextIt sits behind AWS WAF bot protection. Programmatic login is IMPOSSIBLE --
      the POST returns 202 with a challenge page requiring JS execution in a real
      browser -- confirmed by two separate login-probe scripts.
      No header, no cookie, no form field gets around it; that is what it exists to
      prevent. When TextIt invalidates the session, this job fails LOUD (exit 2) and
      Logan re-captures. That is the accepted cost.
    """
    # Local/manual override so the job can be run outside GCP against a pasted cookie.
    env = os.getenv("TEXTIT_COOKIE")
    if env:
        return env.strip()

    project = os.getenv("SECRET_PROJECT", "early-alert-responses")
    name = os.getenv("TEXTIT_COOKIE_SECRET", "textit-session-cookie")
    try:
        from google.cloud import secretmanager
        sm = secretmanager.SecretManagerServiceClient()
        path = f"projects/{project}/secrets/{name}/versions/latest"
        return sm.access_secret_version(name=path).payload.data.decode("utf-8").strip()
    except Exception as exc:
        raise CookieError(
            f"Could not read secret '{name}' from Secret Manager: {exc}")


def make_session() -> requests.Session:
    cookie = get_cookie()
    if not cookie:
        raise CookieError(
            "TextIt session cookie is EMPTY. Re-capture it and add a new version: "
            "gcloud secrets versions add textit-session-cookie --data-file=-")
    s = requests.Session()
    s.headers.update({
        "Cookie": cookie.strip(),
        "Accept": "text/html,application/xhtml+xml",
        "User-Agent": "Mozilla/5.0 (textit-webhook-failures-puller)",
        "X-Requested-With": "XMLHttpRequest",  # httplog returns the table fragment
    })
    return s


class PagingError(RuntimeError):
    """A page after the first answered 404 while the first page still loads: TextIt
    rejected a cursor taken from its own next link. The paging contract changed --
    fail loud (reason parser_stale), never read it as the end of the log."""


class ParserStale(RuntimeError):
    """A list row did not carry what the pipeline keys on (a UUID v7 in the row's
    link). Fail loud; never skip rows silently down to zero."""


def page_url(after: str | None) -> str:
    return f"{BASE}{LOG_PATH}" + (f"?after={after}" if after else "")


def _login_or_404(session: requests.Session) -> bool:
    """True if the FIRST page of the log is unreachable now (404 or login page)."""
    r = session.get(page_url(None), timeout=45)
    return r.status_code == 404 or "/accounts/login" in (r.url or "")


def get_page(session: requests.Session, after: str | None = None) -> str:
    """One page of the webhook log, newest first: the first page when `after` is
    None, else the page after the row whose UUID is `after`.

    404 MEANING (2026-12-02): signed out, the old /httplog/webhooks/ answered 404
    (not the login page), and the old code read every 404 as the end of the log, so
    a dead page ended the crawl with nothing scraped and nothing failed. Now:
      - 404 on the FIRST page  -> CookieError (cookie_expired), loud.
      - 404 on a later page    -> re-read the first page: unreachable too ->
                                  CookieError (session died mid-crawl); reachable ->
                                  PagingError (cursor rejected), loud.
    The end of the log is a page with no next link, never a 404.
    """
    label = "first page" if after is None else f"page after {after}"
    url = page_url(after)
    for _ in range(5):
        r = session.get(url, timeout=45)
        if r.status_code == 429:
            wait = int(r.headers.get("Retry-After", "5") or 5)
            time.sleep(wait); continue
        if r.status_code in (401, 403):
            raise CookieError(
                f"HTTP {r.status_code} on the {label} - session cookie is missing "
                f"or expired. Re-capture the cookie into Secret Manager.")
        if r.status_code == 404:
            if after is None or _login_or_404(session):
                raise CookieError(
                    f"HTTP 404 on the {label} of {LOG_PATH} - the session cookie "
                    f"is missing or expired (signed out, TextIt answers 404 or the "
                    f"login page). Re-capture the cookie into Secret Manager.")
            raise PagingError(
                f"HTTP 404 on the {label} while the first page still loads -- TextIt "
                f"rejected a cursor taken from its own next link. The paging has "
                f"changed; the parser is stale. Fix it before re-running.")
        r.raise_for_status()

        # THE 200-LOGIN-PAGE TRAP.
        #
        # A dead/expired cookie does NOT get a 401/403 here. Signed out, TextIt
        # redirects /flow/webhooks/ to /accounts/login/?next=... (read 2026-12-03),
        # which requests follows to a 200 LOGIN PAGE. Without this check,
        # parse_rows() finds no table.list, returns zero rows, and the caller reads
        # that as "nothing new -> success". (Found in production 2026-07-14: /run
        # returned success with 0 scanned while the table was 11h stale.)
        body_l = r.text.lower()
        has_log_table = ('class="list' in body_l) or ("class='list" in body_l)
        looks_like_login = (
            "/accounts/login" in (r.url or "")
            or 'name="password"' in body_l
            or 'type="password"' in body_l
            or "/users/login" in body_l
            or 'id="id_username"' in body_l
        )
        if "/accounts/login" in (r.url or "") or (looks_like_login and not has_log_table):
            raise CookieError(
                f"HTTP 200 on the {label} but TextIt returned the LOGIN PAGE, not "
                f"the webhook log -- the session cookie is expired or invalid. "
                f"Re-capture it into Secret Manager (textit-session-cookie).")

        return r.text
    raise RuntimeError(f"Repeated 429s on the {label}")


ELAPSED_RE = re.compile(r"([\d,]+)\s*ms")
LOG_UUID_RE = re.compile(r"/flow/webhooks/([0-9a-fA-F-]{36})/")

# The row key. TextIt's new store keys each call by a UUID v7 (mailroom's event
# UUID). httplog_id is kept for every consumer (API, watch, health reads, the
# webhook_log <-> webhook_log_detail join) by deriving a positive INT64 from it:
#     milliseconds << 15  |  rand_a (12 bits, sub-millisecond)  << 3  |  top 3 bits of rand_b
# It rises with time like the UUID itself (same order as TextIt's list), and every
# new id (~5.8e16 in 2026) sits far above every old integer id (max 134,796,071),
# so MAX(httplog_id) stays the incremental watermark. Ids are NOT contiguous:
# gap checks are by time (gap_hours), not by id.
OLD_ID_MAX = 134_796_071


def parse_log_uuid(value: str) -> uuid.UUID:
    """A UUID v7 or ParserStale. Never a silent skip."""
    try:
        u = uuid.UUID(value)
    except (ValueError, TypeError, AttributeError):
        raise ParserStale(f"not a UUID: {value!r} -- the parser is stale")
    if u.version != 7:
        raise ParserStale(f"not a UUID v7 (version {u.version}): {value} -- the parser is stale")
    return u


def derive_httplog_id(log_uuid: str) -> int:
    n = parse_log_uuid(log_uuid).int
    ms = n >> 80
    rand_a = (n >> 64) & 0xFFF
    rand_b_top3 = (n >> 59) & 0x7      # the 3 bits after the 2 variant bits
    return (ms << 15) | (rand_a << 3) | rand_b_top3


def fired_at_from_uuid(log_uuid: str) -> datetime:
    """Creation time of TextIt's log record (the UUID v7's milliseconds), UTC."""
    ms = parse_log_uuid(log_uuid).int >> 80
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def httplog_id_from_path(detail_path: str) -> int | None:
    """'/flow/webhooks/<uuid v7>/' -> derived httplog_id (see derive_httplog_id)."""
    m = LOG_UUID_RE.search(detail_path or "")
    return derive_httplog_id(m.group(1)) if m else None


def next_after(soup) -> str | None:
    """The page's own next-page cursor (div.paging-next a ?after=<uuid>), or None on
    the last page (TextIt renders no link there)."""
    nxt = soup.select_one("div.paging-next a[href]")
    if nxt is None:
        return None
    vals = parse_qs(urlparse(nxt["href"]).query).get("after")
    if not vals:
        raise ParserStale(f"next link without an after= cursor: {nxt['href']!r} -- the parser is stale")
    return str(parse_log_uuid(vals[0]))


def parse_rows(html: str) -> tuple[list[dict], str | None]:
    """Return (rows, next_after). next_after is None on the last page.

    Layout (RapidPro templates/flows/flow_webhooks.html, 2026-12-02): table.list,
    columns URL / Status / Elapsed / Flow / Time; the URL and Status cells link
    /flow/webhooks/<uuid>/; the flow cell links /flow/editor/<uuid>/ (absent when
    the flow is deleted); the URL text is cut at 128 characters, as in the old
    log. Time is <temba-date value="ISO"> on TextIt's live page (the template in
    RapidPro's source renders plain text; both handled). A row without a UUID v7
    link raises ParserStale."""
    soup = BeautifulSoup(html, "html.parser")

    rows = []
    table = soup.find("table", class_="list")
    body = table.find("tbody") if table else None
    if body is None:
        return rows, None

    for tr in body.find_all("tr"):
        tds = tr.find_all("td")
        if len(tds) < 5:
            continue  # the "No webhook calls yet" row
        # URL + detail link (col 0)
        url_a = tds[0].find("a")
        webhook_url = url_a.get_text(strip=True) if url_a else tds[0].get_text(strip=True)
        detail_href = url_a["href"] if (url_a and url_a.has_attr("href")) else ""
        m = LOG_UUID_RE.search(detail_href)
        if not m:
            raise ParserStale(f"row link {detail_href!r} carries no /flow/webhooks/<uuid>/ -- the parser is stale")
        log_uuid = str(parse_log_uuid(m.group(1)))
        # Status (col 1) -- '--' when there was no response
        status_txt = tds[1].get_text(strip=True)
        status_code = int(status_txt) if status_txt.isdigit() else None
        # Elapsed (col 2) -- '1,234ms' or '--'
        em = ELAPSED_RE.search(tds[2].get_text())
        elapsed_ms = int(em.group(1).replace(",", "")) if em else None
        # Flow name + editor uuid (col 3)
        flow_a = tds[3].find("a")
        flow_name = tds[3].get_text(strip=True)
        flow_uuid = ""
        if flow_a and flow_a.has_attr("href"):
            fm = re.search(r"/flow/editor/([0-9a-f-]{36})/", flow_a["href"])
            if fm:
                flow_uuid = fm.group(1)
        # Time (col 4): TextIt's live page carries <temba-date value="<ISO, microseconds>">,
        # the call's created_on (read 2026-12-03: it equals the UUID's milliseconds plus
        # 0-1 ms on all 50 rows of a page). Use it; fall back to the UUID's milliseconds.
        # A value far from the UUID time means the cell is not what it was: fail loud.
        fired = fired_at_from_uuid(log_uuid)
        td = tds[4].find("temba-date")
        if td is not None and td.has_attr("value"):
            try:
                shown = parse_iso(td["value"])
            except ValueError:
                raise ParserStale(f"Time cell value {td['value']!r} is not ISO -- the parser is stale")
            if abs((shown - fired).total_seconds()) > 60:
                raise ParserStale(f"Time cell {td['value']} is not the time of call {log_uuid} -- the parser is stale")
            fired = shown

        rows.append({
            "fired_at": fired,
            "time_utc": fired.isoformat(),
            "status": status_txt,          # keep raw ('--' preserved)
            "status_code": status_code,    # int or None (None == no response)
            "elapsed_ms": elapsed_ms,
            "webhook_url": webhook_url,
            "flow_name": flow_name,
            "flow_uuid": flow_uuid,
            "detail_path": detail_href,    # /flow/webhooks/<uuid>/ for drill-in
            "log_uuid": log_uuid,
            "httplog_id": derive_httplog_id(log_uuid),
        })
    return rows, next_after(soup)


def is_failure(row: dict, status_class: str) -> bool:
    code = row["status_code"]
    timed_out = (code is None)  # '--' / no response
    if status_class == "all":
        return True
    if status_class == "timeout":
        return timed_out
    if status_class == "4xx":
        return code is not None and 400 <= code <= 499
    if status_class == "5xx":
        return code is not None and 500 <= code <= 599
    # non2xx (default): timeouts + anything outside 200-299
    if timed_out:
        return True
    return not (200 <= code <= 299)


def parse_iso(s: str) -> datetime:
    s = s.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def row_time(row: dict) -> datetime | None:
    try:
        return parse_iso(row["time_utc"])
    except Exception:
        return None


def main():
    args = parse_args()
    session = make_session()

    # --ingest captures EVERY webhook fire, not just failures (scope decision
    # 2026-07-11). Without this, the default --status-class non2xx filter would
    # silently ingest failures only, and webhook_log would be useless for
    # success-rate / volume trend — the whole reason for keeping list rows
    # indefinitely. Explicit override beats a surprising default.
    if args.ingest and not args.include_success:
        args.include_success = True
        if args.verbose:
            print("[ingest] capturing ALL rows (success + failure), not just failures",
                  file=sys.stderr)

    cutoff = None
    if args.days is not None:
        cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)
    if args.since:
        since_dt = parse_iso(args.since)
        cutoff = max(cutoff, since_dt) if cutoff else since_dt

    flow_needles = [f.lower() for f in args.flow]
    uuid_set = set(u.lower() for u in args.flow_uuid)
    url_needle = args.url.lower() if args.url else None

    matches: list[dict] = []
    total_rows_scanned = 0
    total_reported = None
    after = None
    page = 0
    stop = False
    cutoff_reached = False   # True once we page past the date cutoff (full coverage)
    capped_early = False     # True if max-pages stopped us before reaching cutoff

    while not stop:
        page += 1
        if page > args.max_pages:
            if cutoff is not None and not cutoff_reached:
                capped_early = True
            if args.verbose:
                print(f"Hit --max-pages {args.max_pages}; stopping.", file=sys.stderr)
            break
        html = get_page(session, after)
        rows, after = parse_rows(html)
        if not rows:
            cutoff_reached = True  # ran out of log => covered everything requested
            break
        total_rows_scanned += len(rows)

        for row in rows:
            rt = row_time(row)
            # date-window stop: log is newest-first, so once a row is older than
            # cutoff, every subsequent row is too — finish this page then stop.
            if cutoff and rt and rt < cutoff:
                stop = True
                cutoff_reached = True
                continue
            # dimension filters
            if uuid_set and row["flow_uuid"].lower() not in uuid_set:
                continue
            if flow_needles and not any(n in row["flow_name"].lower() for n in flow_needles):
                continue
            if url_needle and url_needle not in row["webhook_url"].lower():
                continue
            # status filter (unless including successes)
            if not args.include_success and not is_failure(row, args.status_class):
                continue
            matches.append(row)

        if args.verbose:
            newest = rows[0]["time_utc"] if rows else "?"
            oldest = rows[-1]["time_utc"] if rows else "?"
            print(f"page {page}: {len(rows)} rows [{oldest} .. {newest}], "
                  f"matches so far {len(matches)}", file=sys.stderr)
        if after is None:
            # The last page has no next link: the end of TextIt's retained log.
            print(f"[paging] reached end of TextIt log at page {page} "
                  f"({total_rows_scanned} rows scraped)", file=sys.stderr)
            cutoff_reached = True
            break

    # ---------------- BigQuery ingest mode ----------------
    if args.ingest:
        from textit_webhook_ingest import run_ingest

        ing_rows = []
        for r in matches:
            hid = r.get("httplog_id")
            rt = row_time(r)
            if hid is None or rt is None:
                continue
            ing_rows.append({
                "httplog_id": hid,
                "log_uuid": r["log_uuid"],
                "detail_path": r["detail_path"],
                "fired_at": rt,
                "status_code": r["status_code"],
                "elapsed_ms": r["elapsed_ms"],
                "webhook_url": r["webhook_url"],
                "flow_name": r["flow_name"],
                "flow_uuid": r["flow_uuid"],
            })

        # Structural self-check. The scraper has NO API contract — a TextIt reskin
        # silently yields zero parsed rows. Writing zero rows into a table people
        # trust is worse than failing, especially given TextIt's ~3.85-day retention
        # (a gap noticed on day 5 is unrecoverable). So: fail loud, non-zero.
        if total_rows_scanned > 0 and not ing_rows:
            print("", file=sys.stderr)
            print("*** INGEST ABORTED: scraped %d rows but parsed ZERO usable ones."
                  % total_rows_scanned, file=sys.stderr)
            print("    Every row lacked an httplog_id or a parseable timestamp, which",
                  file=sys.stderr)
            print("    means TextIt's HTML has almost certainly changed. Nothing was",
                  file=sys.stderr)
            print("    written. Fix the parser before re-running.", file=sys.stderr)
            sys.exit(3)

        ing_rows.sort(key=lambda r: r["httplog_id"], reverse=True)  # newest-first
        run_ingest(session, ing_rows, BASE, args.max_pages,
                   dry_run=args.dry_run, backfill=args.backfill)
        return

    # ---------------- CSV mode (default) ----------------
    out = f"{args.prefix}.csv"
    fieldnames = ["time_utc", "status", "status_code", "elapsed_ms",
                  "webhook_url", "flow_name", "flow_uuid", "detail_path", "log_uuid"]
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        w.writerows(matches)

    print(f"Pages fetched: {page}")
    print(f"Rows scanned: {total_rows_scanned}"
          + (f" (log reports {total_reported} total)" if total_reported else ""))
    print(f"Matches: {len(matches)}")
    print(f"CSV: {out}")
    if capped_early:
        print("")
        print("*** WARNING: --max-pages stopped the scan BEFORE reaching the requested")
        print(f"    time window. Only the most recent {total_rows_scanned} rows were")
        print("    checked; older failures in the window were NOT seen. This result is")
        print("    PARTIAL — do not treat 'Matches' as complete. Re-run with a higher")
        print(f"    --max-pages (this log runs ~15k rows/day, ~600 pages).")
    elif not args.include_success and len(matches) == 0:
        cov = "the scanned window" if cutoff is None else "the requested time window"
        print(f"=> No failures matched the given filters in {cov} (coverage complete).")


if __name__ == "__main__":
    main()
