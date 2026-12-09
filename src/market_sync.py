"""On-demand Hub chart subscriptions and cursor-matched, resumable history."""
import json
import math
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src.market_store import DEFAULT_BARS, FIRST_TIME, PAGE_SIZE, PERIODS, SYMBOL


class HubError(Exception):
    pass


class MarketHub:
    def __init__(self, url, token):
        self.url = url.rstrip("/") + "/api/v1/mt5/market-chart" if url else ""
        self.token = token
        self.retry_after = 0

    def request(self, period, *, subscribe=False, before=None, closed=False):
        if not self.url or not self.token:
            raise HubError("not_configured")
        if time.monotonic() < self.retry_after:
            raise HubError("hub_busy")
        params = {"symbol": SYMBOL, "period": period}
        if before is not None:
            params["before"] = before
        if closed:
            params["bar_mode"] = "closed"
        url = self.url + ("/subscribe" if subscribe else "?" + urlencode(params))
        req = Request(url, data=json.dumps(params).encode() if subscribe else None,
                      headers={"Accept": "application/json", "Content-Type": "application/json"})
        req.add_unredirected_header("Authorization", "Bearer " + self.token)
        try:
            with urlopen(req, timeout=4) as response:
                body = json.load(response)
        except HTTPError as exc:
            if exc.code == 429:
                delay = exc.headers.get("Retry-After", "60")
                self.retry_after = time.monotonic() + (int(delay) if delay.isdigit() else 60)
                raise HubError("hub_busy") from exc
            raise HubError("unauthorized" if exc.code in (401, 403) else "hub_error") from exc
        except (TimeoutError, URLError, OSError) as exc:
            raise HubError("hub_unreachable") from exc
        except ValueError as exc:
            raise HubError("invalid_response") from exc
        if not isinstance(body, dict) or not body.get("success"):
            raise HubError("hub_error")
        feed = body.get("data")
        if not isinstance(feed, dict) or feed.get("period") != period or feed.get("symbol") != SYMBOL:
            raise HubError("invalid_response")
        if not isinstance(feed.get("status"), str) or not isinstance(feed.get("online"), bool):
            raise HubError("invalid_response")
        return feed


def checked_bars(feed):
    bars = feed.get("bars")
    if not isinstance(bars, list) or (bars and type(feed.get("source_id")) is not int):
        raise HubError("invalid_response")
    checked = []
    previous = 0
    for bar in bars:
        if not isinstance(bar, dict):
            raise HubError("invalid_response")
        opening = bar.get("time")
        if type(opening) is not int or opening < FIRST_TIME or opening <= previous:
            raise HubError("invalid_response")
        previous = opening
        for key in ("open", "high", "low", "close", "volume"):
            value = bar.get(key)
            if type(value) not in (int, float) or not math.isfinite(value):
                raise HubError("invalid_response")
        if (bar["low"] <= 0 or bar["low"] > min(bar["open"], bar["close"])
                or bar["high"] < max(bar["open"], bar["close"])
                or bar["volume"] < 0 or int(bar["volume"]) != bar["volume"]):
            raise HubError("invalid_response")
        checked.append({**bar, "volume": int(bar["volume"])})
    return checked


def identity(feed):
    return feed.get("source_id"), feed.get("lease_id")


def closed_open_end(period, cutoff):
    # Exclusive upper bound on closed opening times. MT5 periods start on whole
    # minutes, including broker-shifted H4 and D1.
    return (cutoff - PERIODS[period]) // 60 * 60 + 1


class MarketSync:
    def __init__(self, store, hub, clock=time.time):
        self.store = store
        self.hub = hub
        self.clock = clock
        self.locks = {period: threading.Lock() for period in PERIODS}
        self.renewed = {}
        self.confirmed = {}
        self.latest = {}
        self.pending = {period: {} for period in PERIODS}

    def _live(self, period, with_preview):
        now = self.clock()
        key = (period, with_preview)
        cached = self.latest.get(key)
        if (cached and now - cached[0] < (5 if with_preview else 25)
                and (not cached[2] or now < cached[2]["time"] + PERIODS[period])):
            return cached[1], cached[2]
        renew = now >= self.renewed.get(period, 0)
        feed = self.hub.request(period, subscribe=renew, closed=not with_preview)
        status = feed["status"]
        bars = checked_bars(feed)
        preview = None
        if with_preview and bars:
            last = bars[-1]
            if feed["online"] and last["time"] <= now < last["time"] + PERIODS[period]:
                preview = last
            last_candidate = max((b["time"] for b in bars if b["time"] + PERIODS[period] <= now), default=0)
            watermark = self.confirmed.get(period)
            if last_candidate and (not watermark or watermark[0] != identity(feed) or watermark[1] < last_candidate):
                closed = self.hub.request(period, closed=True)
                if identity(closed) != identity(feed):
                    raise HubError("source_changed")
                bars = checked_bars(closed)
            else:
                bars = []
        if bars:
            if any(bar["time"] + PERIODS[period] > self.clock() for bar in bars):
                raise HubError("invalid_response")
            self.store.save(period, feed["source_id"], bars)
            self.confirmed[period] = (identity(feed), bars[-1]["time"])
        if renew:
            self.renewed[period] = now + (25 if feed["online"] else 3)
        self.latest[key] = (now, status, preview)
        return status, preview

    def _history(self, period, before):
        pending = self.pending[period]
        for cursor, (_, at) in list(pending.items()):
            if self.clock() - at > 300:
                pending.pop(cursor)
        feed = self.hub.request(period, before=before, closed=True)
        expected = pending.get(before)
        if expected and expected[0] != identity(feed):
            pending.pop(before)
            return "source_changed"
        if not feed.get("history_page") and not feed.get("history_pending"):
            if feed.get("status") in ("no_online_account", "no_authorized_source", "no_capable_terminal", "no_xauusd_source"):
                pending.pop(before, None)
                return feed["status"]
            initial = identity(feed)
            feed = self.hub.request(period, before=before, closed=True, subscribe=True)
            if (initial[0] is not None and initial[0] != feed.get("source_id")) or (initial[1] and initial != identity(feed)):
                pending.pop(before, None)
                return "source_changed"
        page = feed.get("history_page")
        if page is None:
            if feed.get("history_pending"):
                pending[before] = (identity(feed), self.clock())
                return "syncing"
            return feed.get("status") if not feed.get("online") else "waiting_for_bars"
        account = feed.get("source_id")
        if (not isinstance(page, dict) or type(account) is not int or page.get("before") != before
                or type(page.get("covered_from")) is not int or type(page.get("covered_to")) is not int):
            raise HubError("invalid_response")
        start, end = page["covered_from"], page["covered_to"]
        bars = checked_bars(feed)
        complete = page.get("complete")
        if (not FIRST_TIME <= start < end == before or type(complete) is not bool or len(bars) > PAGE_SIZE
                or (complete and start != FIRST_TIME)
                or (not complete and (len(bars) != PAGE_SIZE or bars[0]["time"] != start))
                or any(not start <= b["time"] < end or b["time"] + PERIODS[period] > self.clock() for b in bars)):
            raise HubError("invalid_response")
        self.store.save(period, account, bars, (start, end))
        pending.pop(before, None)
        return "ready"

    def history_page(self, period, before):
        before = min(before, closed_open_end(period, int(self.clock())))
        page = self.store.history_page(period, before)
        if page is not None:
            return *page, "local"
        if not self.locks[period].acquire(blocking=False):
            return [], before, "syncing"
        try:
            page = self.store.history_page(period, before)
            if page is not None:
                return *page, "local"
            status = self._history(period, before)
            page = self.store.history_page(period, before)
            if page is not None:
                return *page, status
            return [], before, status
        except HubError as exc:
            return [], before, str(exc)
        finally:
            self.locks[period].release()

    def window(self, period, start, cutoff, *, live=False, with_preview=True, limit=DEFAULT_BARS):
        end = closed_open_end(period, cutoff)
        if not live and self.store.gap(period, start, end, limit) is None:
            return self.store.rows(period, start, end, limit), "local", None
        status = "local"
        preview = None
        if self.locks[period].acquire(blocking=False):
            try:
                if live:
                    status, preview = self._live(period, with_preview)
                for _ in range(8):
                    gap = self.store.gap(period, start, end, limit)
                    if not gap:
                        break
                    pending = self.pending[period]
                    # Resume the same outstanding page even if the latest cutoff advanced.
                    before = next((b for b, (_, at) in pending.items()
                                   if gap[0] < b <= gap[1] and self.clock() - at < 30), gap[1])
                    page_status = self._history(period, before)
                    if page_status != "ready":
                        status = page_status
                        break
                    if status == "local":
                        status = "ready"
                else:
                    if self.store.gap(period, start, end, limit):
                        status = "syncing"
            except HubError as exc:
                status = str(exc)
            finally:
                self.locks[period].release()
        else:
            status = "syncing"
        return self.store.rows(period, start, end, limit), status, preview
