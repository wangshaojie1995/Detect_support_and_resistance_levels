import math
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import app
from src.market_store import DEFAULT_BARS, FIRST_TIME, PAGE_SIZE, PERIODS, MarketStore
from src.market_sync import HubError, MarketSync


NOW = 1780329600


def candles(period, count, end=NOW):
    seconds = PERIODS[period]
    rows = []
    for i in range(count):
        opening = end - (count - i) * seconds
        price = 2600 + 17 * math.sin(i / 6) + 8 * math.cos(i / 11) + .002 * i
        rows.append(dict(time=opening, open=price, high=price + 2, low=price - 1,
                         close=price + math.sin(i), volume=40 + (i * 13) % 93))
    return rows


class Feed:
    """Hub contract fixture with separate live/closed reads and exact cursor pages."""
    def __init__(self, streams):
        self.streams = streams
        self.account = 7
        self.lease = "first"
        self.calls = []
        self.pages = {}
        self.inflight = set()
        self.hold = False
        self.online = True
        self.timeout = False

    def request(self, period, *, before=None, subscribe=False, closed=False):
        self.calls.append((period, before, subscribe, closed))
        if self.timeout:
            raise HubError("hub_unreachable")
        feed = dict(period=period, symbol="XAUUSD", source_id=self.account, lease_id=self.lease,
                    status="ready" if self.online else "no_xauusd_source", online=self.online,
                    bars=[], history_pending=False, history_page=None)
        rows = self.streams.get(period, [])
        if before is None:
            feed["bars"] = rows[-2:] if not closed else rows[-2:-1]
            return feed
        key = (self.lease, period, before)
        if subscribe and self.online:
            self.inflight.add(key)
        if key in self.inflight and not self.hold:
            page = [bar for bar in rows if bar["time"] < before][-300:]
            complete = len(page) < 300
            self.pages[key] = (page, dict(before=before, covered_from=FIRST_TIME if complete else page[0]["time"],
                                          covered_to=before, complete=complete))
            self.inflight.remove(key)
        if key in self.pages:
            feed["bars"], feed["history_page"] = self.pages[key]
        feed["history_pending"] = key in self.inflight
        return feed


class GoldMarketTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.store = MarketStore(self.root / "market.sqlite3")
        self.now = NOW
        self.feed = Feed({"M5": candles("M5", 1101, NOW + 300)})
        self.sync = MarketSync(self.store, self.feed, clock=lambda: self.now)
        self.patch_market = patch.object(app, "_market", self.sync)
        self.patch_market.start()
        self.addCleanup(self.patch_market.stop)
        app._gold_results.clear()

    def api(self, **params):
        query = dict(source="gold", symbol="XAUUSD", tf="M5", mtf="false")
        with app.app.test_client() as client:
            res = client.get("/api/analyze", query_string={**query, **params})
        self.assertEqual(res.status_code, 200, res.get_data(as_text=True))
        return res.get_json()

    def chart(self, **params):
        with app.app.test_client() as client:
            res = client.get("/api/gold/candles", query_string={"tf": "M5", **params})
        self.assertEqual(res.status_code, 200, res.get_data(as_text=True))
        return res.get_json()

    def test_viewport_matches_isolated_engine_and_ignores_both_sides(self):
        start, end = NOW - 200 * 300, NOW - 80 * 300
        self.store.save("M5", 7, self.feed.streams["M5"][:-1])
        self.feed.timeout = True
        params = dict(scope="viewport", start=start, end=end, n_zones=3, window=40)
        chart = self.chart(start=start, end=end)
        self.assertEqual([b["time"] for b in chart["candles"]], list(range(start, end, 300)))
        self.assertTrue(all(not b["forming"] for b in chart["candles"]))
        result = self.api(**params)
        self.assertNotIn("kline", result)
        self.assertNotIn("preview_time", result)
        self.assertEqual((result["first_open"], result["last_close"], result["data_bars"]), (start, end, 120))
        self.assertEqual(result["current_price"], round(chart["candles"][-1]["close"], 4))
        frame = app._gold_frame(self.store.rows("M5", start, end))
        expected = app._analyze_df(frame, len(frame), 3, "XAUUSD", "M5", do_mtf=False, viewport=True)
        self.assertEqual({k: result[k] for k in expected}, expected)

        with sqlite3.connect(self.store.path) as db:
            db.execute("""UPDATE candles SET open=open*3, high=high*3, low=low*3, close=close*3,
                          tick_volume=tick_volume+999 WHERE time<? OR time>=?""", (start, end))
        app._gold_results.clear()
        self.assertEqual(self.api(**params), result)
        self.assertEqual(self.feed.calls, [])

    def test_wide_viewport_uses_older_visible_prices_to_locate_zones(self):
        bars = candles("M5", 960)
        for bar in bars[:150]:
            for field in ("open", "high", "low", "close"):
                bar[field] -= 40.37
        self.store.save("M5", 7, bars)
        wide = self.api(scope="viewport", start=bars[0]["time"], end=NOW)
        tail = self.api(scope="viewport", start=bars[-750]["time"], end=NOW)
        self.assertEqual((wide["window"], tail["window"]), (960, 750))
        self.assertEqual(wide["current_price"], tail["current_price"])
        self.assertTrue(wide["zones"] and tail["zones"])
        self.assertNotEqual({z["center"] for z in wide["zones"]}, {z["center"] for z in tail["zones"]})
        self.assertFalse(self.feed.calls)

    def test_viewport_zone_centers_have_candle_evidence_even_across_price_gaps(self):
        bars = candles("M5", 120)
        for i, bar in enumerate(bars):
            # Two disjoint price ranges, with no trades in between or outside them.
            price = 2600 + 8 * (i % 4 < 2) + (i % 5) / 5
            bar.update(open=price, high=price + .4, low=price - .4, close=price + .1)
        self.store.save("M5", 7, bars)
        result = self.api(scope="viewport", start=bars[0]["time"], end=NOW, n_zones=5)
        self.assertTrue(result["zones"])
        for zone in result["zones"]:
            self.assertTrue(any(b["low"] <= zone["center"] <= b["high"] for b in bars), zone)

    def test_viewport_threshold_zero_volume_and_reuse(self):
        bars = candles("M5", 60)
        bars[20]["volume"] = 0
        self.store.save("M5", 7, bars)
        with patch.object(app, "_analyze_df", wraps=app._analyze_df) as engine:
            short = self.api(scope="viewport", start=bars[1]["time"], end=NOW, mtf="true")
            self.assertEqual(short["data_bars"], 59)
            self.assertIn("缩小图表以查看更多 K 线", short["message"])
            self.assertEqual((short["zones"], short["summary"], short["engine"]), ([], {}, {}))
            engine.assert_not_called()
            params = dict(scope="viewport", start=bars[0]["time"], end=NOW)
            result = self.api(**params)
            self.assertEqual(result["data_bars"], 60)
            self.assertEqual(result["current_price"], round(bars[-1]["close"], 4))
            self.assertEqual(self.api(**params), result)
            self.assertEqual(engine.call_count, 1)
            self.assertEqual(self.api(direction="short", **params)["summary"]["direction"], "short")
            self.assertEqual(engine.call_count, 2)
        self.assertFalse(self.feed.calls)

    def test_neighbors_must_open_and_close_inside_viewport(self):
        start, end = NOW - 120 * 300, NOW
        neighbors = []
        for period in ("M5", "M15", "M30", "M3", "M1"):
            seconds = PERIODS[period]
            # M15/M30 each have one straddling candle at either edge.
            offset = 60 if period != "M5" else 0
            bars = candles(period, (end - start) // seconds + 4, end + 2 * seconds + offset)
            self.store.save(period, 7, bars)
            inside = [dict(b, tick_volume=b["volume"]) for b in bars
                      if start <= b["time"] and b["time"] + seconds <= end]
            if period == "M5":
                main = app._gold_frame(inside)
            elif len(inside) >= 60:
                neighbors.append({"tf": period, "df": app._gold_frame(inside)})
        result = self.api(scope="viewport", start=start, end=end, mtf="true", n_zones=3, window=40)
        self.assertEqual(result["mtf_omitted"], {"M15": 39, "M30": 19})
        expected = app._analyze_df(main, len(main), 3, "XAUUSD", "M5", mtf_frames=neighbors, viewport=True)
        for field in ("zones", "mtf_zones", "summary"):
            self.assertEqual(result[field], expected[field], field)
        self.assertFalse(self.feed.calls)

    def test_backward_pages_resume_at_coverage_edge_and_stop_at_origin(self):
        before = NOW - 3 * 86400
        self.store.save("M5", 7, [], (before, NOW))
        empty = self.chart(before=NOW)
        self.assertEqual((empty["candles"], empty["next_before"]), ([], before))
        self.assertFalse(self.feed.calls)
        bars = candles("M5", PAGE_SIZE * 2 + 7, end=before)
        self.feed.streams["M5"] = bars
        self.feed.hold = True
        pending = self.chart(before=before)
        self.assertEqual((pending["sync_status"], pending["next_before"]), ("syncing", before))
        self.feed.hold = False
        pages = []
        cursor = before
        while cursor is not None:
            page = self.chart(before=cursor)
            times = [b["time"] for b in page["candles"]]
            self.assertLessEqual(len(times), PAGE_SIZE)
            self.assertTrue(all(t < cursor for t in times))
            pages = times + pages
            previous, cursor = cursor, page["next_before"]
            self.assertTrue(cursor is None or cursor < previous)
        self.assertEqual(pages, [b["time"] for b in bars])
        self.feed.timeout = True
        self.feed.calls.clear()
        cached = self.chart(before=before)
        self.assertEqual(len(cached["candles"]), PAGE_SIZE)
        self.assertIsNone(self.chart(before=bars[0]["time"])["next_before"])
        self.assertEqual(self.feed.calls, [])

    def test_chart_preview_requires_hub_confirmation_to_enter_viewport(self):
        latest = self.chart()
        self.assertEqual(len(latest["candles"]), PAGE_SIZE + 1)
        preview = latest["candles"][-1]
        self.assertEqual((preview["time"], preview["forming"]), (NOW, True))
        self.now += 299
        self.chart()  # Cache the preview one second before its nominal close.
        self.now += 1
        self.feed.timeout = True
        offline = self.chart()
        self.assertFalse(any(b["time"] == NOW for b in offline["candles"]))
        start = NOW - 59 * 300
        short = self.api(scope="viewport", start=start, end=self.now)
        self.assertEqual(short["data_bars"], 59)
        self.feed.timeout = False
        self.feed.streams["M5"].extend(candles("M5", 1, end=self.now + 300))
        refreshed = self.chart()["candles"]
        self.assertEqual([b["forming"] for b in refreshed if b["time"] == NOW], [False])
        self.assertTrue(refreshed[-1]["forming"])
        complete = self.api(scope="viewport", start=start, end=self.now)
        self.assertEqual((complete["data_bars"], complete["last_close"]), (60, self.now))

    def test_history_cursor_inside_a_forming_bar_returns_only_closed_data(self):
        self.now = NOW + 60
        page = self.chart(before=self.now)
        self.assertEqual(page["before"], self.now)
        self.assertEqual(len(page["candles"]), PAGE_SIZE)
        self.assertEqual(page["candles"][-1]["time"], NOW - 300)
        self.assertTrue(all(not b["forming"] for b in page["candles"]))
        self.assertEqual(page["next_before"], page["candles"][0]["time"])

    def test_viewport_and_page_validation(self):
        with app.app.test_client() as client:
            for params in ({}, {"start": NOW - 3600}, {"start": NOW, "end": NOW + 1},
                           {"source": "parquet", "start": NOW - 3600, "end": NOW}):
                self.assertEqual(client.get("/api/analyze", query_string={"scope": "viewport", **params}).status_code, 400)
            for params in ({"tf": "H2"}, {"before": "bad"}, {"before": NOW + 1}, {"before": FIRST_TIME - 1},
                           {"before": NOW, "start": NOW - 3600, "end": NOW}, {"end": NOW}):
                self.assertEqual(client.get("/api/gold/candles", query_string=params).status_code, 400)
        self.assertFalse(self.feed.calls)

    def test_cold_start_pages_then_restart_and_offline_history_use_only_sqlite(self):
        result = self.api()
        self.assertEqual(result["data_bars"], DEFAULT_BARS)
        self.assertEqual(result["last_close"], NOW)
        self.assertEqual(result["preview_time"], NOW)
        self.assertEqual(len(result["kline"]["close"]), 151)
        self.assertEqual(result["kline"]["time"], list(range(NOW - 150 * 300, NOW + 300, 300)))
        self.assertEqual(3, sum(before is not None and post for _, before, post, _ in self.feed.calls))
        with sqlite3.connect(self.store.path) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertIsNone(db.execute("SELECT time FROM candles WHERE time=?", (NOW,)).fetchone())
            self.assertEqual(db.execute("SELECT distinct source_account FROM candles").fetchall(), [(7,)])
        self.feed.calls.clear()
        self.feed.timeout = True
        reopened = MarketSync(MarketStore(self.store.path), self.feed, clock=lambda: NOW)
        with patch.object(app, "_market", reopened):
            history = self.api(start=NOW - 900 * 300, end=NOW)
            self.assertEqual(self.feed.calls, [])
            self.assertEqual(history["zones"], result["zones"])
            self.assertEqual(history["sync_status"], {"M5": "local"})
            self.assertIsNone(history["preview_time"])
            self.assertEqual(history["kline"]["time"], result["kline"]["time"][:-1])
            latest = self.api()
            self.assertEqual(latest["sync_status"], {"M5": "hub_unreachable"})
            self.assertEqual(latest["last_close"], NOW)
            self.assertEqual(latest["zones"], history["zones"])

    def test_preview_changes_do_not_rerun_engine_and_new_close_is_inserted_once(self):
        with patch.object(app, "_analyze_df", wraps=app._analyze_df) as detect:
            self.api()
            self.now += 5
            self.feed.streams["M5"][-1]["close"] += .1
            preview = self.api()
            self.assertEqual(detect.call_count, 1)
            self.assertNotEqual(preview["current_price"], preview["kline"]["close"][-1])
            with sqlite3.connect(self.store.path) as db:
                count = db.execute("SELECT count(*) FROM candles").fetchone()[0]
            self.now = NOW + 300
            self.feed.streams["M5"].append(candles("M5", 1, self.now + 300)[0])
            closed = self.api()
            self.assertEqual(closed["last_close"], self.now)
            self.assertEqual(detect.call_count, 2)
            self.now += 5
            self.api()
            with sqlite3.connect(self.store.path) as db:
                self.assertEqual(count + 1, db.execute("SELECT count(*) FROM candles").fetchone()[0])
                self.assertEqual(1, db.execute("SELECT count(*) FROM candles WHERE time=?", (NOW,)).fetchone()[0])
            self.assertEqual(detect.call_count, 2)

    def test_confirmed_closed_market_interval_reused_and_only_inner_gap_fetched(self):
        start = NOW - 30 * 86400
        bars = candles("M5", 4, start + 1200)
        self.feed.streams["M5"] = bars + candles("M5", 4, NOW)
        self.store.save("M5", 7, bars, (start, start + 1200))
        self.store.save("M5", 7, self.feed.streams["M5"][-4:], (NOW - 1200, NOW))
        self.sync.window("M5", start, NOW)
        requests = [before for _, before, post, _ in self.feed.calls if post]
        self.assertEqual(requests, [NOW - 1200])
        self.feed.calls.clear()
        rows, status, _ = self.sync.window("M5", start + 86400, NOW - 86400)
        self.assertEqual((rows, status, self.feed.calls), ([], "local", []))
        self.assertEqual(self.store.gap("M5", start, NOW), None)

    def test_concurrent_gap_timeout_and_source_change_remain_retryable(self):
        self.feed.hold = True
        entered, release = threading.Event(), threading.Event()
        original_request = self.feed.request
        start = NOW - 60 * 300
        def delay(period, **params):
            if params.get("subscribe"):
                entered.set()
                release.wait(2)
            return original_request(period, **params)
        with patch.object(self.feed, "request", side_effect=delay):
            first = threading.Thread(target=self.sync.window, args=("M5", start, NOW))
            first.start()
            self.assertTrue(entered.wait(2))
            self.assertEqual(self.sync.window("M5", start, NOW)[1], "syncing")
            release.set()
            first.join()
        self.assertEqual(self.sync.window("M5", start, NOW)[1], "syncing")
        self.assertEqual(sum(post for _, _, post, _ in self.feed.calls), 1)
        self.feed.timeout = True
        self.assertEqual(self.sync.window("M5", start, NOW)[1], "hub_unreachable")
        self.feed.timeout = False
        self.feed.account, self.feed.lease, self.feed.hold = 12, "second", False
        self.assertEqual(self.sync.window("M5", start, NOW)[1], "source_changed")
        self.assertEqual(self.store.rows("M5", start, NOW), [])
        self.assertIsNotNone(self.store.gap("M5", start, NOW))
        self.assertEqual(len(self.sync.window("M5", start, NOW)[0]), 60)
        self.assertEqual(sum(post for _, _, post, _ in self.feed.calls), 2)
        self.assertEqual(self.sync.window("M5", start, NOW)[1], "local")

    def test_parquet_and_sqlite_match_with_mtf_and_cutoff_inside_a_bar(self):
        # Include future bars in every file. Each source sees only decision-time data.
        periods = ("M1", "M3", "M5", "M15", "M30")
        for period in periods:
            self.feed.streams[period] = candles(period, 1600, NOW + 4 * PERIODS[period])
            frame = pd.DataFrame(self.feed.streams[period]).rename(columns={"volume": "tick_volume"})
            frame.to_parquet(self.root / f"XAUUSD_{period}.parquet")
        params = dict(start=NOW - 3 * 86400, end=NOW - 60, mtf="true")
        with patch.object(app, "get_data_dir", return_value=str(self.root)):
            live = self.api(**params)
            local = self.api(source="parquet", **params)
        self.assertEqual({period for period, *_ in self.feed.calls}, set(periods))
        self.assertEqual(live["last_close"], NOW - 300)
        self.assertEqual(live["last_close"], local["last_close"])
        for field in ("data_bars", "current_price", "zones", "mtf_zones", "kline"):
            self.assertEqual(live[field], local[field], field)
        self.assertTrue(live["mtf_zones"])
        self.assertTrue(live["zones"])

    def test_short_main_and_short_neighbors_report_actual_participation(self):
        self.feed.streams["M5"] = candles("M5", 41, NOW + 300)
        short = self.api(mtf="true")
        self.assertEqual(short["data_bars"], 40)
        self.assertIn("60", short["message"])
        self.assertEqual({p for p, *_ in self.feed.calls}, {"M5"})
        self.feed.streams["M5"] += candles("M5", 61, NOW + 62 * 300)
        self.now = NOW + 61 * 300
        long = self.api(mtf="true")
        self.assertGreaterEqual(long["data_bars"], 60)
        self.assertEqual(set(long["mtf_omitted"]), {"M1", "M3", "M15", "M30"})
        self.assertEqual(long["mtf_zones"], [])

    def test_invalid_history_range_and_symbol(self):
        with app.app.test_client() as client:
            for params in ({"start": NOW}, {"start": NOW, "end": NOW - 1}, {"end": "tomorrow"},
                           {"symbol": "XAUUSD.m"}, {"tf": "H2"}):
                self.assertEqual(client.get("/api/analyze", query_string={"source": "gold", **params}).status_code, 400)
        self.assertFalse(self.feed.calls)

    def test_local_chart_times_are_unique_utc_seconds_and_labels_are_beijing_time(self):
        frame = pd.DataFrame(candles("M5", 3))
        frame["date"] = pd.to_datetime(["2026-06-02 00:05", "2026-06-02 00:00", "2026-06-02 00:05"])
        expected = [int(pd.Timestamp("2026-06-01 16:00", tz="UTC").timestamp()) + n for n in (0, 300)]
        for dates in (frame["date"], frame["date"].dt.tz_localize("Asia/Shanghai").dt.tz_convert("UTC")):
            chart = app._kline_to_json(frame.assign(date=dates))
            self.assertEqual(chart["time"], expected)
            self.assertEqual(chart["dates"], ["2026-06-02 00:00", "2026-06-02 00:05"])
            self.assertEqual(chart["close"], [round(price, 4) for price in frame["close"].iloc[1:]])


if __name__ == "__main__":
    unittest.main()
