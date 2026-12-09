"""Immutable, confirmed MT5 candles and half-open UTC opening-time coverage."""
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

SYMBOL = "XAUUSD"
PERIODS = {"M1": 60, "M3": 180, "M5": 300, "M15": 900, "M30": 1800,
           "H1": 3600, "H4": 14400, "D1": 86400}
FIRST_TIME = 946684800  # First timestamp accepted by the Hub chart API.
DEFAULT_BARS = 900
PAGE_SIZE = 300


class MarketStore:
    def __init__(self, path):
        self.path = Path(path)
        self._ready = False
        self._init_lock = threading.Lock()

    def _connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        if not self._ready:
            with self._init_lock:
                if not self._ready:
                    db.execute("PRAGMA journal_mode=WAL")
                    db.executescript("""
                        CREATE TABLE IF NOT EXISTS candles (
                            symbol TEXT NOT NULL, period TEXT NOT NULL, time INTEGER NOT NULL,
                            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                            tick_volume INTEGER NOT NULL, source_account INTEGER NOT NULL,
                            PRIMARY KEY (symbol, period, time)
                        ) WITHOUT ROWID;
                        CREATE TABLE IF NOT EXISTS coverage (
                            symbol TEXT NOT NULL, period TEXT NOT NULL,
                            start INTEGER NOT NULL, end INTEGER NOT NULL CHECK (start < end),
                            PRIMARY KEY (symbol, period, start)
                        ) WITHOUT ROWID;
                    """)
                    self._ready = True
        return db

    @staticmethod
    def _cover(db, period, start, end):
        overlap = list(db.execute(
            "SELECT start, end FROM coverage WHERE symbol=? AND period=? AND start<=? AND end>=?",
            (SYMBOL, period, end, start)))
        if any(row["start"] <= start and row["end"] >= end for row in overlap):
            return
        if overlap:
            db.execute("DELETE FROM coverage WHERE symbol=? AND period=? AND start<=? AND end>=?",
                       (SYMBOL, period, end, start))
            start = min(start, *(row["start"] for row in overlap))
            end = max(end, *(row["end"] for row in overlap))
        db.execute("INSERT INTO coverage VALUES (?, ?, ?, ?)", (SYMBOL, period, start, end))

    def save(self, period, account, bars, page_range=None):
        # A live snapshot proves individual closed candles. Only a confirmed page
        # can establish that no candles traded in an intervening break.
        seconds = PERIODS[period]
        intervals = [page_range] if page_range else []
        for bar in bars:
            intervals.append((bar["time"], bar["time"] + seconds))
        if not intervals:
            return
        rows = [(SYMBOL, period, b["time"], b["open"], b["high"], b["low"], b["close"],
                 b["volume"], account) for b in bars]
        merged = []
        for start, end in sorted(intervals):
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            elif start < end:
                merged.append((start, end))
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.executemany("""
                INSERT INTO candles VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, period, time) DO NOTHING
            """, rows)
            for start, end in merged:
                self._cover(db, period, start, end)

    def gap(self, period, start, end, limit=DEFAULT_BARS):
        """Rightmost missing [start, end), or None when the requested window is proven."""
        with closing(self._connect()) as db:
            if start is None:
                oldest = db.execute("""
                    SELECT time FROM candles WHERE symbol=? AND period=? AND time<?
                    ORDER BY time DESC LIMIT 1 OFFSET ?
                """, (SYMBOL, period, end, limit - 1)).fetchone()
                start = oldest["time"] if oldest else FIRST_TIME
            if start >= end:
                return None
            for row in db.execute("""
                    SELECT start, end FROM coverage WHERE symbol=? AND period=? AND start<? AND end>?
                    ORDER BY start DESC
                """, (SYMBOL, period, end, start)):
                if row["end"] < end:
                    return (max(row["end"], start), end)
                end = min(end, row["start"])
                if end <= start:
                    return None
            return (start, end)

    @staticmethod
    def _rows(db, period, start, end, limit):
        rows = db.execute("""
            SELECT time, open, high, low, close, tick_volume FROM candles
            WHERE symbol=? AND period=? AND time>=? AND time<?
            ORDER BY time DESC LIMIT ?
        """, (SYMBOL, period, start, end, limit))
        return [dict(row) for row in rows][::-1]

    def rows(self, period, start, end, limit=DEFAULT_BARS):
        with closing(self._connect()) as db:
            return self._rows(db, period, FIRST_TIME if start is None else start, end,
                              limit if start is None else -1)

    def history_page(self, period, before):
        """Read at most one page from the proven interval immediately left of the cursor."""
        if before <= FIRST_TIME:
            return [], None
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            coverage = db.execute("""
                SELECT start FROM coverage WHERE symbol=? AND period=? AND start<? AND end>=?
                ORDER BY start DESC LIMIT 1
            """, (SYMBOL, period, before, before)).fetchone()
            if coverage is None:
                return None
            start = coverage["start"]
            rows = self._rows(db, period, start, before, PAGE_SIZE + 1)
            if len(rows) > PAGE_SIZE:
                return rows[1:], rows[1]["time"]
            return rows, start if start > FIRST_TIME else None
