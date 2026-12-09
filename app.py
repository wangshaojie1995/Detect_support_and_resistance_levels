"""
支撑/阻力位检测 Web 应用

数据源：本地 Parquet 文件，或经 Hub 确认并缓存到 SQLite 的 XAUUSD K 线
- GET /                          首页
- GET /api/data_dir              获取/设置数据文件夹路径
- POST /api/data_dir             设置数据文件夹路径
- GET /api/instruments           列出当前数据文件夹内全部品种及可用周期
- GET /api/gold/candles          黄金图表最新行情、日期定位与历史分页
- GET /api/analyze               单品种分析
- GET /api/analyze_all           一键分析全部品种（返回汇总）
"""

import os
import sys
from collections import OrderedDict
from pathlib import Path

import pandas as pd
import threading

from flask import Flask, render_template, jsonify, request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import config
from src.local_data_loader import (
    list_instruments, load_kline, market_frame,
    TIMEFRAME_LABELS, pick_mtf_timeframes,
)
from src.market_store import DEFAULT_BARS, FIRST_TIME, PAGE_SIZE, PERIODS, SYMBOL, MarketStore
from src.market_sync import MarketHub, MarketSync, closed_open_end
from src.srlab.detectors import V3Params
from src.sr_engine import (
    DIRECTION_LABELS, SREngine, attach_mtf, build_summary, get_calibration,
    get_prob_models,
)

app = Flask(__name__)
app.secret_key = "density-sr-local-futures"

# 全局共享状态：当前选定的数据文件夹（持久化到本地文件，重启后自动恢复）
_state_lock = threading.Lock()
_MOUNTED_DATA_DIR = os.environ.get("DENSITY_SR_DATA_DIR", "")
_STATE_FILE = os.environ.get("DENSITY_SR_STATE_FILE", os.path.join(config.BASE_DIR, ".data_dir.txt"))


def _load_saved_dir() -> str:
    try:
        with open(_STATE_FILE, "r", encoding="utf-8") as f:
            path = f.read().strip()
        return path if path and os.path.isdir(path) else ""
    except OSError:
        return ""


_state = {"data_dir": _load_saved_dir() or _MOUNTED_DATA_DIR}


def get_data_dir() -> str:
    return _state["data_dir"]


def set_data_dir(path: str):
    with _state_lock:
        _state["data_dir"] = path
        try:
            with open(_STATE_FILE, "w", encoding="utf-8") as f:
                f.write(path)
        except OSError:
            pass  # 持久化失败不影响本次会话


_market = MarketSync(
    MarketStore(os.environ.get("DENSITY_SR_MARKET_DB", Path(_STATE_FILE).with_name("market.sqlite3"))),
    MarketHub(os.environ.get("DENSITY_SR_HUB_URL", ""), os.environ.get("DENSITY_SR_HUB_TOKEN", "")),
)
_gold_results = OrderedDict()
_result_lock = threading.Lock()


def _kline_to_json(df, n_bars: int = 150) -> dict:
    recent = df.tail(n_bars).copy()
    dates = pd.DatetimeIndex(recent["date"])
    dates = dates.tz_localize("Asia/Shanghai") if dates.tz is None else dates.tz_convert("Asia/Shanghai")
    recent.index = dates.floor("s")
    # Multiple records for one opening time represent the same chart candle.
    recent = recent[recent.index.notna() & ~recent.index.duplicated(keep="last")].sort_index()
    return {
        "time": [int(d.timestamp()) for d in recent.index],
        "dates": recent.index.strftime("%Y-%m-%d %H:%M").tolist(),
        "open": [round(float(x), 4) for x in recent["open"].tolist()],
        "high": [round(float(x), 4) for x in recent["high"].tolist()],
        "low": [round(float(x), 4) for x in recent["low"].tolist()],
        "close": [round(float(x), 4) for x in recent["close"].tolist()],
        "volume": [int(x) for x in recent["volume"].tolist()],
    }


def _analyze_df(df, window: int, n_zones: int, symbol: str, tf: str,
                do_mtf: bool = True, mtf_frames=None,
                direction: str = "long", *, viewport: bool = False) -> dict:
    """
    对单个 DataFrame 执行完整分析。

    算法走 src/sr_engine.SREngine（即回测里验证过的 V3Fusion），
    不再复制一套线上逻辑。window 参数保留用于兼容前端，
    黄金视窗按各周期在同一时段内的全部已收盘样本计算。
    """
    if len(df) < 60:
        raise ValueError(f"数据不足：仅 {len(df)} 条，需要 ≥ 60 条")

    current_price = float(df["close"].iloc[-1])
    latest_pct = float(df["pct_chg"].iloc[-1]) if "pct_chg" in df.columns else 0.0

    def detect(frame):
        params = None
        if viewport:
            n = len(frame)
            params = V3Params(lookback=n, hist_lookback=n, pivot_lookback=n, require_traded_center=True)
        return SREngine(params=params, n_zones=n_zones * 2).detect(frame, symbol)

    zones, info = detect(df)
    if info.get("error"):
        raise ValueError(info["error"])

    # 多周期关键位：先各自检测，再按 ATR 距离标注共振
    mtf_zones = []
    if do_mtf and mtf_frames:
        for fr in mtf_frames:
            code = fr["tf"]
            if code == tf:
                continue
            ndf = fr.get("df")
            if ndf is None or len(ndf) < 60:
                continue
            try:
                nz, _ = detect(ndf)
                mtf_zones.append({
                    "tf": code,
                    "tf_label": TIMEFRAME_LABELS.get(code, code),
                    "zones": nz,
                })
            except Exception:
                pass
        attach_mtf(zones, mtf_zones, info["atr"])

    summary = build_summary(zones, df, direction, info)

    return {
        "stock_name": symbol,
        "stock_code": symbol,
        "current_price": round(current_price, 4),
        "change_pct": round(latest_pct, 2),
        "window": window,
        "n_zones": len(zones),
        "data_bars": len(df),
        "zones": zones,
        "summary": summary,
        "engine": info,
        "mtf_zones": mtf_zones,
    }


def _gold_frame(rows, *, include_zero_volume=False):
    return market_frame(pd.DataFrame.from_records(rows, columns=[
        "time", "open", "high", "low", "close", "tick_volume",
    ]), SYMBOL, include_zero_volume=include_zero_volume)


def _gold_analysis(tf, frames, window, n_zones, direction, viewport=False):
    # Candles are immutable. An insert in a selected window changes its endpoints or count.
    signature = tuple((period, len(df), df["date"].iloc[0], df["date"].iloc[-1])
                      for period, df in frames.items() if len(df) >= 60)
    key = (tf, window, n_zones, direction, viewport, signature)
    with _result_lock:
        if key not in _gold_results:
            neighbors = [{"tf": period, "df": df} for period, df in frames.items()
                         if period != tf and len(df) >= 60]
            _gold_results[key] = _analyze_df(frames[tf], window, n_zones, SYMBOL, tf,
                                             mtf_frames=neighbors, direction=direction, viewport=viewport)
            if len(_gold_results) > 32:
                _gold_results.popitem(last=False)
        _gold_results.move_to_end(key)
        return _gold_results[key].copy()


def _gold_range(now):
    if "start" not in request.args and "end" not in request.args:
        return None, now
    start, end = int(request.args["start"]), int(request.args["end"])
    if not FIRST_TIME <= start < end <= now:
        raise ValueError
    return start, end


@app.get("/api/gold/candles")
def api_gold_candles():
    tf = request.args.get("tf", "M5").strip().upper()
    if tf not in PERIODS or request.args.get("symbol", SYMBOL) != SYMBOL:
        return jsonify(error="黄金实盘仅支持 XAUUSD 和列表中的周期"), 400
    now = int(_market.clock())
    before = None
    preview = None
    try:
        start, end = _gold_range(now)
        if "before" in request.args:
            before = int(request.args["before"])
            if start is not None or not FIRST_TIME <= before <= now:
                raise ValueError
    except (KeyError, ValueError):
        return jsonify(error="请填写有效的北京时间起止范围或单独使用历史游标"), 400
    if before is not None:
        candles, cursor, status = _market.history_page(tf, before)
        bounds = {"before": before}
    else:
        candles, status, preview = _market.window(tf, start, end, live=start is None, limit=PAGE_SIZE)
        bounds = {"start": start, "end": end}
        # A date jump may begin in a confirmed trading break. Continue from that
        # selection boundary even if the chart is empty.
        cursor = start
        if cursor is None:
            cursor = candles[0]["time"] if candles else closed_open_end(tf, end)
        if cursor <= FIRST_TIME:
            cursor = None
    for bar in candles:
        bar["volume"] = bar.pop("tick_volume")
        bar["forming"] = False
    if preview:
        bar = {field: preview[field] for field in ("time", "open", "high", "low", "close", "volume")}
        candles.append(dict(bar, forming=True))
    return jsonify(tf=tf, period_seconds=PERIODS[tf], candles=candles, next_before=cursor,
                   sync_status=status, **bounds)


def _analyze_gold(tf, window, n_zones, use_mtf, direction, data_dir=None, *, viewport=False):
    if tf not in PERIODS or request.args.get("symbol", SYMBOL) != SYMBOL:
        return jsonify(error="黄金实盘仅支持 XAUUSD 和列表中的周期"), 400
    now = int(_market.clock())
    try:
        start, cutoff = _gold_range(now)
        if viewport and start is None:
            raise ValueError
    except (KeyError, ValueError):
        return jsonify(error="请填写有效的历史起止时间，结束时间须晚于开始时间且不晚于当前时间"), 400
    live = start is None

    def load(period, until):
        if data_dir is None:
            rows, status, preview = _market.window(period, start, until, live=live, with_preview=period == tf)
            return _gold_frame(rows, include_zero_volume=viewport), status, preview
        frame = load_kline(data_dir, SYMBOL, period)
        last_open = pd.Timestamp(until - PERIODS[period], unit="s", tz="Asia/Shanghai").tz_localize(None)
        frame = frame[frame["date"] <= last_open]
        if start is None:
            frame = frame.tail(DEFAULT_BARS)
        else:
            first_open = pd.Timestamp(start, unit="s", tz="Asia/Shanghai").tz_localize(None)
            frame = frame[frame["date"] >= first_open]
        return frame, "local", None

    df, status, preview = load(tf, cutoff)
    if viewport:
        window = len(df)
    frames = {tf: df}
    statuses = {tf: status}
    omitted = {}
    last_close = (int(df["date"].iloc[-1].tz_localize("Asia/Shanghai").timestamp()) + PERIODS[tf]
                  if len(df) else None)
    if use_mtf and len(df) >= 60:
        available = list(PERIODS) if data_dir is None else [
            p for p in list_instruments(data_dir).get(SYMBOL, []) if p in PERIODS]
        # Even when offline, every neighbor sees the same decision time as the main candle.
        for period, _, _ in pick_mtf_timeframes(tf, available)[1:]:
            frame, statuses[period], _ = load(period, cutoff if viewport else last_close)
            if len(frame) < 60:
                omitted[period] = len(frame)
            else:
                frames[period] = frame

    if len(df) < 60:
        result = dict(stock_name=SYMBOL, stock_code=SYMBOL, data_bars=len(df),
                      current_price=float(df["close"].iloc[-1]) if len(df) else None,
                      change_pct=float(df["pct_chg"].iloc[-1]) if len(df) else None,
                      n_zones=0, zones=[], mtf_zones=[], summary={}, engine={},
                      message=f"数据不足，已收盘 {len(df)} 根，分析需要至少 60 根")
    elif data_dir is not None:
        result = _analyze_df(df, window, n_zones, SYMBOL, tf, direction=direction,
                             mtf_frames=[{"tf": p, "df": fr} for p, fr in frames.items() if p != tf])
    else:
        result = _gold_analysis(tf, frames, window, n_zones, direction, viewport)
    result.update(source="parquet" if data_dir is not None else "gold", tf=tf, tf_label=TIMEFRAME_LABELS.get(tf, tf),
                  last_close=last_close, sync_status=statuses, mtf_omitted=omitted)
    if viewport:
        if len(df) < 60:
            result["message"] = f"已收盘 {len(df)} 根，缩小图表以查看更多 K 线（至少 60 根）"
        first_open = int(df["date"].iloc[0].tz_localize("Asia/Shanghai").timestamp()) if len(df) else None
        result.update(scope="viewport", start=start, end=cutoff, first_open=first_open, window=window)
        return jsonify(result)
    chart = _kline_to_json(df)
    if live and preview:
        chart["time"].append(preview["time"])
        chart["dates"].append(pd.Timestamp(preview["time"], unit="s", tz="Asia/Shanghai").strftime("%Y-%m-%d %H:%M"))
        for field in ("open", "high", "low", "close", "volume"):
            chart[field].append(preview[field])
    result.update(kline=chart, preview_time=preview["time"] if live and preview else None)
    return jsonify(result)


@app.route("/")
def index():
    return render_template("index.html", mounted_data_dir=_MOUNTED_DATA_DIR, gold_periods=list(PERIODS))


@app.route("/api/data_dir", methods=["GET", "POST"])
def api_data_dir():
    if request.method == "POST":
        data = request.get_json(silent=True) or {}
        path = (data.get("path") or "").strip()
        if not path:
            return jsonify({"error": "未提供路径"}), 400
        if not os.path.isdir(path):
            return jsonify({"error": f"文件夹不存在: {path}"}), 400
        set_data_dir(path)
        return jsonify({"ok": True, "path": path})
    # GET
    path = get_data_dir()
    return jsonify({"path": path, "set": bool(path)})


@app.route("/api/pick_dir")
def api_pick_dir():
    """返回挂载的行情目录，或在桌面环境打开文件夹选择器。"""
    if _MOUNTED_DATA_DIR:
        return jsonify({"path": _MOUNTED_DATA_DIR})
    try:
        import tkinter as tk
        from tkinter import filedialog
        root = tk.Tk()
        root.withdraw()
        root.attributes("-topmost", True)
        path = filedialog.askdirectory(title="选择数据文件夹")
        root.destroy()
        return jsonify({"path": path or ""})
    except Exception as e:
        return jsonify({"error": f"无法打开文件夹选择器: {e}", "path": ""}), 500


@app.route("/api/instruments")
def api_instruments():
    data_dir = get_data_dir()
    if not data_dir:
        return jsonify({"error": "请先选择数据文件夹"}), 400
    if not os.path.isdir(data_dir):
        return jsonify({"error": f"文件夹不存在: {data_dir}"}), 400
    instruments = list_instruments(data_dir)
    return jsonify({
        "data_dir": data_dir,
        "count": len(instruments),
        "instruments": [{"symbol": s, "timeframes": tfs} for s, tfs in instruments.items()],
        "tf_labels": TIMEFRAME_LABELS,
    })


@app.route("/api/analyze")
def api_analyze():
    viewport = request.args.get("scope") == "viewport"
    source = request.args.get("source", "gold" if viewport else "parquet")
    if viewport and source != "gold":
        return jsonify(error="可见范围分析仅支持黄金实盘"), 400
    if source not in ("parquet", "gold"):
        return jsonify(error="未知数据源"), 400
    data_dir = get_data_dir()
    if source == "parquet" and not data_dir:
        return jsonify({"error": "请先选择数据文件夹"}), 400

    symbol = (request.args.get("symbol") or "").strip()
    if source == "parquet" and not symbol:
        return jsonify({"error": "请选择品种"}), 400

    tf = (request.args.get("tf") or ("M5" if viewport else "D1")).strip().upper()
    try:
        window = int(request.args.get("window", config.DEFAULT_WINDOW))
    except ValueError:
        window = config.DEFAULT_WINDOW
    try:
        n_zones = int(request.args.get("n_zones", config.DEFAULT_N_ZONES))
    except ValueError:
        n_zones = config.DEFAULT_N_ZONES
    use_mtf = request.args.get("mtf", "true").lower() in ("true", "1", "yes")
    direction = (request.args.get("direction") or "long").strip().lower()
    if direction not in DIRECTION_LABELS:
        direction = "long"

    window = max(10, min(window, 500))
    n_zones = max(1, min(n_zones, 8))

    if source == "gold":
        return _analyze_gold(tf, window, n_zones, use_mtf, direction, viewport=viewport)

    try:
        if symbol == SYMBOL and tf in PERIODS and ("start" in request.args or "end" in request.args):
            return _analyze_gold(tf, window, n_zones, use_mtf, direction, data_dir)
        df = load_kline(data_dir, symbol, tf)
    except FileNotFoundError as e:
        return jsonify({"error": str(e)}), 404
    except Exception as e:
        return jsonify({"error": f"读取数据失败: {e}"}), 500

    # 多时间框架：自适应选择邻居周期并加载
    mtf_frames = None
    if use_mtf:
        instruments = list_instruments(data_dir)
        available_tfs = instruments.get(symbol, [])
        neighbors = pick_mtf_timeframes(tf, available_tfs)
        mtf_frames = []
        for ntf, nweight, nwin in neighbors:
            if ntf == tf:
                mtf_frames.append({"tf": ntf, "df": df, "weight": nweight, "window": nwin})
            else:
                try:
                    ndf = load_kline(data_dir, symbol, ntf)
                    if len(ndf) >= 3:
                        mtf_frames.append({"tf": ntf, "df": ndf, "weight": nweight, "window": nwin})
                except Exception:
                    pass  # 该周期数据不存在或读取失败，跳过

    try:
        result = _analyze_df(df, window=window, n_zones=n_zones,
                             symbol=symbol, tf=tf,
                             do_mtf=use_mtf, mtf_frames=mtf_frames,
                             direction=direction)
        result["tf"] = tf
        result["tf_label"] = TIMEFRAME_LABELS.get(tf, tf)
        result["kline"] = _kline_to_json(df, n_bars=150)
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": f"分析失败: {e}"}), 500


@app.route("/api/analyze_all")
def api_analyze_all():
    """一键分析全部品种，返回汇总（不含完整 K 线/density，仅关键指标）"""
    data_dir = get_data_dir()
    if not data_dir:
        return jsonify({"error": "请先选择数据文件夹"}), 400

    tf = (request.args.get("tf") or "D1").strip().upper()
    try:
        window = int(request.args.get("window", config.DEFAULT_WINDOW))
    except ValueError:
        window = config.DEFAULT_WINDOW
    try:
        n_zones = int(request.args.get("n_zones", config.DEFAULT_N_ZONES))
    except ValueError:
        n_zones = config.DEFAULT_N_ZONES
    direction = (request.args.get("direction") or "long").strip().lower()
    if direction not in DIRECTION_LABELS:
        direction = "long"
    window = max(10, min(window, 500))
    n_zones = max(1, min(n_zones, 8))

    instruments = list_instruments(data_dir)
    rows = []
    errors = []

    for symbol, available_tfs in instruments.items():
        if tf not in available_tfs:
            continue
        try:
            df = load_kline(data_dir, symbol, tf)
            if len(df) < 60:
                errors.append({"symbol": symbol, "reason": f"数据不足({len(df)}条)"})
                continue

            current_price = float(df["close"].iloc[-1])
            latest_pct = float(df["pct_chg"].iloc[-1]) if "pct_chg" in df.columns else 0.0
            zones, info = SREngine(n_zones=n_zones * 2).detect(df, symbol)
            if info.get("error"):
                errors.append({"symbol": symbol, "reason": info["error"]})
                continue
            summary = build_summary(zones, df, direction, info)

            sups = [z for z in zones if z["zone_type"] == "support"]
            ress = [z for z in zones if z["zone_type"] == "resistance"]
            n_sup = min(sups, key=lambda z: abs(z["distance_atr"])) if sups else None
            n_res = min(ress, key=lambda z: abs(z["distance_atr"])) if ress else None
            nearest = summary.get("nearest")

            rows.append({
                "symbol": symbol,
                "tf": tf,
                "current_price": round(current_price, 4),
                "change_pct": round(latest_pct, 2),
                "n_zones": len(zones),
                "nearest_support": n_sup["center"] if n_sup else None,
                "nearest_support_dist_pct": n_sup["distance_pct"] if n_sup else None,
                "nearest_resistance": n_res["center"] if n_res else None,
                "nearest_resistance_dist_pct": n_res["distance_pct"] if n_res else None,
                # 双概率（触及 + 守住），来自 data/prob_models.json
                "p_touch": nearest.get("p_touch") if nearest else None,
                "p_hold": nearest.get("p_hold") if nearest else None,
                "p_effective": nearest.get("p_effective") if nearest else None,
                "edge_score": nearest["edge_score"] if nearest else None,
                "n_events": nearest["n_events"] if nearest else None,
                "width_atr": nearest["width_atr"] if nearest else None,
                "nearest_distance_pct": nearest["distance_pct"] if nearest else None,
                "nearest_distance_atr": nearest["distance_atr"] if nearest else None,
                "trend_label": summary["trend_label"],
                "direction": direction,
                "data_bars": len(df),
                "atr_pct": info.get("atr_pct"),
                # 复权状态必须逐行暴露：批量扫描里大部分标的可能缺复权因子而
                # 降级为不复权，如果只在单标的详情页告警，批量表格就会误导用户
                "adjusted": info.get("adjust_source") == "factor_cache",
                "adjust_source": info.get("adjust_source"),
            })
        except Exception as e:
            errors.append({"symbol": symbol, "reason": str(e)})
            continue

    # 排序：优先按"有效概率"（触及 × 守住）降序 —— 这是用户最关心的量；
    # 概率模型未就绪时回退到排序分
    def _sort_key(r):
        if r.get("p_effective") is not None:
            return -r["p_effective"]
        if r.get("edge_score") is not None:
            return -r["edge_score"] / 1e6      # 保证排在有概率的行之后
        return 1e9
    rows.sort(key=_sort_key)

    calib = get_calibration()
    probs = get_prob_models()
    n_adj = sum(1 for r in rows if r.get("adjusted"))
    summary = {
        "total": len(rows) + len(errors),
        "analyzed": len(rows),
        "failed": len(errors),
        "n_adjusted": n_adj,
        "n_unadjusted": len(rows) - n_adj,
        "tf": tf,
        "tf_label": TIMEFRAME_LABELS.get(tf, tf),
        "window": window,
        "n_zones": n_zones,
        "direction": direction,
        "direction_label": DIRECTION_LABELS.get(direction, direction),
        "data_dir": data_dir,
        "calibrated": calib.ok,
        "prob_ready": probs.ok,
    }

    return jsonify({"summary": summary, "rows": rows, "errors": errors})


@app.route("/api/health")
def health():
    return jsonify({"status": "ok", "data_dir": get_data_dir()})


if __name__ == "__main__":
    print("\n" + "=" * 60)
    print("  支撑/阻力位检测 Web 应用")
    print("  访问: http://127.0.0.1:5000")
    print("=" * 60 + "\n")
    # 过滤 werkzeug 开发服务器启动时的 WARNING 提示（本地使用无需理会）
    import logging

    class _SuppressDevWarning(logging.Filter):
        def filter(self, record):
            return "development server" not in record.getMessage()

    logging.getLogger("werkzeug").addFilter(_SuppressDevWarning())
    app.run(host="127.0.0.1", port=5000, debug=True)
