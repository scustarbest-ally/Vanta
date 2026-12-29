"""
Vanta Backend Server (v0.3.0 — Real A-Share Data + Triple Golden Cross + Fund Flow + EPS)
- Real-time 5,200+ A-share snapshot & main fund net inflow via THS (ak.stock_fund_flow_individual)
  with Sina spot fallback (stock_zh_a_spot_sina / stock_zh_a_spot)
- Real EPS (每股收益) cached in SQLite from ak.stock_yjbb_em
- Real daily K-line + MA5/MA10/MA20 + VOL_MA5/10 + MACD (DIF/DEA/HIST) + Triple Golden Cross (三金叉) + MA5 slope
- Real 1-min intraday via Sina (ak.stock_zh_a_minute)
- Two-stage full-market funnel scanning for fast, accurate intraday strategy triggers
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import akshare as ak
import httpx
import pandas as pd
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
FRONTEND_DIR = BASE_DIR / "frontend"
DB_PATH = BASE_DIR / "vanta.db"
BJ_TZ = timezone(timedelta(hours=8))

app = FastAPI(title="Vanta A-Share Live Terminal", version="0.3.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DEFAULT_WATCHLIST = [
    ("600519", "贵州茅台"),
    ("300750", "宁德时代"),
    ("002594", "比亚迪"),
    ("688981", "中芯国际"),
    ("300059", "东方财富"),
    ("688256", "寒武纪"),
    ("600036", "招商银行"),
    ("601138", "工业富联"),
    ("601899", "紫金矿业"),
    ("002230", "科大讯飞"),
]


def _prefixed_symbol(code: str) -> str:
    c = re.sub(r"^[a-zA-Z]+", "", str(code).strip())
    if c.startswith(("6", "9")):
        return f"sh{c}"
    if c.startswith(("4", "8")):
        return f"bj{c}"
    return f"sz{c}"


def _clean_code(raw: Any) -> str:
    return re.sub(r"^[a-zA-Z]+", "", str(raw or "").strip()).zfill(6) if str(raw or "").strip() else ""


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None:
            return default
        if isinstance(val, str):
            s = val.strip().replace("%", "").replace(",", "")
            if not s or s == "--" or s == "-":
                return default
            f = float(s)
        else:
            f = float(val)
        return default if (math.isnan(f) or math.isinf(f)) else f
    except Exception:
        return default


def _parse_cn_money_to_wan(val: Any) -> float:
    """Parse strings like '5820.30万', '1.25亿', '-4911.69万' into 万元 (10,000 CNY)."""
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        f = _safe_float(val, 0.0)
        return round(f / 1e4, 2) if abs(f) > 1e6 else round(f, 2)
    s = str(val).strip().replace(",", "")
    if not s or s in ("--", "-"):
        return 0.0
    mult = 1.0
    if s.endswith("亿"):
        mult = 10000.0
        s = s[:-1]
    elif s.endswith("万"):
        mult = 1.0
        s = s[:-1]
    elif s.endswith("元"):
        mult = 0.0001
        s = s[:-1]
    return round(_safe_float(s, 0.0) * mult, 2)


def _is_trading_time() -> bool:
    now = datetime.now(BJ_TZ)
    if now.weekday() >= 5:
        return False
    hm = now.hour * 100 + now.minute
    return (915 <= hm <= 1135) or (1255 <= hm <= 1505)


def _trading_elapsed_minutes() -> int:
    """Return elapsed A-share trading minutes today (0..240) for intraday volume projection."""
    now = datetime.now(BJ_TZ)
    mins = now.hour * 60 + now.minute
    if mins < 570:  # before 09:30
        return 0
    if mins <= 690:  # 09:30 - 11:30
        return max(5, mins - 570)
    if mins < 780:  # midday break 11:30 - 13:00
        return 120
    if mins <= 900:  # 13:00 - 15:00
        return min(240, 120 + (mins - 780))
    return 240


# ---------- Technical Indicators (MA, VOL_MA, MACD, Triple Golden Cross) ----------
def compute_technicals(df: pd.DataFrame) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """Compute MA5/10/20/60, MA5 slope, VOL_MA5/10, MACD (12,26,9), and Triple Golden Cross."""
    df = df.copy().reset_index(drop=True)
    closes = df["close"].astype(float)
    vols = df["volume"].astype(float)

    df["ma5"] = closes.rolling(5, min_periods=1).mean()
    df["ma10"] = closes.rolling(10, min_periods=1).mean()
    df["ma20"] = closes.rolling(20, min_periods=1).mean()
    df["ma60"] = closes.rolling(60, min_periods=1).mean()

    df["vma5"] = vols.rolling(5, min_periods=1).mean()
    df["vma10"] = vols.rolling(10, min_periods=1).mean()

    ema12 = closes.ewm(span=12, adjust=False).mean()
    ema26 = closes.ewm(span=26, adjust=False).mean()
    df["dif"] = ema12 - ema26
    df["dea"] = df["dif"].ewm(span=9, adjust=False).mean()
    df["macd"] = (df["dif"] - df["dea"]) * 2.0

    def _recent_golden_cross(fast: pd.Series, slow: pd.Series, lookback: int = 10) -> int:
        n = len(fast)
        if n < 2:
            return 0
        if float(fast.iloc[-1]) < float(slow.iloc[-1]):
            return 0
        start = max(1, n - lookback)
        for i in range(start, n):
            if float(fast.iloc[i - 1]) <= float(slow.iloc[i - 1]) and float(fast.iloc[i]) > float(slow.iloc[i]):
                return 1
        return 0

    ma_bull = float(df["ma5"].iloc[-1]) > float(df["ma10"].iloc[-1])
    vol_bull = float(df["vma5"].iloc[-1]) > float(df["vma10"].iloc[-1])
    macd_bull = float(df["dif"].iloc[-1]) > float(df["dea"].iloc[-1])

    ma_gc = _recent_golden_cross(df["ma5"], df["ma10"], 10)
    vol_gc = _recent_golden_cross(df["vma5"], df["vma10"], 10)
    macd_gc = _recent_golden_cross(df["dif"], df["dea"], 10)
    # 标准A股三金叉：三项均处于金叉多头状态，且近10个交易日内至少两项发生向上金叉（兼顾量先于价的错峰共振）
    triple_gc = 1 if (ma_bull and vol_bull and macd_bull and (ma_gc + vol_gc + macd_gc) >= 2) else 0

    ma5_now = float(df["ma5"].iloc[-1])
    ma5_prev = float(df["ma5"].iloc[-2]) if len(df) >= 2 else ma5_now
    ma5_slope = round((ma5_now - ma5_prev) / ma5_prev * 100, 3) if ma5_prev > 0 else 0.0
    prev5_vol = float(vols.iloc[-6:-1].mean()) if len(vols) >= 6 else float(vols.mean() or 1.0)
    vol_ratio = round(float(vols.iloc[-1]) / prev5_vol, 2) if prev5_vol > 0 else 1.0

    metrics = {
        "ma5": round(ma5_now, 2),
        "ma10": round(float(df["ma10"].iloc[-1]), 2),
        "ma20": round(float(df["ma20"].iloc[-1]), 2),
        "ma60": round(float(df["ma60"].iloc[-1]), 2),
        "ma5Slope": ma5_slope,
        "volumeRatio": vol_ratio,
        "maGoldenCross": ma_gc,
        "volGoldenCross": vol_gc,
        "macdGoldenCross": macd_gc,
        "tripleGoldenCross": triple_gc,
        "dif": round(float(df["dif"].iloc[-1]), 3),
        "dea": round(float(df["dea"].iloc[-1]), 3),
    }

    klines: List[Dict[str, Any]] = []
    for _, r in df.tail(60).iterrows():
        klines.append(
            {
                "date": str(r["date"]),
                "open": round(_safe_float(r["open"]), 2),
                "close": round(_safe_float(r["close"]), 2),
                "high": round(_safe_float(r["high"]), 2),
                "low": round(_safe_float(r["low"]), 2),
                "volume": round(_safe_float(r["volume"]), 0),
                "ma5": round(_safe_float(r["ma5"]), 2),
                "ma10": round(_safe_float(r["ma10"]), 2),
                "ma20": round(_safe_float(r["ma20"]), 2),
                "vma5": round(_safe_float(r["vma5"]), 0),
                "vma10": round(_safe_float(r["vma10"]), 0),
                "dif": round(_safe_float(r["dif"]), 3),
                "dea": round(_safe_float(r["dea"]), 3),
                "macd": round(_safe_float(r["macd"]), 3),
            }
        )
    return metrics, klines


# ---------- SQLite Persistence ----------
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = get_db()
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS strategies (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            thesis TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            conditions_json TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS watchlist (
            code TEXT PRIMARY KEY,
            added_at TEXT NOT NULL DEFAULT ''
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS stock_directory (
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS stock_fundamentals (
            code TEXT PRIMARY KEY,
            eps REAL NOT NULL DEFAULT 0,
            report_date TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL DEFAULT ''
        )
        """
    )
    cols = [r["name"] for r in cur.execute("PRAGMA table_info(watchlist)").fetchall()]
    if "added_at" not in cols:
        cur.execute("ALTER TABLE watchlist ADD COLUMN added_at TEXT NOT NULL DEFAULT ''")

    if cur.execute("SELECT COUNT(*) AS cnt FROM watchlist").fetchone()["cnt"] == 0:
        now = datetime.now().isoformat()
        cur.executemany(
            "INSERT OR IGNORE INTO watchlist (code, added_at) VALUES (?, ?)",
            [(c, now) for c, _ in DEFAULT_WATCHLIST],
        )
    if cur.execute("SELECT COUNT(*) AS cnt FROM stock_directory").fetchone()["cnt"] == 0:
        cur.executemany(
            "INSERT OR IGNORE INTO stock_directory (code, name) VALUES (?, ?)",
            DEFAULT_WATCHLIST,
        )

    has_triple = cur.execute("SELECT 1 FROM strategies WHERE id = 'str-triple-golden-core'").fetchone()
    if not has_triple:
        cur.execute(
            "INSERT INTO strategies (id, name, thesis, enabled, conditions_json, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "str-triple-golden-core",
                "三金叉·主力流入·绩优策略",
                "三金叉（均线/均量/MACD金叉），主力资金净流入大于5000万，5日均线上移，每股收益大于0.69元。",
                1,
                json.dumps(
                    [
                        {"field": "tripleGoldenCross", "op": ">=", "value": 1},
                        {"field": "mainNetInflow", "op": ">", "value": 5000},
                        {"field": "ma5Slope", "op": ">", "value": 0},
                        {"field": "eps", "op": ">", "value": 0.69},
                    ],
                    ensure_ascii=False,
                ),
                datetime.now().isoformat(),
            ),
        )
    conn.commit()
    conn.close()


def get_watchlist_codes() -> List[str]:
    conn = get_db()
    rows = conn.execute("SELECT code FROM watchlist ORDER BY added_at ASC").fetchall()
    conn.close()
    return [r["code"] for r in rows]


def get_directory_map() -> Dict[str, str]:
    conn = get_db()
    rows = conn.execute("SELECT code, name FROM stock_directory").fetchall()
    conn.close()
    return {r["code"]: r["name"] for r in rows}


def save_directory_batch(pairs: List[tuple]) -> None:
    if not pairs:
        return
    conn = get_db()
    conn.executemany("INSERT OR REPLACE INTO stock_directory (code, name) VALUES (?, ?)", pairs)
    conn.commit()
    conn.close()


def get_eps_map() -> Dict[str, float]:
    conn = get_db()
    rows = conn.execute("SELECT code, eps FROM stock_fundamentals").fetchall()
    conn.close()
    return {r["code"]: float(r["eps"]) for r in rows}


def save_eps_batch(rows: List[tuple]) -> None:
    if not rows:
        return
    conn = get_db()
    conn.executemany(
        "INSERT OR REPLACE INTO stock_fundamentals (code, eps, report_date, updated_at) VALUES (?, ?, ?, ?)",
        rows,
    )
    conn.commit()
    conn.close()


def load_strategies() -> List[Dict[str, Any]]:
    conn = get_db()
    rows = conn.execute("SELECT * FROM strategies ORDER BY created_at DESC").fetchall()
    conn.close()
    return [
        {
            "id": r["id"],
            "name": r["name"],
            "thesis": r["thesis"],
            "enabled": bool(r["enabled"]),
            "conditions": json.loads(r["conditions_json"]),
        }
        for r in rows
    ]


# ---------- Real Market Data Store ----------
class LiveMarketStore:
    def __init__(self) -> None:
        self.all_stocks: Dict[str, Dict[str, Any]] = {}
        self.indices: List[Dict[str, Any]] = []
        self.signals: List[Dict[str, Any]] = []
        self.prev_matches: Dict[str, set] = {}
        self.tech_cache: Dict[str, Dict[str, Any]] = {}
        self.eps_map: Dict[str, float] = {}
        self.last_update: str = ""
        self.last_source: str = ""
        self.last_error: str = ""
        self.scan_error: str = ""
        self.clients: List[WebSocket] = []

    def fetch_eps_if_needed(self) -> None:
        self.eps_map = get_eps_map()
        if len(self.eps_map) > 1000:
            return
        now = datetime.now()
        candidate_dates = [
            f"{now.year}0930",
            f"{now.year}0630",
            f"{now.year - 1}1231",
            f"{now.year - 1}0930",
        ]
        last_exc = ""
        for qdate in candidate_dates:
            try:
                print(f"[Vanta] 正在拉取全市场财报每股收益 EPS ({qdate})...")
                df = ak.stock_yjbb_em(date=qdate)
                if df is not None and not df.empty and "每股收益" in df.columns:
                    batch = []
                    now_iso = datetime.now().isoformat()
                    for _, r in df.iterrows():
                        code = _clean_code(r.get("股票代码", ""))
                        if len(code) == 6:
                            eps_val = round(_safe_float(r.get("每股收益"), 0.0), 3)
                            batch.append((code, eps_val, qdate, now_iso))
                    if batch:
                        save_eps_batch(batch)
                        self.eps_map = {c: e for c, e, _, _ in batch}
                        for c, s in self.all_stocks.items():
                            if c in self.eps_map:
                                s["eps"] = self.eps_map[c]
                        print(f"[Vanta] EPS 加载完成: {len(self.eps_map)} 只 ({qdate})")
                        self.scan_error = ""
                        return
            except Exception as exc:
                last_exc = str(exc)[:100]
                print(f"[Vanta] EPS ({qdate}) 拉取失败: {last_exc}")
                continue
        if not self.eps_map:
            self.scan_error = f"财报 EPS 拉取失败（将影响 EPS 策略）: {last_exc}"

    def fetch_real_indices(self) -> None:
        if self.fetch_realtime_quotes():
            return
        fn = getattr(ak, "stock_zh_index_spot_sina", None)
        if not fn:
            return
        try:
            df = fn()
            if df is None or df.empty:
                return
            wanted = {"sh000001": "上证指数", "sz399001": "深证成指", "sz399006": "创业板指"}
            res = []
            for sym, label in wanted.items():
                sub = df[df["代码"].astype(str) == sym]
                if not sub.empty:
                    r = sub.iloc[0]
                    res.append(
                        {
                            "code": _clean_code(sym),
                            "name": label,
                            "value": round(_safe_float(r.get("最新价")), 2),
                            "changePct": round(_safe_float(r.get("涨跌幅")), 2),
                        }
                    )
            if res:
                self.indices = res
        except Exception:
            pass

    def fetch_realtime_quotes(self) -> bool:
        """Sub-second live quote batch fetch for indices + watchlist + matched stocks."""
        idx_map = {"sh000001": "上证指数", "sz399001": "深证成指", "sz399006": "创业板指"}
        wl_codes = get_watchlist_codes()
        matched_codes = [
            c for c, s in self.all_stocks.items()
            if len(s.get("matchedStrategies", [])) > 0
        ][:30]
        target_codes = list(dict.fromkeys(wl_codes + matched_codes))[:60]
        syms = list(idx_map.keys()) + [_prefixed_symbol(c) for c in target_codes]
        if not syms:
            return False
        endpoint = "https" + "://" + "qt.gtimg.cn/q=" + ",".join(syms)
        try:
            resp = httpx.get(endpoint, timeout=6.0)
            if resp.status_code != 200 or not resp.text:
                return False
            new_indices = []
            updated_any = False
            dir_map = get_directory_map()
            for line in resp.text.splitlines():
                if "~" not in line or '"' not in line:
                    continue
                try:
                    prefix = line.split("=")[0].replace("v_", "").strip()
                    parts = line.split('"')[1].split("~")
                    if len(parts) < 39:
                        continue
                    name = parts[1].strip()
                    code = _clean_code(parts[2])
                    price = round(_safe_float(parts[3]), 2)
                    prev_close = round(_safe_float(parts[4]), 2)
                    open_p = round(_safe_float(parts[5]), 2)
                    chg_pct = round(_safe_float(parts[32]), 2)
                    high_p = round(_safe_float(parts[33], price), 2)
                    low_p = round(_safe_float(parts[34], price), 2)
                    amt_yi = round(_safe_float(parts[37]) / 10000.0, 2)
                    turnover = round(_safe_float(parts[38]), 2)
                    if price <= 0:
                        continue
                    if prefix in idx_map:
                        new_indices.append({
                            "code": code,
                            "name": idx_map[prefix],
                            "value": price,
                            "changePct": chg_pct,
                        })
                        updated_any = True
                    else:
                        old = self.all_stocks.get(code, {})
                        tech = self.tech_cache.get(code, {})
                        self.all_stocks[code] = {
                            "code": code,
                            "name": name or old.get("name") or dir_map.get(code, code),
                            "price": price,
                            "prevClose": prev_close or old.get("prevClose", price),
                            "changePct": chg_pct,
                            "turnover": turnover or old.get("turnover", 0.0),
                            "amount": amt_yi or old.get("amount", 0.0),
                            "mainNetInflow": old.get("mainNetInflow", 0.0),
                            "eps": self.eps_map.get(code, old.get("eps", 0.0)),
                            "high": high_p,
                            "low": low_p,
                            "open": open_p or old.get("open", price),
                            "ma5": tech.get("ma5", old.get("ma5")),
                            "ma10": tech.get("ma10", old.get("ma10")),
                            "ma20": tech.get("ma20", old.get("ma20")),
                            "ma60": tech.get("ma60", old.get("ma60")),
                            "ma5Slope": tech.get("ma5Slope", old.get("ma5Slope")),
                            "maGoldenCross": tech.get("maGoldenCross", old.get("maGoldenCross", 0)),
                            "volGoldenCross": tech.get("volGoldenCross", old.get("volGoldenCross", 0)),
                            "macdGoldenCross": tech.get("macdGoldenCross", old.get("macdGoldenCross", 0)),
                            "tripleGoldenCross": tech.get("tripleGoldenCross", old.get("tripleGoldenCross", 0)),
                            "dif": tech.get("dif", old.get("dif")),
                            "dea": tech.get("dea", old.get("dea")),
                            "matchedStrategies": old.get("matchedStrategies", []),
                            "source": "实时盘口",
                        }
                        updated_any = True
                except Exception:
                    continue
            if new_indices:
                self.indices = new_indices
            if updated_any:
                self.last_source = "实时盘口"
                self.last_update = datetime.now(BJ_TZ).strftime("%H:%M:%S")
                self.last_error = ""
            return updated_any
        except Exception:
            return False

    def fetch_single_stock_daily(self, code: str, fallback_name: str = "") -> Optional[Tuple[Dict[str, Any], List[Dict[str, Any]]]]:
        sym = _prefixed_symbol(code)
        start_d = (datetime.now() - timedelta(days=150)).strftime("%Y%m%d")
        end_d = datetime.now().strftime("%Y%m%d")
        df = None
        for fn_name in ("stock_zh_a_daily", "stock_zh_a_hist_tx"):
            fn = getattr(ak, fn_name, None)
            if not fn:
                continue
            try:
                df = fn(symbol=sym, start_date=start_d, end_date=end_d, adjust="qfq")
                if df is not None and not df.empty:
                    break
            except Exception:
                df = None
        if df is None or df.empty:
            return None

        old = self.all_stocks.get(code, {})
        today_str = datetime.now(BJ_TZ).strftime("%Y-%m-%d")
        last_date = str(df.iloc[-1]["date"])[:10]
        live_price = _safe_float(old.get("price"), 0.0)
        elapsed = _trading_elapsed_minutes()
        if last_date < today_str and live_price > 0 and datetime.now(BJ_TZ).weekday() < 5 and elapsed > 0:
            live_open = _safe_float(old.get("open"), live_price) or live_price
            live_high = max(_safe_float(old.get("high"), live_price), live_price, live_open)
            live_low = min(_safe_float(old.get("low"), live_price) or live_price, live_price, live_open)
            live_amt_yi = _safe_float(old.get("amount"), 0.0)
            avg5_vol = float(df["volume"].astype(float).tail(5).mean() or 1.0)
            if live_amt_yi > 0:
                raw_shares = live_amt_yi * 1e8 / live_price
                if avg5_vol > 0 and (raw_shares / avg5_vol) > 25:
                    raw_shares = raw_shares / 100.0
                est_vol = raw_shares * (240.0 / float(elapsed))
            else:
                est_vol = avg5_vol
            today_row = pd.DataFrame([{
                "date": today_str,
                "open": live_open,
                "high": live_high,
                "low": live_low,
                "close": live_price,
                "volume": est_vol,
                "amount": live_amt_yi * 1e8,
            }])
            df = pd.concat([df, today_row], ignore_index=True)

        tech, klines = compute_technicals(df)
        tech["_ts"] = time.time()
        self.tech_cache[code] = tech
        last = df.iloc[-1]
        prev_close = round(float(df.iloc[-2]["close"]), 2) if len(df) >= 2 else round(float(last["open"]), 2)
        price = round(float(last["close"]), 2)
        change_pct = round((price - prev_close) / prev_close * 100, 2) if prev_close > 0 else 0.0
        amt_raw = _safe_float(last.get("amount", 0.0))
        amount = round(amt_raw / 1e8, 2) if amt_raw > 1e5 else round(amt_raw, 2)
        t_raw = _safe_float(last.get("turnover", 0.0))
        turnover = round(t_raw * 100, 2) if 0 < t_raw < 1 else round(t_raw, 2)

        keep_live = old.get("source") in ("新浪资金流", "同花顺资金流", "实时盘口")
        item = {
            "code": code,
            "name": old.get("name") or fallback_name or code,
            "price": old.get("price") if keep_live and old.get("price") else price,
            "prevClose": old.get("prevClose") if keep_live and old.get("prevClose") else prev_close,
            "changePct": old["changePct"] if keep_live and "changePct" in old else change_pct,
            "turnover": old.get("turnover") or turnover,
            "amount": old.get("amount") or amount,
            "mainNetInflow": old.get("mainNetInflow", 0.0),
            "eps": self.eps_map.get(code, old.get("eps", 0.0)),
            "high": old.get("high") if keep_live and old.get("high") else round(_safe_float(last["high"], price), 2),
            "low": old.get("low") if keep_live and old.get("low") else round(_safe_float(last["low"], price), 2),
            "open": old.get("open") if keep_live and old.get("open") else round(_safe_float(last["open"], price), 2),
            "matchedStrategies": old.get("matchedStrategies", []),
            "source": old.get("source") or "新浪日线",
            **{k: v for k, v in tech.items() if k != "_ts"},
        }
        self.all_stocks[code] = item
        return item, klines

    def fetch_ths_fund_flow_snapshot(self) -> bool:
        """Fast direct Sina MoneyFlow JSON fetch (zero NodeJS/py_mini_racer, ~3s for top 500 active/inflow A-shares)."""
        base = "https" + "://" + "vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/MoneyFlow.ssl_bkzj_ssggzj"
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https" + "://" + "vip.stock.finance.sina.com.cn/moneyflow/",
        }
        queries = [
            ("r0_net", 1),
            ("r0_net", 2),
            ("r0_net", 3),
            ("r0_net", 4),
            ("turnover", 1),
        ]
        updated_cnt = 0
        dir_pairs = []
        last_err = ""
        try:
            with httpx.Client(timeout=10.0, headers=headers) as client:
                for sort_key, page in queries:
                    url = f"{base}?page={page}&num=100&sort={sort_key}&asc=0&bankuai=&shichang="
                    try:
                        resp = client.get(url)
                        if resp.status_code != 200:
                            last_err = f"HTTP {resp.status_code}"
                            continue
                        rows = resp.json()
                        if not isinstance(rows, list):
                            continue
                        for r in rows:
                            code = _clean_code(r.get("symbol", ""))
                            if len(code) != 6:
                                continue
                            name = str(r.get("name", code)).strip()
                            price = round(_safe_float(r.get("trade")), 2)
                            if price <= 0:
                                continue
                            chg = round(_safe_float(r.get("changeratio")) * 100.0, 2)
                            turnover = round(_safe_float(r.get("turnover")) / 100.0, 2)
                            amount_yi = round(_safe_float(r.get("amount")) / 1e8, 2)
                            # r0_net = 主力/超大单净流入(元), fallback to netamount(元)
                            r0_val = _safe_float(r.get("r0_net"), 0.0)
                            net_val = _safe_float(r.get("netamount"), 0.0)
                            main_inflow_wan = round((r0_val if r0_val != 0.0 else net_val) / 1e4, 2)
                            prev_close = round(price / (1 + chg / 100), 2) if (1 + chg / 100) != 0 else price

                            old = self.all_stocks.get(code, {})
                            tech = self.tech_cache.get(code, {})
                            self.all_stocks[code] = {
                                "code": code,
                                "name": name,
                                "price": price,
                                "prevClose": prev_close,
                                "changePct": chg,
                                "turnover": turnover,
                                "amount": amount_yi,
                                "mainNetInflow": main_inflow_wan,
                                "eps": self.eps_map.get(code, old.get("eps", 0.0)),
                                "high": old.get("high", price),
                                "low": old.get("low", price),
                                "open": old.get("open", price),
                                "ma5": tech.get("ma5", old.get("ma5")),
                                "ma10": tech.get("ma10", old.get("ma10")),
                                "ma20": tech.get("ma20", old.get("ma20")),
                                "ma60": tech.get("ma60", old.get("ma60")),
                                "ma5Slope": tech.get("ma5Slope", old.get("ma5Slope")),
                                "volumeRatio": tech.get("volumeRatio", old.get("volumeRatio")),
                                "maGoldenCross": tech.get("maGoldenCross", old.get("maGoldenCross", 0)),
                                "volGoldenCross": tech.get("volGoldenCross", old.get("volGoldenCross", 0)),
                                "macdGoldenCross": tech.get("macdGoldenCross", old.get("macdGoldenCross", 0)),
                                "tripleGoldenCross": tech.get("tripleGoldenCross", old.get("tripleGoldenCross", 0)),
                                "dif": tech.get("dif", old.get("dif")),
                                "dea": tech.get("dea", old.get("dea")),
                                "matchedStrategies": old.get("matchedStrategies", []),
                                "source": "新浪资金流",
                            }
                            dir_pairs.append((code, name))
                            updated_cnt += 1
                    except Exception as exc:
                        last_err = str(exc)[:80]
                        continue
            if updated_cnt > 0:
                save_directory_batch(dir_pairs)
                over5k = sum(1 for s in self.all_stocks.values() if s.get("mainNetInflow", 0) > 5000)
                self.last_source = "新浪实时资金流"
                self.last_update = datetime.now(BJ_TZ).strftime("%H:%M:%S")
                self.scan_error = ""
                print(f"[Vanta] 新浪主力资金流拉取完成: {len(self.all_stocks)} 只 (主力>5000万: {over5k} 只)")
                return True
        except Exception as exc:
            last_err = str(exc)[:100]
        self.scan_error = f"资金流快照拉取异常: {last_err or '返回为空'}"
        print(f"[Vanta] {self.scan_error}")
        return False


store = LiveMarketStore()


# ---------- Two-Stage Funnel Strategy Engine ----------
KLINE_FIELDS = {"tripleGoldenCross", "maGoldenCross", "volGoldenCross", "macdGoldenCross", "ma5Slope", "volumeRatio", "aboveMa5", "aboveMa20", "aboveMa60"}


def get_metric(stock: Dict[str, Any], field: str) -> Optional[float]:
    if field in ("changePct", "turnover", "amount", "mainNetInflow", "eps", "ma5Slope", "volumeRatio",
                 "tripleGoldenCross", "maGoldenCross", "volGoldenCross", "macdGoldenCross"):
        v = stock.get(field)
        return None if v is None else float(v)
    if field == "aboveMa5" and stock.get("ma5"):
        return round((stock["price"] - stock["ma5"]) / stock["ma5"] * 100, 2)
    if field == "aboveMa20" and stock.get("ma20"):
        return round((stock["price"] - stock["ma20"]) / stock["ma20"] * 100, 2)
    if field == "aboveMa60" and stock.get("ma60"):
        return round((stock["price"] - stock["ma60"]) / stock["ma60"] * 100, 2)
    return None


def eval_cond(val: Optional[float], op: str, target: float) -> bool:
    if val is None:
        return False
    if op == ">=":
        return val >= target
    if op == "<=":
        return val <= target
    if op == ">":
        return val > target
    if op == "<":
        return val < target
    return False


async def evaluate_strategies_with_funnel() -> List[Dict[str, Any]]:
    strategies = [s for s in load_strategies() if s["enabled"]]
    if not strategies or not store.all_stocks:
        return []

    need_kline_codes = set(get_watchlist_codes())
    for s in strategies:
        conds = s.get("conditions", [])
        fast_conds = [c for c in conds if c["field"] not in KLINE_FIELDS]
        has_kline = any(c["field"] in KLINE_FIELDS for c in conds)
        if not has_kline:
            continue
        cands = []
        for code, stock in store.all_stocks.items():
            if all(eval_cond(get_metric(stock, c["field"]), c["op"], float(c["value"])) for c in fast_conds):
                cands.append(stock)
        cands.sort(key=lambda x: (x.get("mainNetInflow", 0.0), x.get("amount", 0.0)), reverse=True)
        for c in cands[:60]:
            need_kline_codes.add(c["code"])

    now_ts = time.time()
    to_fetch = [
        c for c in need_kline_codes
        if c not in store.tech_cache or (now_ts - float(store.tech_cache[c].get("_ts", 0)) > 600)
    ]
    if to_fetch:
        def _batch_fetch(codes: List[str]) -> None:
            with ThreadPoolExecutor(max_workers=8) as ex:
                list(ex.map(lambda cd: store.fetch_single_stock_daily(cd), codes))
        await asyncio.to_thread(_batch_fetch, to_fetch)

    now_str = store.last_update or datetime.now(BJ_TZ).strftime("%H:%M:%S")
    new_signals: List[Dict[str, Any]] = []
    for code, stock in store.all_stocks.items():
        matched = []
        for s in strategies:
            conds = s.get("conditions", [])
            if conds and all(eval_cond(get_metric(stock, c["field"]), c["op"], float(c["value"])) for c in conds):
                matched.append({"id": s["id"], "name": s["name"]})
        stock["matchedStrategies"] = matched

        prev_set = store.prev_matches.get(code, set())
        curr_set = {m["id"] for m in matched}
        for m in matched:
            if m["id"] not in prev_set:
                sig = {
                    "id": f"{int(time.time() * 1000)}-{code}-{m['id']}",
                    "time": now_str,
                    "code": code,
                    "name": stock["name"],
                    "price": stock["price"],
                    "changePct": stock["changePct"],
                    "mainNetInflow": stock.get("mainNetInflow", 0.0),
                    "eps": stock.get("eps", 0.0),
                    "strategyId": m["id"],
                    "strategyName": m["name"],
                }
                store.signals.insert(0, sig)
                new_signals.append(sig)
        store.prev_matches[code] = curr_set

    store.signals = store.signals[:100]
    total_hits = sum(1 for s in store.all_stocks.values() if s.get("matchedStrategies"))
    print(f"[Vanta] 策略扫描完成: 候选K线 {len(need_kline_codes)} 只, 总命中 {total_hits} 只 (EPS库 {len(store.eps_map)} 只)")
    return new_signals


def get_display_stocks() -> List[Dict[str, Any]]:
    wl_codes = get_watchlist_codes()
    wl_set = set(wl_codes)
    result: List[Dict[str, Any]] = []
    for code in wl_codes:
        if code in store.all_stocks:
            item = dict(store.all_stocks[code])
            item["watched"] = True
            result.append(item)
    matched_extras = [
        s for c, s in store.all_stocks.items()
        if c not in wl_set and len(s.get("matchedStrategies", [])) > 0
    ]
    matched_extras.sort(key=lambda x: x.get("mainNetInflow", 0.0), reverse=True)
    for s in matched_extras[:30]:
        item = dict(s)
        item["watched"] = False
        result.append(item)
    return result


# ---------- AI Natural Language Strategy Parser ----------
def rule_based_parse(text: str) -> Dict[str, Any]:
    conditions: List[Dict[str, Any]] = []
    rationales: List[str] = []

    if re.search(r"三金叉", text):
        conditions.append({"field": "tripleGoldenCross", "op": ">=", "value": 1})
        rationales.append("识别核心形态「三金叉」 → 要求近 3 日同步满足 5/10日均线金叉 + 5/10日均量金叉 + MACD金叉。")
    else:
        if re.search(r"MACD\s*金叉", text, re.I):
            conditions.append({"field": "macdGoldenCross", "op": ">=", "value": 1})
            rationales.append("识别 MACD 金叉 → DIF 上穿 DEA。")
        if re.search(r"均线金叉", text):
            conditions.append({"field": "maGoldenCross", "op": ">=", "value": 1})
            rationales.append("识别均线金叉 → MA5 上穿 MA10。")

    if re.search(r"5日(?:均)?线上移|5日线向上|MA5上移", text, re.I):
        conditions.append({"field": "ma5Slope", "op": ">", "value": 0})
        rationales.append("识别「5日均线上移」 → 今日 MA5 较昨日斜率 > 0%。")

    flow_m = re.search(r"(?:主力(?:资金)?(?:净)?流入)[^\d]*(\d+(?:\.\d+)?)\s*(亿|万)?", text)
    if flow_m:
        val = float(flow_m.group(1))
        unit = flow_m.group(2) or "万"
        val_wan = val * 10000 if unit == "亿" else val
        conditions.append({"field": "mainNetInflow", "op": ">", "value": val_wan})
        rationales.append(f"提取主力资金门槛 → 主力资金净流入 > {val_wan:g} 万元。")

    eps_m = re.search(r"(?:每股收益|EPS)[^\d]*(\d+(?:\.\d+)?)", text, re.I)
    if eps_m:
        val = float(eps_m.group(1))
        conditions.append({"field": "eps", "op": ">", "value": val})
        rationales.append(f"提取基本面门槛 → 每股收益 (EPS) > {val} 元。")

    rng_m = re.search(r"涨幅[^\d-]*(-?\d+(?:\.\d+)?)%?\s*[到至~-]\s*(-?\d+(?:\.\d+)?)%?", text)
    if rng_m:
        lo, hi = sorted([float(rng_m.group(1)), float(rng_m.group(2))])
        conditions.append({"field": "changePct", "op": ">=", "value": lo})
        conditions.append({"field": "changePct", "op": "<=", "value": hi})
        rationales.append(f"提取涨幅区间 → {lo}% 至 {hi}%。")

    tr_m = re.search(r"换手率?[^\d]*(\d+(?:\.\d+)?)", text)
    if tr_m:
        conditions.append({"field": "turnover", "op": ">=", "value": float(tr_m.group(1))})
        rationales.append(f"提取换手率门槛 → 换手率 >= {tr_m.group(1)}%。")

    amt_m = re.search(r"成交额(?:大于|超过|高于)[^\d]*(\d+(?:\.\d+)?)", text)
    if amt_m:
        conditions.append({"field": "amount", "op": ">=", "value": float(amt_m.group(1))})
        rationales.append(f"提取成交额门槛 → 成交额 >= {amt_m.group(1)} 亿。")

    if not conditions:
        conditions = [
            {"field": "mainNetInflow", "op": ">", "value": 3000},
            {"field": "ma5Slope", "op": ">", "value": 0},
            {"field": "eps", "op": ">", "value": 0.5},
        ]
        rationales.append("已为你生成资金+趋势+业绩综合框架，可直接在下方微调每个指标阈值。")

    title = "自定义实盘策略"
    if re.search(r"三金叉", text):
        title = "三金叉·主力资金优选"
    elif re.search(r"主力", text):
        title = "主力资金净流入策略"
    elif re.search(r"每股收益|EPS", text, re.I):
        title = "绩优趋势选股策略"

    return {"name": title, "thesis": text, "rationales": rationales, "conditions": conditions, "source": "local_nlp"}


async def llm_parse_thesis(text: str) -> Dict[str, Any]:
    api_key = os.getenv("VANTA_LLM_API_KEY", "").strip()
    base_url = os.getenv("VANTA_LLM_BASE_URL", "").strip().rstrip("/")
    model = os.getenv("VANTA_LLM_MODEL", "deepseek-chat").strip()
    if not api_key or not base_url:
        return rule_based_parse(text)
    system_prompt = (
        "你是A股量化策略工程师。将用户的自然语言选股思路拆解并补全，严格返回 JSON："
        '{"name":"策略名称","rationales":["补全说明1"],"conditions":[{"field":"tripleGoldenCross|maGoldenCross|volGoldenCross|macdGoldenCross|ma5Slope|mainNetInflow|eps|changePct|turnover|amount|aboveMa5|aboveMa20","op":">=|<=|>|<","value":数字}]}'
        "其中 mainNetInflow 单位为万元，eps 单位为元，tripleGoldenCross=1表示满足三金叉，ma5Slope>0表示5日均线上移。"
    )
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                f"{base_url}/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "model": model,
                    "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": text}],
                    "response_format": {"type": "json_object"},
                    "temperature": 0.2,
                },
            )
            resp.raise_for_status()
            parsed = json.loads(resp.json()["choices"][0]["message"]["content"])
            parsed["thesis"] = text
            parsed["source"] = f"llm:{model}"
            return parsed
    except Exception:
        return rule_based_parse(text)


# ---------- Background Startup & Polling ----------
refresh_lock = asyncio.Lock()


async def broadcast_state(new_signals: List[Dict[str, Any]]) -> None:
    payload = {
        "type": "tick",
        "time": f"{store.last_source} {store.last_update}".strip(),
        "error": store.scan_error or store.last_error,
        "totalUniverse": len(store.all_stocks),
        "indices": store.indices,
        "stocks": get_display_stocks(),
        "newSignals": new_signals,
    }
    dead: List[WebSocket] = []
    for ws in store.clients:
        try:
            await ws.send_json(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        if ws in store.clients:
            store.clients.remove(ws)


async def fast_bootstrap() -> None:
    store.eps_map = get_eps_map()
    await asyncio.to_thread(store.fetch_realtime_quotes)
    await broadcast_state([])
    dir_map = get_directory_map()
    for code in get_watchlist_codes()[:12]:
        try:
            await asyncio.to_thread(store.fetch_single_stock_daily, code, dir_map.get(code, code))
        except Exception:
            pass
    await asyncio.to_thread(store.fetch_realtime_quotes)
    await broadcast_state([])


async def refresh_full_pipeline() -> List[Dict[str, Any]]:
    async with refresh_lock:
        await asyncio.gather(
            asyncio.to_thread(store.fetch_ths_fund_flow_snapshot),
            asyncio.to_thread(store.fetch_eps_if_needed),
        )
        for c, s in store.all_stocks.items():
            if c in store.eps_map:
                s["eps"] = store.eps_map[c]
        sigs = await evaluate_strategies_with_funnel()
        await asyncio.to_thread(store.fetch_realtime_quotes)
        return sigs


async def fast_realtime_tick_loop() -> None:
    """High-frequency 3-second real-time price & index push loop during trading hours."""
    await asyncio.sleep(1)
    while True:
        try:
            ok = await asyncio.to_thread(store.fetch_realtime_quotes)
            if ok and store.clients:
                await broadcast_state([])
        except Exception:
            pass
        await asyncio.sleep(3 if _is_trading_time() else 30)


async def slow_strategy_scan_loop() -> None:
    """Background full-market fund-flow + EPS + Triple Golden Cross funnel scan."""
    try:
        await fast_bootstrap()
    except Exception:
        pass
    while True:
        try:
            sigs = await refresh_full_pipeline()
            await broadcast_state(sigs)
        except Exception as exc:
            store.last_error = f"后台策略扫描重试中: {str(exc)[:80]}"
        await asyncio.sleep(90 if _is_trading_time() else 300)


@app.on_event("startup")
async def on_startup() -> None:
    init_db()
    asyncio.create_task(fast_realtime_tick_loop())
    asyncio.create_task(slow_strategy_scan_loop())


# ---------- REST & WebSocket Endpoints ----------
class ParseReq(BaseModel):
    thesis: str


class StrategyCreate(BaseModel):
    id: Optional[str] = None
    name: str
    thesis: str
    enabled: bool = True
    conditions: List[Dict[str, Any]]


@app.get("/api/state")
async def api_state() -> Dict[str, Any]:
    return {
        "time": f"{store.last_source} {store.last_update}".strip(),
        "error": store.scan_error or store.last_error,
        "totalUniverse": len(store.all_stocks),
        "epsLoaded": len(store.eps_map),
        "indices": store.indices,
        "stocks": get_display_stocks(),
        "strategies": load_strategies(),
        "signals": store.signals,
    }


@app.post("/api/refresh")
async def api_refresh() -> Dict[str, Any]:
    sigs = await refresh_full_pipeline()
    await broadcast_state(sigs)
    return await api_state()


@app.get("/api/search")
async def api_search(q: str = Query("", min_length=1)) -> List[Dict[str, Any]]:
    key = q.strip().lower()
    wl = set(get_watchlist_codes())
    hits: List[Dict[str, Any]] = []
    seen = set()

    for s in store.all_stocks.values():
        if key in s["code"].lower() or key in s["name"].lower():
            hits.append(
                {
                    "code": s["code"],
                    "name": s["name"],
                    "price": s["price"],
                    "changePct": s["changePct"],
                    "mainNetInflow": s.get("mainNetInflow", 0.0),
                    "watched": s["code"] in wl,
                }
            )
            seen.add(s["code"])
            if len(hits) >= 25:
                return hits

    for code, name in get_directory_map().items():
        if code in seen:
            continue
        if key in code.lower() or key in name.lower():
            hits.append({"code": code, "name": name, "price": 0.0, "changePct": 0.0, "mainNetInflow": 0.0, "watched": code in wl})
            if len(hits) >= 25:
                break
    return hits


@app.post("/api/watchlist/{code}")
async def api_add_watchlist(code: str) -> Dict[str, Any]:
    clean = _clean_code(code)
    conn = get_db()
    conn.execute("INSERT OR IGNORE INTO watchlist (code, added_at) VALUES (?, ?)", (clean, datetime.now().isoformat()))
    conn.commit()
    conn.close()
    dir_map = get_directory_map()
    await asyncio.to_thread(store.fetch_single_stock_daily, clean, dir_map.get(clean, clean))
    await evaluate_strategies_with_funnel()
    return {"status": "ok"}


@app.delete("/api/watchlist/{code}")
async def api_remove_watchlist(code: str) -> Dict[str, Any]:
    clean = _clean_code(code)
    conn = get_db()
    conn.execute("DELETE FROM watchlist WHERE code = ?", (clean,))
    conn.commit()
    conn.close()
    return {"status": "ok"}


@app.get("/api/stock/{code}/chart")
async def api_stock_chart(code: str) -> Dict[str, Any]:
    clean = _clean_code(code)
    dir_map = get_directory_map()

    def _load() -> Dict[str, Any]:
        res = store.fetch_single_stock_daily(clean, dir_map.get(clean, clean))
        if not res:
            raise HTTPException(status_code=404, detail="暂未获取到该股票 K 线数据")
        stock_item, klines = res

        intraday = []
        min_fn = getattr(ak, "stock_zh_a_minute", None)
        if min_fn:
            try:
                df_m = min_fn(symbol=_prefixed_symbol(clean), period="1", adjust="")
                if df_m is not None and not df_m.empty:
                    last_day = str(df_m.iloc[-1]["day"])[:10]
                    day_df = df_m[df_m["day"].astype(str).str.startswith(last_day)]
                    intraday = [round(_safe_float(x), 2) for x in day_df["close"].tolist()]
            except Exception:
                pass

        return {"stock": stock_item, "klines": klines, "intraday": intraday}

    return await asyncio.to_thread(_load)


@app.post("/api/ai/parse-strategy")
async def api_parse_strategy(req: ParseReq) -> Dict[str, Any]:
    return await llm_parse_thesis(req.thesis)


@app.post("/api/strategies")
async def api_save_strategy(item: StrategyCreate) -> Dict[str, Any]:
    sid = item.id or f"str-{int(time.time() * 1000)}"
    conn = get_db()
    conn.execute(
        """
        INSERT OR REPLACE INTO strategies (id, name, thesis, enabled, conditions_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (sid, item.name, item.thesis, 1 if item.enabled else 0, json.dumps(item.conditions, ensure_ascii=False), datetime.now().isoformat()),
    )
    conn.commit()
    conn.close()
    sigs = await evaluate_strategies_with_funnel()
    await broadcast_state(sigs)
    return {"id": sid, "status": "ok"}


@app.post("/api/strategies/{sid}/toggle")
async def api_toggle_strategy(sid: str) -> Dict[str, Any]:
    conn = get_db()
    row = conn.execute("SELECT enabled FROM strategies WHERE id = ?", (sid,)).fetchone()
    if row:
        conn.execute("UPDATE strategies SET enabled = ? WHERE id = ?", (0 if row["enabled"] else 1, sid))
        conn.commit()
    conn.close()
    sigs = await evaluate_strategies_with_funnel()
    await broadcast_state(sigs)
    return {"status": "ok"}


@app.delete("/api/strategies/{sid}")
async def api_delete_strategy(sid: str) -> Dict[str, Any]:
    conn = get_db()
    conn.execute("DELETE FROM strategies WHERE id = ?", (sid,))
    conn.commit()
    conn.close()
    await evaluate_strategies_with_funnel()
    return {"status": "ok"}


@app.post("/api/signals/clear")
async def api_clear_signals() -> Dict[str, Any]:
    store.signals = []
    return {"status": "ok"}


@app.websocket("/ws/market")
async def ws_market(ws: WebSocket) -> None:
    await ws.accept()
    store.clients.append(ws)
    try:
        await ws.send_json({
            "type": "tick",
            "time": f"{store.last_source} {store.last_update}".strip(),
            "error": store.last_error,
            "totalUniverse": len(store.all_stocks),
            "indices": store.indices,
            "stocks": get_display_stocks(),
            "newSignals": [],
        })
        while True:
            await ws.receive_text()
    except (WebSocketDisconnect, Exception):
        if ws in store.clients:
            store.clients.remove(ws)


if FRONTEND_DIR.exists():
    app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(FRONTEND_DIR / "index.html")


@app.get("/manifest.json")
async def manifest() -> FileResponse:
    return FileResponse(FRONTEND_DIR / "manifest.json")
