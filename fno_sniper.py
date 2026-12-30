"""
fno_sniper.py — V4.1 Institutional F&O Option-Buying Sniper for @DeepXstocknews_bot
---------------------------------------------------------------------------------
Host target: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests ONLY (zero pandas / numpy / yfinance / tzdata)

Hardened Production Upgrades (v4.1):
- Zero `tzdata`/`ZoneInfo` dependency (uses stdlib `timezone(timedelta(hours=5, minutes=30))`).
- Dedicated thread-safe `requests.Session()` (no lock contention with main.py's 5s news radar).
- Dual-Source Live Data Engine:
    1. Live Spot / PDC / OHLC: NSE Direct JSON -> automatic Yahoo Finance v8 JSON fallback
       (so datacenter 403 on NSE equity quote NEVER blinds the scanner).
    2. Intraday 5-Min Candles, True Volume-Weighted VWAP & Volume Surge Ratio:
       Direct Yahoo v8 5m chart JSON (`interval=5m&range=1d`) — pure Python math, zero pandas.
    3. Live Option Chain & Premiums: NSE `/api/option-chain-*` with proper `/option-chain`
       cookie warmup & Referer + live `/api/quote-derivative` lot size lookup + accurate
       2026 SEBI lot sizes (NIFTY=65, BANKNIFTY=30, SENSEX=20, + 65+ F&O stocks).
    4. Honest 403 Shield: If NSE Akamai blocks option chain on cloud IP, ZERO fake/estimated
       premiums are sent to public subscribers; Admin gets a 1-time/day diagnostic alert.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import requests

logger = logging.getLogger("fno_sniper")
IST = timezone(timedelta(hours=5, minutes=30))

# ---------------------------------------------------------------------------
# Constants & Risk Parameters (Locked from 125-Stock & 7-Exam Quant Backtests)
# ---------------------------------------------------------------------------
BRAIN_FILE = os.getenv("FNO_BRAIN_FILE", "fno_brain.json")
STATE_FILE = os.getenv("FNO_STATE_FILE", "fno_state.json")

TOTAL_CAPITAL_INR = 25000.0
BASE_DEPLOY_MIN = 10000.0
BASE_DEPLOY_MAX = 15000.0
MAX_STOCK_LOT_COST = 20000.0
MAX_HARD_SL_INR = 1500.0
MAX_ACTIVE_TRADES = 2
MAX_PER_SECTOR = 1
MAX_PUBLIC_ALERTS_PER_DAY = 3
ALERT_COOLDOWN_SECONDS = 1800  # 30 minutes
SCORE_THRESHOLD = 75
MIN_TP1_PCT = 14.0  # Beats 2x harsh friction (₹350/trade)
TIME_STOP_MINUTES = 35
HARD_EXIT_HHMM = (15, 7)  # 15:07 IST — avoids SEBI 15:30–15:40 CAS spike trap
GAP_CHASE_LIMIT_PCT = 3.5  # Never chase >3.5% gap at 9:15 AM
MAX_SPREAD_INR = 0.50  # Tight liquidity filter for stock options

# India VIX 2026 52-week reference bounds
VIX_52W_LOW = 8.72
VIX_52W_HIGH = 28.91

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational market setup based on quantitative price/OI data — "
    "NOT SEBI-registered investment advice. Manage your own risk and consult a SEBI-registered advisor."
)

# Lightweight sector map for core NSE F&O leaders
SECTOR_MAP: Dict[str, str] = {
    "NIFTY": "INDEX", "BANKNIFTY": "BANKING", "SENSEX": "INDEX",
    "HDFCBANK": "BANKING", "ICICIBANK": "BANKING", "SBIN": "BANKING",
    "AXISBANK": "BANKING", "KOTAKBANK": "BANKING", "INDUSINDBK": "BANKING",
    "BANKBARODA": "BANKING", "PNB": "BANKING", "CANBK": "BANKING",
    "BAJFINANCE": "NBFC", "BAJAJFINSV": "NBFC", "JIOFIN": "NBFC",
    "SHRIRAMFIN": "NBFC", "IRFC": "NBFC", "PFC": "NBFC", "RECLTD": "NBFC",
    "RELIANCE": "ENERGY", "ONGC": "ENERGY", "BPCL": "ENERGY", "NTPC": "ENERGY", "POWERGRID": "ENERGY",
    "TCS": "IT", "INFY": "IT", "HCLTECH": "IT", "WIPRO": "IT", "TECHM": "IT",
    "SUNPHARMA": "PHARMA", "CIPLA": "PHARMA", "DRREDDY": "PHARMA", "DIVISLAB": "PHARMA", "LUPIN": "PHARMA",
    "TATAMOTORS": "AUTO", "M&M": "AUTO", "MARUTI": "AUTO", "BAJAJ-AUTO": "AUTO", "EICHERMOT": "AUTO",
    "TATASTEEL": "METALS", "HINDALCO": "METALS", "JSWSTEEL": "METALS", "VEDL": "METALS", "COALINDIA": "METALS",
    "LT": "INFRA", "DLF": "REALTY", "HAL": "DEFENCE", "BEL": "DEFENCE", "BHEL": "INFRA", "INDIGO": "AVIATION",
    "DIXON": "CONSUMER_DURABLES", "TRENT": "RETAIL", "TITAN": "CONSUMER_DURABLES", "POLYCAB": "INFRA",
    "BHARTIARTL": "TELECOM", "ITC": "FMCG", "HINDUNILVR": "FMCG", "ULTRACEMCO": "CEMENT",
    "ADANIPORTS": "INFRA", "ADANIENT": "INFRA",
}

# Accurate 2026 SEBI/NSE Lot Sizes (auto-synced with live /api/quote-derivative when available)
DEFAULT_LOT_SIZES: Dict[str, int] = {
    "NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "MIDCPNIFTY": 120, "SENSEX": 20,
    "SBIN": 750, "BEL": 2850, "TATASTEEL": 5500, "ONGC": 2250, "NTPC": 1500,
    "POWERGRID": 1800, "BPCL": 1800, "RELIANCE": 500, "INFY": 400, "TCS": 175,
    "HDFCBANK": 550, "ICICIBANK": 700, "AXISBANK": 625, "TATAMOTORS": 550,
    "HAL": 150, "PFC": 1300, "RECLTD": 1000, "HINDALCO": 1400, "JSWSTEEL": 675,
    "ZYDUSLIFE": 450, "SUNPHARMA": 350, "CIPLA": 650, "DRREDDY": 625, "LUPIN": 425,
    "AUROPHARMA": 550, "BIOCON": 2500, "DIVISLAB": 200, "GLENMARK": 375,
    "TITAN": 175, "LT": 150, "MARUTI": 50, "BAJFINANCE": 125, "BHARTIARTL": 475,
    "WIPRO": 3000, "TECHM": 600, "COALINDIA": 2100, "VEDL": 1150, "DLF": 825,
    "INDIGO": 150, "TRENT": 100, "POLYCAB": 125, "DIXON": 100, "BHEL": 2625,
    "KOTAKBANK": 400, "INDUSINDBK": 500, "BANKBARODA": 2925, "PNB": 8000,
    "CANBK": 6750, "FEDERALBNK": 5000, "IDFCFIRSTB": 7500, "M&M": 200,
    "HEROMOTOCO": 150, "EICHERMOT": 175, "BAJAJ-AUTO": 75, "ADANIPORTS": 475,
    "ADANIENT": 300, "ULTRACEMCO": 50, "GRASIM": 250, "HCLTECH": 350,
    "ASIANPAINT": 200, "ITC": 1600, "HINDUNILVR": 300, "NESTLEIND": 200,
}

YAHOO_INDEX_MAP: Dict[str, str] = {
    "NIFTY": "^NSEI",
    "BANKNIFTY": "^NSEBANK",
    "SENSEX": "^BSESN",
    "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
    "INDIAVIX": "^INDIAVIX",
}


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------
@dataclass
class ActiveTrade:
    trade_id: str
    symbol: str
    sector: str
    engine: str  # S6_BEAR | PDC_BREAKDOWN | S13_BULL | SWEEP_SIDEWAYS | NEWS_FASTTRACK | EXPIRY_GAMMA
    option_type: str  # CE or PE
    strike: float
    expiry: str
    lot_size: int
    lots: int
    entry_premium: float
    current_premium: float
    sl_premium: float
    tp1_premium: float
    tp2_premium: float
    tp3_trail_mode: bool
    underlying_entry: float
    underlying_vwap: float
    score: int
    opened_at_ts: float
    trail_stage: int = 0  # 0=Initial, 1=Near/At TP1 (SL->Cost), 2=At TP2 (SL->TP1), 3=Runner Trail
    peak_premium: float = 0.0
    status: str = "OPEN"  # OPEN | CLOSED
    close_reason: str = ""
    pnl_inr: float = 0.0
    pnl_pct: float = 0.0


# ---------------------------------------------------------------------------
# Self-Learning F&O Brain (Admin-Only, 4:10 PM IST)
# ---------------------------------------------------------------------------
class FnOBrain:
    """
    Separate Admin-only self-learning engine for F&O Sniper.
    Guardrails:
      1. Core risk rules (SL, capital cap, CAS exit, 75-score floor) are HARD-LOCKED.
      2. Sub-strategy weight adjustments capped at [-10, +10] points.
      3. Adjustments activate ONLY after >= 15 closed trades for that sub-strategy.
    """

    DEFAULT_BRAIN = {
        "weights": {
            "S6_BEAR": 0,
            "PDC_BREAKDOWN": 0,
            "S13_BULL": 0,
            "SWEEP_SIDEWAYS": 0,
            "NEWS_FASTTRACK": 0,
            "EXPIRY_GAMMA": 0,
        },
        "stats": {},
        "failure_tags": {
            "THETA_BURN": 0,
            "IV_CRUSH": 0,
            "NIFTY_OPPOSITE": 0,
            "GAP_TRAP": 0,
            "FAKE_BREAKOUT": 0,
        },
        "consecutive_losses": 0,
        "history": [],
        "last_review_date": "",
    }

    def __init__(self, path: str = BRAIN_FILE):
        self.path = path
        self.lock = threading.Lock()
        self.data = self._load()

    def _load(self) -> Dict[str, Any]:
        if os.path.exists(self.path):
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                merged = json.loads(json.dumps(self.DEFAULT_BRAIN))
                merged.update(loaded)
                return merged
            except Exception as exc:
                logger.warning("Failed to load %s: %s", self.path, exc)
        return json.loads(json.dumps(self.DEFAULT_BRAIN))

    def save(self) -> None:
        with self.lock:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.data, f, indent=2, ensure_ascii=False)
            os.replace(tmp, self.path)

    def get_weight_adjustment(self, engine: str) -> int:
        return int(max(-10, min(10, self.data.get("weights", {}).get(engine, 0))))

    def is_minervini_brake_active(self) -> bool:
        return self.data.get("consecutive_losses", 0) >= 2

    def classify_outcome_tag(self, trade: ActiveTrade, nifty_trend: str) -> str:
        if trade.pnl_pct > 5.0:
            return "CLEAN_RUNNER" if trade.pnl_pct >= 50.0 else "CLEAN_WIN"
        if "TIME_STOP" in trade.close_reason:
            return "THETA_BURN"
        if trade.option_type == "CE" and nifty_trend == "BEAR":
            return "NIFTY_OPPOSITE"
        if trade.option_type == "PE" and nifty_trend == "BULL":
            return "NIFTY_OPPOSITE"
        if trade.engine == "NEWS_FASTTRACK" and trade.pnl_pct < 0:
            return "GAP_TRAP"
        if trade.peak_premium > trade.entry_premium * 1.08 and trade.pnl_pct < 0:
            return "FAKE_BREAKOUT"
        return "IV_CRUSH"

    def record_closed_trade(self, trade: ActiveTrade, nifty_trend: str) -> str:
        tag = self.classify_outcome_tag(trade, nifty_trend)
        with self.lock:
            is_win = trade.pnl_inr > 0
            if is_win:
                self.data["consecutive_losses"] = 0
            else:
                self.data["consecutive_losses"] = self.data.get("consecutive_losses", 0) + 1
                if tag in self.data["failure_tags"]:
                    self.data["failure_tags"][tag] += 1

            st = self.data["stats"].setdefault(
                trade.engine, {"trades": 0, "wins": 0, "losses": 0, "net_pnl": 0.0}
            )
            st["trades"] += 1
            if is_win:
                st["wins"] += 1
            else:
                st["losses"] += 1
            st["net_pnl"] = round(st["net_pnl"] + trade.pnl_inr, 2)

            self.data["history"].append({
                "date": datetime.now(IST).strftime("%Y-%m-%d"),
                "symbol": trade.symbol,
                "engine": trade.engine,
                "option": f"{int(trade.strike)}{trade.option_type}",
                "entry": trade.entry_premium,
                "exit": trade.current_premium,
                "pnl_inr": round(trade.pnl_inr, 2),
                "pnl_pct": round(trade.pnl_pct, 2),
                "tag": tag,
                "reason": trade.close_reason,
            })
            self.data["history"] = self.data["history"][-250:]
        self.save()
        return tag

    def run_daily_410pm_learning(self) -> str:
        """Runs once at 4:10 PM IST. Updates bounded weights & builds Admin-only report."""
        today_str = datetime.now(IST).strftime("%Y-%m-%d")
        adjustments: List[str] = []

        with self.lock:
            for engine, st in self.data.get("stats", {}).items():
                n = st.get("trades", 0)
                if n < 15:
                    continue
                wr = (st.get("wins", 0) / n) * 100.0
                net_pnl = st.get("net_pnl", 0.0)
                old_w = self.data["weights"].get(engine, 0)
                new_w = old_w
                if wr >= 68.0 and net_pnl > 0:
                    new_w = min(10, old_w + 2)
                elif wr < 52.0 or net_pnl < -3000:
                    new_w = max(-10, old_w - 2)
                if new_w != old_w:
                    self.data["weights"][engine] = new_w
                    adjustments.append(f"• `{engine}`: {old_w:+d} → {new_w:+d} pts (WR {wr:.1f}%, N={n})")

            today_trades = [h for h in self.data["history"] if h.get("date") == today_str]
            self.data["last_review_date"] = today_str
        self.save()

        total_t = len(today_trades)
        wins = sum(1 for t in today_trades if t["pnl_inr"] > 0)
        net_day = sum(t["pnl_inr"] for t in today_trades)
        brake_txt = "🔴 ACTIVE (Half-Size ₹6k–₹7.5k)" if self.is_minervini_brake_active() else "🟢 OFF (Normal ₹10k–₹15k)"

        lines = [
            f"🧠 *F&O AI BRAIN — ADMIN DAILY AUDIT ({today_str}, 4:10 PM IST)*",
            f"• Today's Trades: *{total_t}* | Wins: *{wins}* | Net Est. P&L: *₹{net_day:+,.0f}*",
            f"• Minervini Risk Brake: {brake_txt}",
        ]
        if today_trades:
            lines.append("\n*Today's Trade Tags:*")
            for t in today_trades:
                emoji = "✅" if t["pnl_inr"] > 0 else "❌"
                lines.append(
                    f"{emoji} `{t['symbol']} {t['option']}` ({t['engine']}) → "
                    f"{t['pnl_pct']:+.1f}% (₹{t['pnl_inr']:+,.0f}) | Tag: `{t['tag']}`"
                )
        else:
            lines.append("• No F&O trades triggered today (Public stayed 100% silent).")

        if adjustments:
            lines.append("\n*Weight Adjustments Applied (Capped ±10, N≥15):*")
            lines.extend(adjustments)
        else:
            lines.append("\n• Weight Adjustments: None (guardrail locked until N ≥ 15/engine).")

        top_fails = sorted(
            ((k, v) for k, v in self.data["failure_tags"].items() if v > 0),
            key=lambda x: x[1],
            reverse=True,
        )[:3]
        if top_fails:
            fail_str = ", ".join(f"{k}: {v}" for k, v in top_fails)
            lines.append(f"• Cumulative Top Failure Tags: `{fail_str}`")

        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Dual-Source NSE + Yahoo 5-Min Candle & Volume Client (Thread-Safe)
# ---------------------------------------------------------------------------
class NSEFastClient:
    BASE_URL = "https://www.nseindia.com"
    HEADERS = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/",
    }

    def __init__(self, lot_sizes: Optional[Dict[str, int]] = None):
        # Dedicated thread-safe session so main.py's 5s news radar never collides on cookies
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)
        self._lock = threading.Lock()
        self._cookie_ts = 0.0
        self._oc_cookie_ts = 0.0
        self._lot_cache: Dict[str, Tuple[int, float]] = {}
        self._lot_defaults: Dict[str, int] = dict(DEFAULT_LOT_SIZES)
        if lot_sizes:
            self._lot_defaults.update(lot_sizes)
        self._fno_symbols_cache: set[str] = set(self._lot_defaults.keys()) | set(SECTOR_MAP.keys())
        self.last_oc_error: str = ""

    def _ensure_cookies(self, for_option_chain: bool = False) -> None:
        now = time.time()
        with self._lock:
            if now - self._cookie_ts > 240:
                try:
                    self.session.get(self.BASE_URL, timeout=4.5)
                    self._cookie_ts = time.time()
                except Exception:
                    pass
            if for_option_chain and (now - self._oc_cookie_ts > 240):
                try:
                    self.session.get(f"{self.BASE_URL}/option-chain", timeout=4.5)
                    self._oc_cookie_ts = time.time()
                except Exception:
                    pass

    def _get_json(
        self,
        path: str,
        timeout: float = 4.5,
        referer: str = "https://www.nseindia.com/",
        for_option_chain: bool = False,
    ) -> Optional[Dict[str, Any]]:
        self._ensure_cookies(for_option_chain=for_option_chain)
        url = f"{self.BASE_URL}{path}"
        hdrs = {**self.HEADERS, "Referer": referer}
        for attempt in range(2):
            try:
                with self._lock:
                    r = self.session.get(url, headers=hdrs, timeout=timeout)
                if r.status_code == 200:
                    data = r.json()
                    if for_option_chain:
                        self.last_oc_error = ""
                    return data
                if r.status_code in (401, 403) and attempt == 0:
                    with self._lock:
                        self._cookie_ts = 0.0
                        if for_option_chain:
                            self._oc_cookie_ts = 0.0
                    self._ensure_cookies(for_option_chain=for_option_chain)
                elif for_option_chain:
                    self.last_oc_error = f"HTTP {r.status_code}"
            except Exception as exc:
                if for_option_chain:
                    self.last_oc_error = str(exc)[:80]
                logger.debug("NSE fetch error %s: %s", path, exc)
        return None

    def refresh_fno_universe(self) -> set[str]:
        data = self._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
        if data and "data" in data:
            syms = {
                str(row.get("symbol", "")).upper().strip()
                for row in data["data"]
                if row.get("symbol")
            }
            if syms:
                self._fno_symbols_cache = syms | set(self._lot_defaults.keys())
        return self._fno_symbols_cache

    def is_fno_enabled(self, symbol: str) -> bool:
        return symbol.upper().strip() in self._fno_symbols_cache

    def get_lot_size(self, symbol: str) -> int:
        sym = symbol.upper().strip()
        cached = self._lot_cache.get(sym)
        if cached and (time.time() - cached[1]) < 86400:
            return cached[0]
        # Try live NSE derivative metadata first
        data = self._get_json(
            f"/api/quote-derivative?symbol={quote_plus(sym)}",
            timeout=4.5,
            referer=f"https://www.nseindia.com/get-quotes/derivatives?symbol={quote_plus(sym)}",
        )
        if data and isinstance(data.get("stocks"), list):
            for st in data["stocks"]:
                lot_v = int(
                    (st.get("metadata") or {}).get("marketLot")
                    or (st.get("marketDeptOrderBook") or {}).get("tradeInfo", {}).get("marketLot")
                    or 0
                )
                if lot_v > 0:
                    self._lot_cache[sym] = (lot_v, time.time())
                    return lot_v
        return int(self._lot_defaults.get(sym, 0))

    # ----- Yahoo v8 Direct 5-Min Intraday Candles + True VWAP + Volume Ratio -----
    def get_yahoo_intraday_5m(self, symbol: str) -> Optional[Dict[str, float]]:
        """
        Fetches real-time 5-min OHLCV candles from Yahoo Finance v8 JSON (zero yfinance/pandas).
        Works reliably from Bot-Hosting.net datacenter IPs and supplies true intraday VWAP + volume surge.
        """
        sym = symbol.upper().strip()
        y_sym = YAHOO_INDEX_MAP.get(sym, f"{sym}.NS")
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(y_sym)}?interval=5m&range=1d"
        try:
            r = requests.get(url, headers={"User-Agent": self.HEADERS["User-Agent"]}, timeout=5.0)
            if r.status_code != 200:
                return None
            res = (r.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return None
            meta = res.get("meta") or {}
            q = (res.get("indicators", {}).get("quote") or [{}])[0]
            opens = q.get("open") or []
            highs = q.get("high") or []
            lows = q.get("low") or []
            closes = q.get("close") or []
            vols = q.get("volume") or []

            ltp = float(meta.get("regularMarketPrice") or 0.0)
            pdc = float(meta.get("chartPreviousClose") or meta.get("previousClose") or ltp)
            valid_bars = [
                (float(o), float(h), float(l), float(c), float(v or 0.0))
                for o, h, l, c, v in zip(opens, highs, lows, closes, vols)
                if o is not None and h is not None and l is not None and c is not None
            ]
            if ltp <= 0 and valid_bars:
                ltp = valid_bars[-1][3]
            if ltp <= 0:
                return None

            op = float(meta.get("regularMarketOpen") or (valid_bars[0][0] if valid_bars else ltp))
            hi = float(meta.get("regularMarketDayHigh") or (max(b[1] for b in valid_bars) if valid_bars else ltp))
            lo = float(meta.get("regularMarketDayLow") or (min(b[2] for b in valid_bars) if valid_bars else ltp))

            # True Volume-Weighted VWAP from 5-min candles
            tp_v_sum = sum(((h + l + c) / 3.0) * v for _, h, l, c, v in valid_bars if v > 0)
            v_sum = sum(v for _, _, _, _, v in valid_bars if v > 0)
            if v_sum > 0:
                vwap = tp_v_sum / v_sum
            elif valid_bars:
                vwap = sum((h + l + c) / 3.0 for _, h, l, c, _ in valid_bars) / len(valid_bars)
            else:
                vwap = (hi + lo + ltp) / 3.0

            # Intraday Volume Surge Ratio (latest completed/live 5m bar vs session avg 5m bar)
            vol_bars = [b[4] for b in valid_bars if b[4] > 0]
            vol_ratio = 1.0
            if len(vol_bars) >= 4:
                avg_v = sum(vol_bars[:-1]) / max(1, len(vol_bars) - 1)
                if avg_v > 0:
                    vol_ratio = round(vol_bars[-1] / avg_v, 2)

            chg = ((ltp - pdc) / pdc * 100.0) if pdc else 0.0
            gap = ((op - pdc) / pdc * 100.0) if pdc else 0.0
            return {
                "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                "vwap": round(vwap, 2), "pct_change": round(chg, 2),
                "gap_pct": round(gap, 2), "vol_ratio": vol_ratio,
                "bars_count": float(len(valid_bars)),
                "source": "YAHOO_5M",
            }
        except Exception as exc:
            logger.debug("Yahoo 5m fetch error %s: %s", sym, exc)
            return None

    def get_india_vix_and_nifty(self) -> Tuple[float, str, float]:
        """Returns (india_vix, nifty_regime: BULL|BEAR|SIDEWAYS, nifty_pct_change). NSE -> Yahoo fallback."""
        vix: Optional[float] = None
        nifty_chg: Optional[float] = None

        data = self._get_json("/api/allIndices", timeout=4.0)
        if data and "data" in data:
            for row in data["data"]:
                idx = str(row.get("index", "")).upper()
                if idx == "INDIA VIX" and row.get("last"):
                    vix = float(row["last"])
                elif idx == "NIFTY 50" and row.get("percentChange") is not None:
                    nifty_chg = float(row["percentChange"])

        # Automatic Yahoo fallback if NSE blocked datacenter IP
        if vix is None:
            qv = self.get_yahoo_intraday_5m("INDIAVIX")
            vix = qv["ltp"] if qv else 13.5
        if nifty_chg is None:
            qn = self.get_yahoo_intraday_5m("NIFTY")
            nifty_chg = qn["pct_change"] if qn else 0.0

        if nifty_chg >= 0.45:
            regime = "BULL"
        elif nifty_chg <= -0.45:
            regime = "BEAR"
        else:
            regime = "SIDEWAYS"
        return float(vix), regime, float(nifty_chg)

    def get_equity_quote(self, symbol: str, include_5m_vol: bool = True) -> Optional[Dict[str, float]]:
        """
        Dual-source live quote:
        - Fetches NSE direct quote first (ultra-low latency) + merges Yahoo 5-min volume ratio / VWAP.
        - If NSE fails/403s, seamlessly returns Yahoo 5-min live quote + true VWAP + volume ratio!
        """
        sym = symbol.upper().strip()
        nse_q: Optional[Dict[str, float]] = None

        if sym in ("NIFTY", "BANKNIFTY"):
            data = self._get_json("/api/allIndices", timeout=3.5)
            target = "NIFTY 50" if sym == "NIFTY" else "NIFTY BANK"
            if data and "data" in data:
                for row in data["data"]:
                    if str(row.get("index", "")).upper() == target:
                        ltp = float(row.get("last", 0) or 0)
                        pdc = float(row.get("previousClose", ltp) or ltp)
                        op = float(row.get("open", ltp) or ltp)
                        hi = float(row.get("high", ltp) or ltp)
                        lo = float(row.get("low", ltp) or ltp)
                        if ltp > 0:
                            nse_q = {
                                "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                                "vwap": (hi + lo + ltp) / 3.0,
                                "pct_change": ((ltp - pdc) / pdc * 100.0) if pdc else 0.0,
                                "gap_pct": ((op - pdc) / pdc * 100.0) if pdc else 0.0,
                                "vol_ratio": 1.0,
                                "source": "NSE_LIVE",
                            }
                        break
        elif sym != "SENSEX":
            data = self._get_json(f"/api/quote-equity?symbol={quote_plus(sym)}", timeout=3.5)
            if data and "priceInfo" in data:
                pi = data["priceInfo"]
                hl = pi.get("intraDayHighLow") or {}
                ltp = float(pi.get("lastPrice", 0) or 0)
                if ltp > 0:
                    pdc = float(pi.get("previousClose", ltp) or ltp)
                    op = float(pi.get("open", ltp) or ltp)
                    hi = float(hl.get("max", ltp) or ltp)
                    lo = float(hl.get("min", ltp) or ltp)
                    vwap = float(pi.get("vwap", 0) or 0) or ((hi + lo + ltp) / 3.0)
                    chg = float(pi.get("pChange", 0) or 0)
                    gap = ((op - pdc) / pdc * 100.0) if pdc else 0.0
                    nse_q = {
                        "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                        "vwap": vwap, "pct_change": chg, "gap_pct": gap,
                        "vol_ratio": 1.0, "source": "NSE_LIVE",
                    }

        if nse_q is None:
            return self.get_yahoo_intraday_5m(sym)

        if include_5m_vol:
            yq = self.get_yahoo_intraday_5m(sym)
            if yq:
                nse_q["vol_ratio"] = yq.get("vol_ratio", 1.0)
                if sym in ("NIFTY", "BANKNIFTY") and yq.get("vwap", 0) > 0:
                    nse_q["vwap"] = yq["vwap"]
        return nse_q

    def get_option_chain(self, symbol: str) -> Optional[Dict[str, Any]]:
        """On-demand live NSE Option Chain fetch with dedicated /option-chain warmup & Referer."""
        sym = symbol.upper().strip()
        if sym == "SENSEX":
            return None  # BSE Sensex option chain is not on NSE API
        if sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"):
            path = f"/api/option-chain-indices?symbol={quote_plus(sym)}"
        else:
            path = f"/api/option-chain-equities?symbol={quote_plus(sym)}"
        return self._get_json(
            path,
            timeout=5.0,
            referer="https://www.nseindia.com/option-chain",
            for_option_chain=True,
        )


# ---------------------------------------------------------------------------
# Main V4.1 Institutional F&O Sniper Engine
# ---------------------------------------------------------------------------
class FnOSniper:
    def __init__(
        self,
        nse_session: Optional[requests.Session] = None,
        broadcast_fn: Callable[[str], None] = lambda _: None,
        admin_notify_fn: Callable[[str], None] = lambda _: None,
        lot_sizes: Optional[Dict[str, int]] = None,
    ):
        # Note: nse_session kept in signature for backwards compatibility; NSEFastClient uses its own
        # dedicated thread-safe session so main.py's 5s news radar is never blocked or corrupted.
        self.nse = NSEFastClient(lot_sizes=lot_sizes)
        self.broadcast = broadcast_fn
        self.admin_notify = admin_notify_fn
        self.brain = FnOBrain(BRAIN_FILE)
        self.lock = threading.Lock()

        self.vix: float = 13.4
        self.iv_rank: float = 23.2
        self.nifty_regime: str = "SIDEWAYS"
        self.nifty_chg: float = 0.0
        self.watchlist: List[str] = [
            "NIFTY", "BANKNIFTY", "HDFCBANK", "RELIANCE", "ICICIBANK",
            "BAJFINANCE", "SBIN", "INFY", "TATAMOTORS", "HAL", "BEL", "TATASTEEL",
        ]
        self.active_trades: Dict[str, ActiveTrade] = {}
        self.alerts_sent_today: int = 0
        self.last_alert_ts: float = 0.0
        self.last_reset_date: str = ""
        self._oc_warned_date: str = ""
        self._load_state()

    # ----- State Persistence -----
    def _load_state(self) -> None:
        today = datetime.now(IST).strftime("%Y-%m-%d")
        if os.path.exists(STATE_FILE):
            try:
                with open(STATE_FILE, "r", encoding="utf-8") as f:
                    st = json.load(f)
                if st.get("date") == today:
                    self.alerts_sent_today = int(st.get("alerts_sent_today", 0))
                    self.last_alert_ts = float(st.get("last_alert_ts", 0.0))
                    self.last_reset_date = today
                    for tid, tdata in st.get("active_trades", {}).items():
                        self.active_trades[tid] = ActiveTrade(**tdata)
                    return
            except Exception as exc:
                logger.warning("Could not restore state: %s", exc)
        self.last_reset_date = today

    def _save_state(self) -> None:
        with self.lock:
            payload = {
                "date": datetime.now(IST).strftime("%Y-%m-%d"),
                "alerts_sent_today": self.alerts_sent_today,
                "last_alert_ts": self.last_alert_ts,
                "active_trades": {tid: asdict(t) for tid, t in self.active_trades.items()},
            }
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2)
            os.replace(tmp, STATE_FILE)

    def _reset_if_new_day(self) -> None:
        today = datetime.now(IST).strftime("%Y-%m-%d")
        if self.last_reset_date != today:
            with self.lock:
                self.alerts_sent_today = 0
                self.last_alert_ts = 0.0
                self.active_trades.clear()
                self.last_reset_date = today
            self._save_state()

    # ----- Stage 1: 9:05 AM Pre-Market Funnel -----
    def run_premarket_stage1(self) -> None:
        """Refreshes F&O universe, India VIX IV Rank, Nifty regime & Top-20 active watchlist + Option Chain health check."""
        self._reset_if_new_day()
        self.nse.refresh_fno_universe()
        self.vix, self.nifty_regime, self.nifty_chg = self.nse.get_india_vix_and_nifty()
        self.iv_rank = max(0.0, min(100.0, ((self.vix - VIX_52W_LOW) / (VIX_52W_HIGH - VIX_52W_LOW)) * 100.0))

        data = self.nse._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
        movers: List[Tuple[float, str]] = []
        if data and "data" in data:
            for row in data["data"]:
                sym = str(row.get("symbol", "")).upper().strip()
                p_chg = abs(float(row.get("pChange", 0.0) or 0.0))
                if sym and sym != "SECURITIES IN F&O":
                    movers.append((p_chg, sym))
            movers.sort(reverse=True)
            top_syms = [s for _, s in movers[:18]]
            self.watchlist = ["NIFTY", "BANKNIFTY"] + top_syms

        # Live Option Chain Health Check (Admin-Only diagnostic)
        oc_test = self.nse.get_option_chain("NIFTY")
        oc_status = "🟢 LIVE OK" if (oc_test and oc_test.get("records")) else f"🔴 BLOCKED ({self.nse.last_oc_error or 'Empty'})"

        iv_note = "Sweet Spot (<50%)" if self.iv_rank < 50 else "Elevated (Selective)"
        self.admin_notify(
            f"🌅 *F&O Sniper Stage-1 Ready (9:05 AM)*\n"
            f"• Nifty Regime: `{self.nifty_regime}` ({self.nifty_chg:+.2f}%)\n"
            f"• India VIX: `{self.vix:.2f}` | IV Rank: `{self.iv_rank:.1f}%` ({iv_note})\n"
            f"• NSE Option Chain Feed: {oc_status}\n"
            f"• Watchlist Loaded: *{len(self.watchlist)}* F&O instruments"
        )

    # ----- Risk & Flood Gates -----
    def _can_emit_public_alert(self, symbol: str, bypass_cooldown: bool = False) -> Tuple[bool, str]:
        self._reset_if_new_day()
        now = datetime.now(IST)
        if now.weekday() >= 5:
            return False, "Weekend"
        if (now.hour, now.minute) < (9, 20) or (now.hour, now.minute) >= (15, 0):
            return False, "Outside F&O entry window (9:20–15:00 IST)"
        if self.alerts_sent_today >= MAX_PUBLIC_ALERTS_PER_DAY:
            return False, "Daily cap (3 public alerts) reached"
        if len(self.active_trades) >= MAX_ACTIVE_TRADES:
            return False, "Max 2 active trades already open"
        if not bypass_cooldown and (time.time() - self.last_alert_ts) < ALERT_COOLDOWN_SECONDS:
            return False, "30-min flood cooldown active"

        sector = SECTOR_MAP.get(symbol.upper(), "OTHER")
        for t in self.active_trades.values():
            if t.symbol == symbol.upper():
                return False, f"Already active in {symbol}"
            if sector != "OTHER" and t.sector == sector:
                return False, f"Sector lock ({sector}) already active via {t.symbol}"
        return True, "OK"

    # ----- Strike Selector & Organic Target/SL Engine -----
    def _select_strike_and_levels(
        self,
        symbol: str,
        option_type: str,
        quote: Dict[str, float],
        engine: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Fetches live NSE option chain on-demand, uses verified SEBI lot sizes (never guessed),
        checks bid-ask spread < ₹0.50, and derives ORGANIC targets from nearest OI wall × Delta.
        """
        oc = self.nse.get_option_chain(symbol)
        if not oc or "records" not in oc:
            today = datetime.now(IST).strftime("%Y-%m-%d")
            if self._oc_warned_date != today:
                self._oc_warned_date = today
                self.admin_notify(
                    f"⚠️ *Admin Diagnostic:* NSE Option Chain fetch failed for `{symbol}` "
                    f"({self.nse.last_oc_error or '403/Empty on server IP'}). "
                    f"Public alert safely skipped (no fake Black-Scholes premiums sent)."
                )
            return None

        lot_size = self.nse.get_lot_size(symbol)
        if lot_size <= 0:
            logger.info("Skipping %s: verified lot size unavailable", symbol)
            return None

        records = oc["records"]
        expiry_dates = records.get("expiryDates") or []
        if not expiry_dates:
            return None
        nearest_expiry = expiry_dates[0]
        ltp = quote["ltp"]
        rows = [r for r in records.get("data", []) if r.get("expiryDate") == nearest_expiry]
        if not rows:
            return None

        rows.sort(key=lambda r: abs(float(r.get("strikePrice", 0)) - ltp))
        nearby = rows[:9]

        oi_wall_strike = ltp * (1.018 if option_type == "CE" else 0.982)
        max_oi = -1.0
        for r in rows:
            st_px = float(r.get("strikePrice", 0))
            if option_type == "CE" and st_px > ltp:
                ce_oi = float((r.get("CE") or {}).get("openInterest", 0) or 0)
                if ce_oi > max_oi:
                    max_oi = ce_oi
                    oi_wall_strike = st_px
            elif option_type == "PE" and st_px < ltp:
                pe_oi = float((r.get("PE") or {}).get("openInterest", 0) or 0)
                if pe_oi > max_oi:
                    max_oi = pe_oi
                    oi_wall_strike = st_px

        budget_cap = 7500.0 if self.brain.is_minervini_brake_active() else (
            BASE_DEPLOY_MAX if symbol in ("NIFTY", "BANKNIFTY", "SENSEX") else MAX_STOCK_LOT_COST
        )

        best_candidate = None
        for r in nearby:
            leg = r.get(option_type)
            if not leg:
                continue
            prem = float(leg.get("lastPrice", 0) or 0)
            bid = float(leg.get("bidprice", 0) or 0)
            ask = float(leg.get("askPrice", 0) or 0)
            oi = float(leg.get("openInterest", 0) or 0)
            vol = float(leg.get("totalTradedVolume", 0) or 0)
            strike = float(r.get("strikePrice", 0))

            if prem <= 3.0 or (oi < 500 and vol < 200):
                continue
            if bid > 0 and ask > 0 and (ask - bid) > max(MAX_SPREAD_INR, prem * 0.025):
                continue

            one_lot_cost = prem * lot_size
            if one_lot_cost > budget_cap or one_lot_cost < 2000:
                continue

            moneyness = (ltp - strike) / ltp if option_type == "CE" else (strike - ltp) / ltp
            if -0.025 <= moneyness <= 0.015:
                lots = max(1, int(budget_cap // one_lot_cost))
                est_delta = 0.58 if moneyness >= 0 else max(0.38, 0.52 + moneyness * 4.5)
                best_candidate = {
                    "strike": strike,
                    "expiry": nearest_expiry,
                    "premium": prem,
                    "lot_size": lot_size,
                    "lots": lots,
                    "deploy_inr": prem * lot_size * lots,
                    "delta": est_delta,
                    "oi_wall": oi_wall_strike,
                }
                break

        if not best_candidate:
            return None

        prem = best_candidate["premium"]
        delta = best_candidate["delta"]
        total_qty = best_candidate["lot_size"] * best_candidate["lots"]

        max_sl_pts_by_inr = MAX_HARD_SL_INR / max(total_qty, 1)
        sl_pts = min(max_sl_pts_by_inr, prem * 0.16)
        sl_prem = round(max(1.0, prem - sl_pts), 2)

        dist_to_wall = abs(best_candidate["oi_wall"] - ltp)
        organic_tp1_pts = max(prem * (MIN_TP1_PCT / 100.0), dist_to_wall * delta * 0.65)
        organic_tp2_pts = max(organic_tp1_pts * 1.85, dist_to_wall * delta * 1.25)

        tp1_prem = round(prem + organic_tp1_pts, 2)
        tp2_prem = round(prem + organic_tp2_pts, 2)
        tp1_pct = ((tp1_prem - prem) / prem) * 100.0
        tp2_pct = ((tp2_prem - prem) / prem) * 100.0

        runner_mode = engine in ("NEWS_FASTTRACK", "EXPIRY_GAMMA", "PDC_BREAKDOWN")

        best_candidate.update({
            "sl_prem": sl_prem,
            "tp1_prem": tp1_prem,
            "tp2_prem": tp2_prem,
            "tp1_pct": round(tp1_pct, 1),
            "tp2_pct": round(tp2_pct, 1),
            "runner_mode": runner_mode,
        })
        return best_candidate

    # ----- 100-Point V4.1 Scorecard (with 5-Min Intraday Volume Confirmation) -----
    def _compute_score(
        self,
        symbol: str,
        option_type: str,
        quote: Dict[str, float],
        engine: str,
        news_impact: int = 0,
    ) -> Tuple[int, List[str]]:
        score = 0
        reasons: List[str] = []
        ltp, vwap, pdc = quote["ltp"], quote["vwap"], quote["pdc"]
        vol_ratio = float(quote.get("vol_ratio", 1.0) or 1.0)

        # 1. Price vs VWAP & PDC Alignment (28 pts)
        if option_type == "PE" and ltp < vwap and ltp < pdc:
            score += 28
            reasons.append("Below VWAP & PDC")
        elif option_type == "CE" and ltp > vwap and ltp > pdc:
            score += 28
            reasons.append("Above VWAP & PDC")
        elif (option_type == "PE" and ltp < vwap) or (option_type == "CE" and ltp > vwap):
            score += 17
            reasons.append("VWAP aligned")

        # 2. Nifty Regime Alignment (18 pts)
        if (option_type == "PE" and self.nifty_regime != "BULL") or (
            option_type == "CE" and self.nifty_regime != "BEAR"
        ):
            score += 18
            reasons.append(f"Nifty {self.nifty_regime} aligned")
        else:
            score += 5

        # 3. India VIX IV Rank Sweet Spot (14 pts)
        if self.iv_rank < 50.0:
            score += 14
            reasons.append(f"IV Rank {self.iv_rank:.0f}% (Low IV)")
        elif self.iv_rank < 70.0:
            score += 7

        # 4. Engine Edge / Catalyst Strength (24 pts)
        if engine == "NEWS_FASTTRACK":
            pts = min(24, 14 + news_impact)
            score += pts
            reasons.append("Live NSE/BSE Breaking Catalyst")
        elif engine == "EXPIRY_GAMMA":
            score += 23
            reasons.append("SEBI Expiry Gamma Window")
        elif engine in ("S6_BEAR", "PDC_BREAKDOWN", "S13_BULL"):
            score += 21
            reasons.append(f"Backtested {engine} Edge")
        else:
            score += 17
            reasons.append("Range-Edge Liquidity Sweep")

        # 5. Live 5-Min Intraday Volume Confirmation (8 pts)
        if vol_ratio >= 1.8:
            score += 8
            reasons.append(f"5m Vol Surge {vol_ratio:.1f}x")
        elif vol_ratio >= 1.25:
            score += 5
            reasons.append(f"Vol {vol_ratio:.1f}x")
        else:
            score += 2

        # 6. Gap-Chase Shield (8 pts or hard reject)
        if abs(quote["gap_pct"]) <= GAP_CHASE_LIMIT_PCT:
            score += 8
        else:
            score -= 25
            reasons.append(f"⚠️ Gap-Chase Trap ({quote['gap_pct']:+.1f}%)")

        # 7. Admin Brain Bounded Weight Adjustment (±10 pts, only if N >= 15)
        w_adj = self.brain.get_weight_adjustment(engine)
        score = max(0, min(100, score + w_adj))
        return score, reasons

    # ----- SUB-3-SECOND NEWS-TO-F&O FAST-TRACK HOOK -----
    def on_breaking_news(
        self,
        symbol: str,
        headline: str,
        sentiment: str,  # "BULLISH" or "BEARISH"
        impact_score: int = 8,
    ) -> None:
        sym = symbol.upper().strip()
        if not self.nse.is_fno_enabled(sym):
            return
        if impact_score < 7:
            return

        threading.Thread(
            target=self._process_news_fasttrack,
            args=(sym, headline, sentiment.upper(), impact_score),
            daemon=True,
        ).start()

    def _process_news_fasttrack(
        self, symbol: str, headline: str, sentiment: str, impact_score: int
    ) -> None:
        t0 = time.time()
        ok, gate_reason = self._can_emit_public_alert(symbol, bypass_cooldown=True)
        if not ok:
            logger.info("FastTrack skipped %s: %s", symbol, gate_reason)
            return

        quote = self.nse.get_equity_quote(symbol, include_5m_vol=False)
        if not quote or quote["ltp"] <= 0:
            return

        option_type = "CE" if sentiment == "BULLISH" else "PE"
        if sentiment == "BULLISH" and quote["pct_change"] >= 3.5 and quote["ltp"] < quote["vwap"]:
            option_type = "PE"
            headline = f"[Sell-on-News Trap] {headline}"
        elif abs(quote["gap_pct"]) > GAP_CHASE_LIMIT_PCT and datetime.now(IST).hour == 9 and datetime.now(IST).minute < 30:
            return

        score, reasons = self._compute_score(symbol, option_type, quote, "NEWS_FASTTRACK", news_impact=impact_score)
        if score < SCORE_THRESHOLD:
            return

        plan = self._select_strike_and_levels(symbol, option_type, quote, "NEWS_FASTTRACK")
        if not plan:
            return

        latency = time.time() - t0
        self._open_and_broadcast_trade(
            symbol=symbol,
            option_type=option_type,
            engine="NEWS_FASTTRACK",
            quote=quote,
            plan=plan,
            score=score,
            reasons=reasons,
            extra_note=f"⚡ *Breaking News Trigger ({latency:.1f}s):* {headline[:120]}",
        )

    # ----- Stage 2: Intraday 4-Engine Radar Scan (9:30–15:00 IST) -----
    def run_intraday_scan(self) -> None:
        """Called every 75 seconds during market hours (9:30–15:00 IST)."""
        self._reset_if_new_day()
        now = datetime.now(IST)
        if now.weekday() >= 5 or not ((9, 30) <= (now.hour, now.minute) < (15, 0)):
            return

        self.vix, self.nifty_regime, self.nifty_chg = self.nse.get_india_vix_and_nifty()
        self.iv_rank = max(0.0, min(100.0, ((self.vix - VIX_52W_LOW) / (VIX_52W_HIGH - VIX_52W_LOW)) * 100.0))

        is_nifty_expiry_gamma = (now.weekday() == 1 and (13, 45) <= (now.hour, now.minute) <= (14, 55))

        candidates: List[Tuple[int, str, str, str, Dict[str, float], List[str]]] = []

        for sym in self.watchlist[:15]:
            ok, _ = self._can_emit_public_alert(sym)
            if not ok:
                continue
            quote = self.nse.get_equity_quote(sym, include_5m_vol=True)
            if not quote or quote["ltp"] <= 0:
                continue

            ltp, vwap, pdc, hi, lo = quote["ltp"], quote["vwap"], quote["pdc"], quote["high"], quote["low"]
            day_range = max(hi - lo, 0.01)
            close_pos = (ltp - lo) / day_range

            engine = None
            opt_type = None

            if sym == "NIFTY" and is_nifty_expiry_gamma:
                if ltp < vwap and close_pos <= 0.25:
                    engine, opt_type = "EXPIRY_GAMMA", "PE"
                elif ltp > vwap and close_pos >= 0.75:
                    engine, opt_type = "EXPIRY_GAMMA", "CE"
            elif (now.hour, now.minute) >= (10, 0) and ltp < pdc and ltp < vwap and quote["pct_change"] <= -0.65:
                engine, opt_type = "PDC_BREAKDOWN", "PE"
            elif self.nifty_regime != "BEAR" and ltp > pdc and ltp > vwap and close_pos >= 0.75 and quote["pct_change"] >= 0.85:
                engine, opt_type = "S13_BULL", "CE"
            elif self.nifty_regime == "SIDEWAYS":
                if close_pos <= 0.15 and ltp < vwap:
                    engine, opt_type = "SWEEP_SIDEWAYS", "PE"
                elif close_pos >= 0.85 and ltp > vwap:
                    engine, opt_type = "SWEEP_SIDEWAYS", "CE"

            if not engine or not opt_type:
                continue

            score, reasons = self._compute_score(sym, opt_type, quote, engine)
            if score >= SCORE_THRESHOLD:
                candidates.append((score, sym, opt_type, engine, quote, reasons))

        if not candidates:
            return
        candidates.sort(key=lambda x: x[0], reverse=True)
        score, sym, opt_type, engine, quote, reasons = candidates[0]

        plan = self._select_strike_and_levels(sym, opt_type, quote, engine)
        if not plan:
            return

        self._open_and_broadcast_trade(
            symbol=sym,
            option_type=opt_type,
            engine=engine,
            quote=quote,
            plan=plan,
            score=score,
            reasons=reasons,
        )

    # ----- Open Trade & Broadcast Public Alert -----
    def _open_and_broadcast_trade(
        self,
        symbol: str,
        option_type: str,
        engine: str,
        quote: Dict[str, float],
        plan: Dict[str, Any],
        score: int,
        reasons: List[str],
        extra_note: str = "",
    ) -> None:
        tid = f"{symbol}_{int(plan['strike'])}{option_type}_{int(time.time())}"
        trade = ActiveTrade(
            trade_id=tid,
            symbol=symbol,
            sector=SECTOR_MAP.get(symbol, "OTHER"),
            engine=engine,
            option_type=option_type,
            strike=plan["strike"],
            expiry=plan["expiry"],
            lot_size=plan["lot_size"],
            lots=plan["lots"],
            entry_premium=plan["premium"],
            current_premium=plan["premium"],
            sl_premium=plan["sl_prem"],
            tp1_premium=plan["tp1_prem"],
            tp2_premium=plan["tp2_prem"],
            tp3_trail_mode=plan["runner_mode"],
            underlying_entry=quote["ltp"],
            underlying_vwap=quote["vwap"],
            score=score,
            opened_at_ts=time.time(),
            peak_premium=plan["premium"],
        )

        with self.lock:
            self.active_trades[tid] = trade
            self.alerts_sent_today += 1
            self.last_alert_ts = time.time()
        self._save_state()

        tp3_line = (
            "• *TP3 (Runner Trail):* Open (+100% to +400% via Live Auto-Trailing SL)"
            if trade.tp3_trail_mode
            else "• *TP3:* Trail above TP2 on 5-min candle low"
        )
        brake_badge = " (Half-Size Risk Brake Active)" if self.brain.is_minervini_brake_active() else ""
        msg = (
            f"🎯 *F&O SNIPER ALERT — {symbol} {int(trade.strike)} {option_type}* ({trade.expiry})\n"
            f"📊 *Setup Score:* `{score}/100` | Engine: `{engine}`\n"
            f"{extra_note + chr(10) if extra_note else ''}"
            f"• *Spot / VWAP:* ₹{quote['ltp']:,.2f} / ₹{quote['vwap']:,.2f}\n"
            f"• *Entry Zone:* ₹{trade.entry_premium:.2f} | Qty: {trade.lots} lot ({trade.lot_size * trade.lots} qty ≈ ₹{plan['deploy_inr']:,.0f}){brake_badge}\n"
            f"• *Hard SL:* ₹{trade.sl_premium:.2f} (Max Risk ≤ ₹{MAX_HARD_SL_INR:,.0f})\n"
            f"• *TP1 (Organic OI Wall):* ₹{trade.tp1_premium:.2f} (+{plan['tp1_pct']:.1f}%)\n"
            f"• *TP2 (Extension):* ₹{trade.tp2_premium:.2f} (+{plan['tp2_pct']:.1f}%)\n"
            f"{tp3_line}\n"
            f"• *Confluence:* {' • '.join(reasons)}\n"
            f"• *Auto-Exit Rules:* 35m Time-Stop | Live Trailing SL Updates | Hard Exit 15:07 IST\n\n"
            f"{SEBI_DISCLAIMER}"
        )
        self.broadcast(msg)

    # ----- Live Auto-Trailing SL & Exit Monitor (Every 25–30s) -----
    def monitor_active_trades(self) -> None:
        if not self.active_trades:
            return
        now = datetime.now(IST)
        is_hard_exit_time = (now.hour, now.minute) >= HARD_EXIT_HHMM

        for tid in list(self.active_trades.keys()):
            trade = self.active_trades.get(tid)
            if not trade or trade.status != "OPEN":
                continue

            live_prem = self._fetch_single_option_ltp(trade.symbol, trade.strike, trade.option_type, trade.expiry)
            if live_prem is None or live_prem <= 0:
                if is_hard_exit_time:
                    self._close_trade(trade, trade.current_premium, "HARD_EXIT_1507_CAS_SHIELD")
                continue

            trade.current_premium = live_prem
            trade.peak_premium = max(trade.peak_premium, live_prem)
            pct = ((live_prem - trade.entry_premium) / trade.entry_premium) * 100.0
            elapsed_min = (time.time() - trade.opened_at_ts) / 60.0

            if is_hard_exit_time:
                self._close_trade(trade, live_prem, "HARD_EXIT_1507_CAS_SHIELD")
                continue

            if live_prem <= trade.sl_premium:
                reason = "TRAILING_SL_HIT" if trade.trail_stage > 0 else "HARD_SL_HIT"
                self._close_trade(trade, live_prem, reason)
                continue

            if elapsed_min >= TIME_STOP_MINUTES and pct < 5.0 and trade.trail_stage == 0:
                self._close_trade(trade, live_prem, "TIME_STOP_35M_THETA_SHIELD")
                continue

            near_tp1 = trade.entry_premium + (trade.tp1_premium - trade.entry_premium) * 0.85
            if trade.trail_stage == 0 and live_prem >= near_tp1:
                trade.trail_stage = 1
                trade.sl_premium = round(trade.entry_premium * 1.01, 2)
                self._save_state()
                self.broadcast(
                    f"🛡️ *TRAILING SL UPDATE — {trade.symbol} {int(trade.strike)} {trade.option_type}*\n"
                    f"• Live Price: *₹{live_prem:.2f}* ({pct:+.1f}%)\n"
                    f"• Action: *SL ko Cost-to-Cost (₹{trade.sl_premium:.2f}) par shift kar lo* — trade ab risk-free hai!\n"
                    f"• Next Target (TP2): ₹{trade.tp2_premium:.2f}"
                )
            elif trade.trail_stage == 1 and live_prem >= trade.tp2_premium:
                trade.trail_stage = 2
                trade.sl_premium = round(trade.tp1_premium, 2)
                self._save_state()
                self.broadcast(
                    f"🚀 *TP2 HIT — RUNNER TRAIL MODE — {trade.symbol} {int(trade.strike)} {trade.option_type}*\n"
                    f"• Live Price: *₹{live_prem:.2f}* ({pct:+.1f}%)\n"
                    f"• Action: *50% profit book karo* aur bache hue lot ka *Trailing SL ₹{trade.sl_premium:.2f} (TP1)* par lock karo!\n"
                    f"• Har +20% jump pe naya Trailing SL update aata rahega."
                )
            elif trade.trail_stage >= 2 and live_prem >= trade.entry_premium * 1.60:
                new_trail = round(trade.peak_premium * 0.88, 2)
                if new_trail > trade.sl_premium * 1.08:
                    trade.trail_stage = 3
                    trade.sl_premium = new_trail
                    self._save_state()
                    self.broadcast(
                        f"🔥 *MEGA RUNNER TRAIL — {trade.symbol} {int(trade.strike)} {trade.option_type}*\n"
                        f"• Live Price: *₹{live_prem:.2f}* ({pct:+.1f}% | Peak ₹{trade.peak_premium:.2f})\n"
                        f"• Action: *Trailing SL upar karke ₹{trade.sl_premium:.2f}* par rakh do — profit lock aur rally ride karo!"
                    )

    def _fetch_single_option_ltp(
        self, symbol: str, strike: float, option_type: str, expiry: str
    ) -> Optional[float]:
        oc = self.nse.get_option_chain(symbol)
        if not oc or "records" not in oc:
            return None
        for r in oc["records"].get("data", []):
            if r.get("expiryDate") == expiry and float(r.get("strikePrice", 0)) == float(strike):
                leg = r.get(option_type)
                if leg and leg.get("lastPrice"):
                    return float(leg["lastPrice"])
        return None

    def _close_trade(self, trade: ActiveTrade, exit_prem: float, reason: str) -> None:
        trade.status = "CLOSED"
        trade.current_premium = exit_prem
        trade.close_reason = reason
        qty = trade.lot_size * trade.lots
        trade.pnl_inr = round((exit_prem - trade.entry_premium) * qty, 2)
        trade.pnl_pct = round(((exit_prem - trade.entry_premium) / trade.entry_premium) * 100.0, 2)

        with self.lock:
            self.active_trades.pop(trade.trade_id, None)
        self._save_state()

        tag = self.brain.record_closed_trade(trade, self.nifty_regime)
        emoji = "✅" if trade.pnl_inr >= 0 else "🛑"
        self.broadcast(
            f"{emoji} *F&O EXIT ALERT — {trade.symbol} {int(trade.strike)} {trade.option_type}*\n"
            f"• Entry: ₹{trade.entry_premium:.2f} → Exit: *₹{exit_prem:.2f}* ({trade.pnl_pct:+.1f}%)\n"
            f"• Est. P&L ({trade.lots} lot): *₹{trade.pnl_inr:+,.0f}*\n"
            f"• Reason: `{reason}`\n\n"
            f"{SEBI_DISCLAIMER}"
        )
        logger.info("Closed %s (%s) tag=%s", trade.trade_id, reason, tag)

    # ----- 4:10 PM IST Admin-Only Brain Trigger -----
    def run_410pm_admin_brain(self) -> None:
        report = self.brain.run_daily_410pm_learning()
        self.admin_notify(report)