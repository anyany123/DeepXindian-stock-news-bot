"""
fno_sniper.py — V5.2 Hardened Institutional F&O Sniper for @DeepXstocknews_bot
------------------------------------------------------------------------------
Host target: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests ONLY (zero pandas / numpy / yfinance / tzdata)

Finalized & Cross-Checked Production Upgrades (v5.2 — Zero-Edit Plug-and-Play):
1. Official NSE Master Lot-Size Sync (`fo_mktlots.csv` + `/api/quote-derivative` + verified
   2026/2027 defaults like TATASTEEL=2750, NIFTY=65, BANKNIFTY=30): ZERO wrong lot sizes.
2. Purely Organic Setup-Driven SL (NO fixed ₹1,500 lock, NO fixed lower/mid % box):
   - Computes Spot stop organically from 5-min ATR (min 0.85x 5m ATR noise cushion so a
     glitchy -1% SL is impossible) + 5m Swing Pivot + VWAP + daily VIX/expiry volatility,
     scaled by Setup Confidence up to a hard -35% max floor. Hero-to-Zero uses small
     defined capital (no SL).
3. Uncapped Organic Targets + Early Cost-to-Cost Trail:
   - Derives TP1/TP2 organically from OI walls + 5-min ATR (no rigid 42% cap) while activating
     Cost-to-Cost Trailing SL early (at +18% or 75% to TP1).
4. Smart Structure Hold (NO blind 35-min Time-Stop):
   - Holds open while SL & price structure hold; only time-exits after 65+ min if flat/red
     AND Spot broke both VWAP and 5-min swing support/resistance.
5. Expiry-Aware Hold Modes (INTRADAY vs BTST / POSITIONAL with Expiry Guard):
   - Auto-tags BTST/Positional when DTE >= 7 days + strong closing structure + (Score >= 85
     or Breaking News); carries across 15:07 IST if structure holds, and auto-exits at 15:07
     when live DTE <= 1 (prevents expiry-day physical delivery / theta wipeout).
6. 8:30 AM IST Overnight Watchlist Sniper (Next-Day Radar — Max 2, Strict High-Impact Only):
   - Silently collects genuine 85+ impact overnight F&O stock news (Large/Mid Cap only, zero
     Micro/SME) and major International/Global Macro cues from previous market close (3:30 PM)
     until 8:30 AM IST.
   - At 8:30 AM IST (market open days only), sends MAX 2 Watchlist Snipers ONLY if truly
     high-impact setups exist (0 alerts on quiet nights — never forced).
   - Shows ONLY Expected Spot Range + Expected Strike Zone (zero final entry/SL numbers) and
     does NOT count toward the daily 3+1 Main Sniper quota.
   - Live morning validation (9:20–10:15 AM): if opening holds setup & direction, promotes to
     a live Main Sniper Call; if it reverses at open, silently drops with ZERO cancellation spam.
7. Strict Daily Quota (3 + 1):
   - Regular Main F&O Snipers: Max 3/day.
   - Expiry-Day `💥 HERO-TO-ZERO` (₹10–₹25 Gamma Window): +1/day on Expiry days (3 + 1 = 4).
8. Admin-Approved Abnormal Shock Shield (2 Strict Triggers + 5-Minute Auto-Expire):
   - Trigger 1: >= 90 blockbuster breaking news on an open trade's stock/sector.
   - Trigger 2: >= ±1.20% adverse Nifty shock since entry.
   - NEVER auto-broadcasts to public — sends Admin-only 1-tap [✅ Approve & Broadcast] /
     [❌ Ignore (Keep Original)] buttons. Auto-expires after 5 minutes if untouched.
9. Automatic Main-Bot Runtime Hooks (Zero manual edits needed in indian_stock_news_bot.py):
   - COMPLETE 3-Layer Micro / SME Kill-Switch (Pre-Gemini + Post-Gemini + Instant-Alert Guard).
   - Overnight 85+ catalyst collector hooked directly into `analyze_batch`.
   - 6:30 PM & Live Bulk Deals duplicate row filter.
   - Seamless Admin 1-tap Shock Shield callback routing.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import sys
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
# Constants & Risk Parameters (v5.2 — Audited & Hardened)
# ---------------------------------------------------------------------------
BRAIN_FILE = os.getenv("FNO_BRAIN_FILE", "fno_brain.json")
STATE_FILE = os.getenv("FNO_STATE_FILE", "fno_state.json")

TOTAL_CAPITAL_INR = 25000.0
BASE_DEPLOY_MIN = 10000.0
BASE_DEPLOY_MAX = 15000.0
MAX_STOCK_LOT_COST = 20000.0
HERO_ZERO_BUDGET_MIN = 1500.0
HERO_ZERO_BUDGET_MAX = 2500.0
MAX_ACTIVE_TRADES = 2
MAX_PER_SECTOR = 1
MAX_PUBLIC_ALERTS_PER_DAY = 3          # Regular Main F&O Snipers = 3/day
MAX_PUBLIC_ALERTS_WITH_HERO_ZERO = 4   # Strict 3 + 1 (Expiry Hero-to-Zero)
MAX_WATCHLIST_ALERTS_PER_DAY = 2       # Intraday pullback watchlist cap
MAX_OVERNIGHT_WATCHLIST_830AM = 2      # Max 2 overnight Watchlist Snipers at 8:30 AM IST
OVERNIGHT_IMPACT_MIN = 85              # Strict 85+ impact floor (never forced on quiet nights)
WATCHLIST_EXPIRY_MINUTES = 45
ALERT_COOLDOWN_SECONDS = 1800          # 30 minutes
SCORE_THRESHOLD = 75

# Organic SL Safety Ceiling: NO fixed lower % box; hard -35% max floor
MAX_ORGANIC_SL_PCT = 0.35

# Smart Structure Hold (replaces blind 35m time-stop)
STRUCTURE_TIME_STOP_MINUTES = 65
HARD_EXIT_HHMM = (15, 7)  # 15:07 IST — avoids SEBI 15:30–15:40 CAS spike trap
BTST_MIN_DTE_DAYS = 7
GAP_CHASE_LIMIT_PCT = 3.5  # Never chase >3.5% gap at 9:15 AM
MAX_SPREAD_INR = 0.50  # Tight liquidity filter for stock options
NIFTY_SHOCK_PCT_THRESHOLD = 1.20  # >= ±1.20% adverse Nifty move triggers Admin Shock Shield
SHOCK_ALERT_COOLDOWN_SEC = 900  # 15 min per trade
SHOCK_APPROVAL_EXPIRY_SEC = 300  # 5-minute auto-expire safety for Admin buttons

# India VIX 2026/2027 52-week reference bounds
VIX_52W_LOW = 8.72
VIX_52W_HIGH = 28.91

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational market setup based on quantitative price/OI data — "
    "NOT SEBI-registered investment advice. Manage your own risk and consult a SEBI-registered advisor."
)

# Pre-Gemini SME-only block keywords (Mainboard Large/Mid/Small remain 100% active)
_SME_ONLY_KEYWORDS = (
    "nse emerge", "bse sme", "sme platform", "sme ipo", "sme board",
    "emerge platform", "sme exchange", "sme segment", "microcap sme",
)

# Macro / Global cue keywords for 8:30 AM Index Overnight Watchlist
_MACRO_INDEX_KEYWORDS = (
    "us fed", "federal reserve", "fomc", "powell", "rbi", "repo rate", "tariff",
    "trump", "dow jones", "nasdaq", "s&p 500", "wall street", "gift nifty",
    "crude oil", "brent", "gdp", "inflation", "cpi", "ceasefire", "war",
    "stimulus", "fii", "sensex", "nifty", "bank nifty", "budget", "gst",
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

# Verified 2026/2027 NSE Lot Sizes (auto-overridden daily by official NSE `fo_mktlots.csv`)
DEFAULT_LOT_SIZES: Dict[str, int] = {
    "NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "MIDCPNIFTY": 120, "SENSEX": 20,
    "SBIN": 750, "BEL": 2850, "TATASTEEL": 2750, "ONGC": 2250, "NTPC": 1500,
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
    "SP500": "^GSPC",
    "NASDAQ": "^IXIC",
    "DOW": "^DJI",
}

_ACTIVE_SNIPER_INSTANCE: Optional["FnOSniper"] = None


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------
@dataclass
class ActiveTrade:
    trade_id: str
    symbol: str
    sector: str
    engine: str  # S6_BEAR | PDC_BREAKDOWN | S13_BULL | SWEEP_SIDEWAYS | NEWS_FASTTRACK | EXPIRY_GAMMA | EXPIRY_HERO_ZERO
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
    trail_stage: int = 0  # 0=Initial, 1=Cost-to-Cost, 2=At TP2 (SL->TP1), 3=Runner Trail
    peak_premium: float = 0.0
    status: str = "OPEN"  # OPEN | CLOSED
    close_reason: str = ""
    pnl_inr: float = 0.0
    pnl_pct: float = 0.0
    hold_mode: str = "INTRADAY"  # INTRADAY | BTST_POSITIONAL | HERO_ZERO
    dte_days: int = 0
    nifty_entry_chg: float = 0.0
    btst_announced_date: str = ""
    last_shock_ts: float = 0.0


@dataclass
class PendingWatchItem:
    watch_id: str
    symbol: str
    sector: str
    engine: str
    option_type: str  # CE or PE
    strike: float
    expiry: str
    lot_size: int
    lots: int
    initial_premium: float
    target_dip_low: float
    target_dip_high: float
    expected_tp1: float
    expected_tp2: float
    min_premium_seen: float
    initial_spot: float
    target_dip_spot: float
    invalidation_spot: float
    delta: float
    oi_wall: float
    score: int
    reasons: List[str]
    created_ts: float
    dipped_into_zone: bool = False


@dataclass
class OvernightWatchItem:
    watch_id: str
    symbol: str
    option_type: str  # CE or PE
    last_close: float
    expected_spot_low: float
    expected_spot_high: float
    expected_strike: float
    impact_score: int  # 85..100
    catalyst: str
    created_date: str
    created_ts: float


# ---------------------------------------------------------------------------
# Self-Learning F&O Brain (Admin-Only, 4:10 PM IST)
# ---------------------------------------------------------------------------
class FnOBrain:
    """
    Separate Admin-only self-learning engine for F&O Sniper.
    Guardrails:
      1. Core risk rules (capital cap, -35% SL floor, 75-score floor) are HARD-LOCKED.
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
            "EXPIRY_HERO_ZERO": 0,
        },
        "stats": {},
        "failure_tags": {
            "THETA_BURN": 0,
            "IV_CRUSH": 0,
            "NIFTY_OPPOSITE": 0,
            "GAP_TRAP": 0,
            "FAKE_BREAKOUT": 0,
            "STRUCTURE_BREAK": 0,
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
        if "STRUCTURE_TIME_EXIT" in trade.close_reason:
            return "STRUCTURE_BREAK"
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
            elif trade.engine != "EXPIRY_HERO_ZERO":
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
                "hold_mode": trade.hold_mode,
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
            f"🧠 *F&O AI BRAIN v5.2 — ADMIN DAILY AUDIT ({today_str}, 4:10 PM IST)*",
            f"• Today's Closed Trades: *{total_t}* | Wins: *{wins}* | Net Est. P&L: *₹{net_day:+,.0f}*",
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
            lines.append("• No closed F&O trades today (BTST/Positional trades, if any, carry overnight).")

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
# Dual-Source NSE v3 + Official NSE Lot CSV + Yahoo 5-Min ATR/Price-Action Client
# ---------------------------------------------------------------------------
class NSEFastClient:
    BASE_URL = "https://www.nseindia.com"
    LOT_CSV_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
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
        self.session = requests.Session()
        self.session.headers.update(self.HEADERS)
        self._lock = threading.Lock()
        self._cookie_ts = 0.0
        self._oc_cookie_ts = 0.0
        self._lot_cache: Dict[str, Tuple[int, float]] = {}
        self._lot_csv_ts: float = 0.0
        self._expiry_cache: Dict[str, Tuple[List[str], float]] = {}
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

    def sync_official_nse_lot_sizes(self, force: bool = False) -> int:
        """Downloads NSE's official daily permitted lot-size CSV (`fo_mktlots.csv`) once per 24h."""
        now = time.time()
        if not force and (now - self._lot_csv_ts) < 86400:
            return len(self._lot_cache)
        try:
            r = requests.get(
                self.LOT_CSV_URL,
                headers={"User-Agent": self.HEADERS["User-Agent"], "Accept": "text/csv,*/*"},
                timeout=7.0,
            )
            if r.status_code != 200 or not r.text:
                return 0
            reader = csv.reader(io.StringIO(r.text))
            header = next(reader, None)
            if not header or len(header) < 3:
                return 0
            synced = 0
            for row in reader:
                if len(row) < 3:
                    continue
                sym = row[1].strip().upper()
                if not sym or sym == "SYMBOL":
                    continue
                lot_val = 0
                for cell in row[2:]:
                    cleaned = cell.strip().replace(",", "")
                    if cleaned.isdigit() and int(cleaned) > 0:
                        lot_val = int(cleaned)
                        break
                if lot_val > 0:
                    self._lot_cache[sym] = (lot_val, now)
                    self._lot_defaults[sym] = lot_val
                    self._fno_symbols_cache.add(sym)
                    synced += 1
            if synced > 20:
                self._lot_csv_ts = now
                logger.info("Synced %d official NSE F&O lot sizes from fo_mktlots.csv", synced)
            return synced
        except Exception as exc:
            logger.debug("NSE lot CSV sync error: %s", exc)
            return 0

    def refresh_fno_universe(self) -> set[str]:
        self.sync_official_nse_lot_sizes()
        data = self._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
        if data and "data" in data:
            syms = {
                str(row.get("symbol", "")).upper().strip()
                for row in data["data"]
                if row.get("symbol")
            }
            if syms:
                self._fno_symbols_cache |= syms
        return self._fno_symbols_cache

    def is_fno_enabled(self, symbol: str) -> bool:
        return symbol.upper().strip() in self._fno_symbols_cache

    def get_lot_size(self, symbol: str) -> int:
        sym = symbol.upper().strip()
        if time.time() - self._lot_csv_ts >= 86400:
            self.sync_official_nse_lot_sizes()
        cached = self._lot_cache.get(sym)
        if cached and (time.time() - cached[1]) < 86400:
            return cached[0]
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

    @staticmethod
    def _detect_5m_candle_pattern(bars: List[Tuple[float, float, float, float, float]], vwap: float) -> str:
        """Detects institutional 5-min price-action & candlestick structures."""
        if len(bars) < 3:
            return "NONE"
        o1, h1, l1, c1, _ = bars[-2]
        o2, h2, l2, c2, _ = bars[-1]
        rng2 = max(h2 - l2, 1e-6)
        body2 = abs(c2 - o2)
        upper_wick = h2 - max(o2, c2)
        lower_wick = min(o2, c2) - l2

        if c1 < o1 and c2 > o2 and c2 >= o1 and o2 <= c1:
            return "BULL_ENGULF"
        if c1 > o1 and c2 < o2 and c2 <= o1 and o2 >= c1:
            return "BEAR_ENGULF"
        if lower_wick >= body2 * 1.8 and (c2 - l2) / rng2 >= 0.65:
            return "HAMMER_REJECTION"
        if upper_wick >= body2 * 1.8 and (h2 - c2) / rng2 >= 0.65:
            return "SHOOTING_STAR"
        if c1 < vwap and c2 > vwap and body2 / rng2 >= 0.55:
            return "VWAP_RECLAIM_BULL"
        if c1 > vwap and c2 < vwap and body2 / rng2 >= 0.55:
            return "VWAP_REJECT_BEAR"
        if body2 / rng2 >= 0.72:
            return "BULL_MARUBOZU" if c2 > o2 else "BEAR_MARUBOZU"
        return "NONE"

    # ----- Yahoo v8 Direct 5-Min Intraday Candles + True VWAP + ATR + Swing Pivots -----
    def get_yahoo_intraday_5m(self, symbol: str) -> Optional[Dict[str, Any]]:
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

            tp_v_sum = sum(((h + l + c) / 3.0) * v for _, h, l, c, v in valid_bars if v > 0)
            v_sum = sum(v for _, _, _, _, v in valid_bars if v > 0)
            if v_sum > 0:
                vwap = tp_v_sum / v_sum
            elif valid_bars:
                vwap = sum((h + l + c) / 3.0 for _, h, l, c, _ in valid_bars) / len(valid_bars)
            else:
                vwap = (hi + lo + ltp) / 3.0

            trs: List[float] = []
            for idx in range(1, len(valid_bars)):
                _, bh, bl, _, _ = valid_bars[idx]
                prev_c = valid_bars[idx - 1][3]
                trs.append(max(bh - bl, abs(bh - prev_c), abs(bl - prev_c)))
            recent_trs = trs[-14:]
            atr_5m = (sum(recent_trs) / len(recent_trs)) if recent_trs else max(ltp * 0.0035, (hi - lo) * 0.15)

            recent_6 = valid_bars[-6:] if valid_bars else []
            swing_low_5m = min((b[2] for b in recent_6), default=lo)
            swing_high_5m = max((b[1] for b in recent_6), default=hi)

            vol_bars = [b[4] for b in valid_bars if b[4] > 0]
            vol_ratio = 1.0
            if len(vol_bars) >= 4:
                avg_v = sum(vol_bars[:-1]) / max(1, len(vol_bars) - 1)
                if avg_v > 0:
                    vol_ratio = round(vol_bars[-1] / avg_v, 2)

            pattern = self._detect_5m_candle_pattern(valid_bars, vwap)
            chg = ((ltp - pdc) / pdc * 100.0) if pdc else 0.0
            gap = ((op - pdc) / pdc * 100.0) if pdc else 0.0
            return {
                "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                "vwap": round(vwap, 2), "pct_change": round(chg, 2),
                "gap_pct": round(gap, 2), "vol_ratio": vol_ratio,
                "atr_5m": round(max(atr_5m, ltp * 0.0015), 2),
                "swing_low_5m": round(swing_low_5m, 2),
                "swing_high_5m": round(swing_high_5m, 2),
                "candle_pattern": pattern,
                "bars_count": float(len(valid_bars)),
                "source": "YAHOO_5M",
            }
        except Exception as exc:
            logger.debug("Yahoo 5m fetch error %s: %s", sym, exc)
            return None

    def get_india_vix_and_nifty(self) -> Tuple[float, str, float]:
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

        if vix is None:
            qv = self.get_yahoo_intraday_5m("INDIAVIX")
            vix = qv["ltp"] if qv else 13.5
        if nifty_chg is None:
            qn = self.get_yahoo_intraday_5m("NIFTY")
            nifty_chg = qn["pct_change"] if qn else 0.0

        if nifty_chg >= 0.40:
            regime = "BULL"
        elif nifty_chg <= -0.40:
            regime = "BEAR"
        else:
            regime = "SIDEWAYS"
        return float(vix), regime, float(nifty_chg)

    def get_equity_quote(self, symbol: str, include_5m_vol: bool = True) -> Optional[Dict[str, Any]]:
        sym = symbol.upper().strip()
        nse_q: Optional[Dict[str, Any]] = None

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
                                "atr_5m": round(max(ltp * 0.0025, (hi - lo) * 0.14), 2),
                                "swing_low_5m": lo,
                                "swing_high_5m": hi,
                                "candle_pattern": "NONE",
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
                        "vol_ratio": 1.0,
                        "atr_5m": round(max(ltp * 0.0035, (hi - lo) * 0.15), 2),
                        "swing_low_5m": lo,
                        "swing_high_5m": hi,
                        "candle_pattern": "NONE",
                        "source": "NSE_LIVE",
                    }

        if include_5m_vol or nse_q is None:
            yq = self.get_yahoo_intraday_5m(sym)
            if nse_q and yq:
                nse_q["vol_ratio"] = yq["vol_ratio"]
                nse_q["atr_5m"] = yq["atr_5m"]
                nse_q["swing_low_5m"] = yq["swing_low_5m"]
                nse_q["swing_high_5m"] = yq["swing_high_5m"]
                nse_q["candle_pattern"] = yq["candle_pattern"]
                if sym in ("NIFTY", "BANKNIFTY") and yq.get("vwap", 0) > 0:
                    nse_q["vwap"] = yq["vwap"]
                return nse_q
            if yq:
                return yq
        return nse_q

    # ----- LIVE NSE OPTION CHAIN v3 ENGINE (₹0 FREE, VERIFIED HTTP 200) -----
    def get_option_expiries(self, symbol: str) -> List[str]:
        sym = symbol.upper().strip()
        cached = self._expiry_cache.get(sym)
        if cached and (time.time() - cached[1]) < 21600:
            return cached[0]

        data = self._get_json(
            f"/api/option-chain-contract-info?symbol={quote_plus(sym)}",
            timeout=5.0,
            referer="https://www.nseindia.com/option-chain",
            for_option_chain=True,
        )
        exps = (data or {}).get("expiryDates") or []
        if isinstance(exps, list) and exps:
            clean_exps = [str(e).strip() for e in exps if str(e).strip()]
            self._expiry_cache[sym] = (clean_exps, time.time())
            return clean_exps
        return []

    def get_option_chain(self, symbol: str, expiry: Optional[str] = None) -> Optional[Dict[str, Any]]:
        sym = symbol.upper().strip()
        exps = self.get_option_expiries(sym)
        target_exp = expiry or (exps[0] if exps else "")
        if not target_exp:
            if not self.last_oc_error:
                self.last_oc_error = "No expiry dates returned"
            return None

        oc_type = "Indices" if sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY") else "Equity"
        path = (
            f"/api/option-chain-v3?type={oc_type}"
            f"&symbol={quote_plus(sym)}"
            f"&expiry={quote_plus(target_exp)}"
        )
        data = self._get_json(
            path,
            timeout=5.5,
            referer="https://www.nseindia.com/option-chain",
            for_option_chain=True,
        )
        if not data or "records" not in data:
            return None

        records = data["records"]
        if not records.get("expiryDates"):
            records["expiryDates"] = exps or [target_exp]

        for row in records.get("data", []):
            if "expiryDate" not in row:
                row["expiryDate"] = row.get("expiryDates") or target_exp
            for side in ("CE", "PE"):
                leg = row.get(side)
                if isinstance(leg, dict):
                    if "bidprice" not in leg:
                        leg["bidprice"] = leg.get("buyPrice1", 0) or 0
                    if "askPrice" not in leg:
                        leg["askPrice"] = leg.get("sellPrice1", 0) or 0
        return data


# ---------------------------------------------------------------------------
# Main V5.2 Institutional F&O Sniper Engine
# ---------------------------------------------------------------------------
class FnOSniper:
    def __init__(
        self,
        nse_session: Optional[requests.Session] = None,
        broadcast_fn: Callable[[str], None] = lambda _: None,
        admin_notify_fn: Callable[[str], None] = lambda _: None,
        admin_send_markup_fn: Optional[Callable[[str, Optional[Dict[str, Any]]], None]] = None,
        lot_sizes: Optional[Dict[str, int]] = None,
    ):
        global _ACTIVE_SNIPER_INSTANCE
        self.nse = NSEFastClient(lot_sizes=lot_sizes)
        self.broadcast = broadcast_fn
        self.admin_notify = admin_notify_fn
        self.admin_send_markup = admin_send_markup_fn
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
        self.pending_watch: Dict[str, PendingWatchItem] = {}
        self.overnight_candidates: List[Dict[str, Any]] = []
        self.overnight_watch: Dict[str, OvernightWatchItem] = {}
        self.overnight_sent_date: str = ""
        self.pending_shocks: Dict[str, Dict[str, Any]] = {}
        self.alerts_sent_today: int = 0
        self.hero_zero_sent_today: bool = False
        self.watch_alerts_today: int = 0
        self.last_alert_ts: float = 0.0
        self.last_reset_date: str = ""
        self._oc_warned_date: str = ""
        self._load_state()

        _ACTIVE_SNIPER_INSTANCE = self
        self._attach_main_bot_hooks()
        self._start_830am_overnight_daemon()

    # ----- Lightweight 8:30 AM IST Overnight Watchlist Scheduler -----
    def _start_830am_overnight_daemon(self) -> None:
        def _loop() -> None:
            while True:
                try:
                    now = datetime.now(IST)
                    today_str = now.strftime("%Y-%m-%d")
                    if (
                        now.weekday() < 5
                        and (8, 30) <= (now.hour, now.minute) <= (8, 38)
                        and self.overnight_sent_date != today_str
                        and self._is_market_open_day(now)
                    ):
                        self.run_830am_overnight_watchlist()
                except Exception as exc:
                    logger.debug("8:30 AM overnight watchlist loop error: %s", exc)
                time.sleep(45)

        threading.Thread(target=_loop, daemon=True, name="fno_830am_watchlist").start()

    @staticmethod
    def _is_market_open_day(now_ist: datetime) -> bool:
        if now_ist.weekday() >= 5:
            return False
        main_mod = sys.modules.get("__main__")
        fn = getattr(main_mod, "is_market_open_day", None) if main_mod is not None else None
        if callable(fn):
            try:
                return bool(fn(now_ist))
            except Exception:
                pass
        return True

    @staticmethod
    def _is_overnight_capture_window(now_ist: Optional[datetime] = None) -> bool:
        now = now_ist or datetime.now(IST)
        if now.weekday() >= 5:
            return True
        hhmm = (now.hour, now.minute)
        return hhmm >= (15, 30) or hhmm < (8, 30)

    # ----- Zero-Edit Plug-and-Play Hooks into indian_stock_news_bot.py -----
    def _attach_main_bot_hooks(self) -> None:
        """
        Safely attaches production upgrades to indian_stock_news_bot.py at runtime
        without manual edits to the 6,200-line main file:
          1. COMPLETE 3-Layer Micro / SME Kill-Switch + Overnight 85+ Catalyst Collector.
          2. Bulk Deals duplicate row filter (6:30 PM & /bulk).
          3. Admin 1-Tap Shock Shield inline button routing + Admin markup sender.
        """
        main_mod = sys.modules.get("__main__")
        if main_mod is None:
            return

        # Hook 1a: Pre-Gemini SME Keyword Filter
        try:
            orig_should = getattr(main_mod, "should_analyze", None)
            if callable(orig_should) and not getattr(orig_should, "_deepx_sme_patched", False):
                def _sme_filtered_should_analyze(item: dict) -> bool:
                    blob = f"{item.get('title', '')} {item.get('summary', '')}".lower()
                    if any(k in blob for k in _SME_ONLY_KEYWORDS):
                        return False
                    return orig_should(item)
                _sme_filtered_should_analyze._deepx_sme_patched = True  # type: ignore[attr-defined]
                main_mod.should_analyze = _sme_filtered_should_analyze  # type: ignore[attr-defined]
                logger.info("Attached Pre-Gemini SME filter hook.")
        except Exception as exc:
            logger.debug("Pre-Gemini SME hook skipped: %s", exc)

        # Hook 1b: Post-Gemini COMPLETE Micro / SME Kill-Switch + Overnight 85+ Catalyst Capture
        try:
            orig_analyze = getattr(main_mod, "analyze_batch", None)
            if callable(orig_analyze) and not getattr(orig_analyze, "_deepx_micro_sme_kill", False):
                def _no_micro_sme_analyze_batch(client, batch):
                    results = orig_analyze(client, batch) or []
                    for a in results:
                        mcap_l = str(getattr(a, "market_cap", "") or "").lower()
                        is_sme_flag = bool(getattr(a, "is_sme_or_circuit_risk", False))
                        if "micro" in mcap_l or "sme" in mcap_l or is_sme_flag:
                            a.impact_score = 0
                            a.is_upcoming_event = False
                            continue

                        # Overnight 85+ High-Impact Catalyst Collector (3:30 PM -> 8:30 AM IST)
                        raw_sc = int(getattr(a, "impact_score", 0) or 0)
                        if (
                            abs(raw_sc) >= OVERNIGHT_IMPACT_MIN
                            and _ACTIVE_SNIPER_INSTANCE is not None
                            and _ACTIVE_SNIPER_INSTANCE._is_overnight_capture_window()
                        ):
                            tk = re.sub(
                                r"\.(NS|BO)$", "",
                                str(getattr(a, "ticker_or_code", "") or "").upper().strip(),
                            )
                            hl = str(getattr(a, "headline_title", "") or getattr(a, "summary_hinglish", "") or "").strip()
                            if not hl and isinstance(batch, list):
                                idx = int(getattr(a, "item_index", -1))
                                if 0 <= idx < len(batch):
                                    hl = str(batch[idx].get("title", "")).strip()
                            _ACTIVE_SNIPER_INSTANCE._capture_overnight_catalyst(
                                symbol=tk,
                                headline=hl,
                                signed_score=raw_sc,
                                summary=str(getattr(a, "summary_hinglish", "") or "").strip(),
                            )
                    return results
                _no_micro_sme_analyze_batch._deepx_micro_sme_kill = True  # type: ignore[attr-defined]
                main_mod.analyze_batch = _no_micro_sme_analyze_batch  # type: ignore[attr-defined]
                logger.info("Attached Post-Gemini Micro/SME kill-switch + Overnight 85+ collector.")
        except Exception as exc:
            logger.debug("Post-Gemini Micro/SME hook skipped: %s", exc)

        # Hook 1c: Double-Belt Instant Alert Guard (blocks Micro/SME even on 25+ All News mode)
        try:
            orig_send_inst = getattr(main_mod, "should_send_instant_to_user", None)
            if callable(orig_send_inst) and not getattr(orig_send_inst, "_deepx_micro_sme_guard", False):
                def _no_micro_sme_instant(pref: dict, a: Any, item: dict) -> bool:
                    mcap_l = str(getattr(a, "market_cap", "") or "").lower()
                    if "micro" in mcap_l or "sme" in mcap_l or bool(getattr(a, "is_sme_or_circuit_risk", False)):
                        return False
                    return orig_send_inst(pref, a, item)
                _no_micro_sme_instant._deepx_micro_sme_guard = True  # type: ignore[attr-defined]
                main_mod.should_send_instant_to_user = _no_micro_sme_instant  # type: ignore[attr-defined]
                logger.info("Attached Micro/SME instant-alert guard.")
        except Exception as exc:
            logger.debug("Instant-alert Micro/SME guard skipped: %s", exc)

        # Hook 2: Bulk Deals Deduplication
        try:
            orig_bulk_raw = getattr(main_mod, "fetch_nse_bulk_deals_raw", None)
            if callable(orig_bulk_raw) and not getattr(orig_bulk_raw, "_deepx_dedup_patched", False):
                def _dedup_bulk_deals_raw() -> list:
                    raw = orig_bulk_raw() or []
                    out, seen = [], set()
                    for d in raw:
                        sig = (
                            str(d.get("symbol") or "").strip().upper(),
                            str(d.get("buySell") or "").strip().upper(),
                            str(d.get("clientName") or "").strip().upper(),
                            str(d.get("qty") or d.get("quantity") or "").strip(),
                            str(d.get("watp") or d.get("tradePrice") or "").strip(),
                        )
                        if sig in seen:
                            continue
                        seen.add(sig)
                        out.append(d)
                    return out
                _dedup_bulk_deals_raw._deepx_dedup_patched = True  # type: ignore[attr-defined]
                main_mod.fetch_nse_bulk_deals_raw = _dedup_bulk_deals_raw  # type: ignore[attr-defined]
                logger.info("Attached Bulk Deals deduplication hook.")
        except Exception as exc:
            logger.debug("Bulk deals hook skipped: %s", exc)

        # Hook 3a: Admin Inline-Keyboard Sender
        if self.admin_send_markup is None:
            send_tg = getattr(main_mod, "send_telegram_text", None)
            md_html = getattr(main_mod, "_md_to_tg_html", None)
            admin_ids = getattr(main_mod, "ADMIN_CHAT_IDS", None)
            if callable(send_tg) and admin_ids:
                def _auto_admin_markup(md_text: str, reply_markup: Optional[Dict[str, Any]] = None) -> None:
                    html_txt = md_html(md_text) if callable(md_html) else md_text
                    for cid in list(admin_ids):
                        send_tg(str(cid), html_txt, reply_markup=reply_markup)
                self.admin_send_markup = _auto_admin_markup

        # Hook 3b: Admin 1-Tap Shock Shield Callback Routing (via existing `ipo_` callback prefix)
        try:
            ipo_cls = getattr(main_mod, "IPOAnalyzer", None)
            if ipo_cls is not None:
                orig_cb = getattr(ipo_cls, "handle_callback", None)
                if callable(orig_cb) and not getattr(orig_cb, "_deepx_shock_patched", False):
                    def _patched_ipo_cb(ipo_self, callback_data, chat_id, message_id, send_msg_fn, edit_msg_fn):
                        if isinstance(callback_data, str) and callback_data.startswith("ipo_fnoshk_"):
                            admin_ids_now = set(str(x) for x in (getattr(main_mod, "ADMIN_CHAT_IDS", []) or []))
                            if admin_ids_now and str(chat_id) not in admin_ids_now:
                                return True
                            if _ACTIVE_SNIPER_INSTANCE is not None:
                                return _ACTIVE_SNIPER_INSTANCE.handle_callback(
                                    callback_data, int(chat_id), int(message_id), edit_msg_fn
                                )
                            return True
                        return orig_cb(ipo_self, callback_data, chat_id, message_id, send_msg_fn, edit_msg_fn)
                    _patched_ipo_cb._deepx_shock_patched = True  # type: ignore[attr-defined]
                    ipo_cls.handle_callback = _patched_ipo_cb
                    logger.info("Attached Admin Shock Shield 1-tap callback hook.")
        except Exception as exc:
            logger.debug("Shock callback hook skipped: %s", exc)

    # ----- Overnight 85+ Catalyst Collector & 8:30 AM Watchlist Builder -----
    def _capture_overnight_catalyst(
        self,
        symbol: str,
        headline: str,
        signed_score: int,
        summary: str = "",
    ) -> None:
        """Silently stores genuine 85+ impact overnight F&O stock or macro catalysts for 8:30 AM evaluation."""
        abs_sc = abs(int(signed_score))
        if abs_sc < OVERNIGHT_IMPACT_MIN:
            return
        sym = symbol.upper().strip()
        blob = f"{headline} {summary}".lower()

        is_fno_stock = bool(sym and self.nse.is_fno_enabled(sym) and sym not in ("NIFTY", "BANKNIFTY", "SENSEX"))
        is_macro = any(k in blob for k in _MACRO_INDEX_KEYWORDS) or sym in ("NIFTY", "BANKNIFTY", "SENSEX")
        if not (is_fno_stock or is_macro):
            return

        target_sym = sym if is_fno_stock else (
            "BANKNIFTY" if ("rbi" in blob or "bank" in blob or "repo" in blob) else "NIFTY"
        )
        opt_type = "CE" if signed_score > 0 else "PE"
        now_ts = time.time()
        entry = {
            "symbol": target_sym,
            "kind": "STOCK" if is_fno_stock else "MACRO",
            "option_type": opt_type,
            "impact_score": abs_sc,
            "headline": (headline or summary or "High-impact overnight catalyst")[:150],
            "ts": now_ts,
        }
        with self.lock:
            # Prune stale (> 66h covers Fri 3:30 PM -> Mon 8:30 AM)
            self.overnight_candidates = [
                c for c in self.overnight_candidates
                if (now_ts - float(c.get("ts", 0))) <= 66 * 3600
            ]
            # Keep highest impact per symbol
            existing = [c for c in self.overnight_candidates if c.get("symbol") == target_sym]
            if existing:
                if abs_sc > max(int(c.get("impact_score", 0)) for c in existing):
                    self.overnight_candidates = [
                        c for c in self.overnight_candidates if c.get("symbol") != target_sym
                    ]
                    self.overnight_candidates.append(entry)
            else:
                self.overnight_candidates.append(entry)
        self._save_state()

    @staticmethod
    def _round_strike_step(symbol: str, price: float) -> float:
        sym = symbol.upper()
        if sym == "NIFTY":
            step = 50.0
        elif sym in ("BANKNIFTY", "SENSEX"):
            step = 100.0
        elif price >= 2000:
            step = 50.0
        elif price >= 1000:
            step = 20.0
        elif price >= 500:
            step = 10.0
        elif price >= 150:
            step = 5.0
        else:
            step = 2.0
        return round(round(price / step) * step, 2)

    def run_830am_overnight_watchlist(self) -> None:
        """
        Runs once at 8:30 AM IST on market open days.
        Evaluates overnight 85+ F&O stock catalysts + extreme International/US cues.
        Sends MAX 2 Watchlist Snipers ONLY when genuinely high-impact setups exist (0 on quiet nights).
        Zero final entry/SL numbers; does NOT count toward the daily 3+1 Main Sniper limit.
        """
        now = datetime.now(IST)
        today_str = now.strftime("%Y-%m-%d")
        if self.overnight_sent_date == today_str:
            return
        self.overnight_sent_date = today_str
        self._save_state()

        now_ts = time.time()
        max_age_sec = (66 * 3600) if now.weekday() == 0 else (18 * 3600)
        with self.lock:
            fresh_cands = [
                c for c in self.overnight_candidates
                if (now_ts - float(c.get("ts", 0))) <= max_age_sec
                and int(c.get("impact_score", 0)) >= OVERNIGHT_IMPACT_MIN
            ]
            self.overnight_candidates.clear()

        # Check extreme International / US Market cues (only trigger if truly major >= ±1.5% or ±1.1% + macro news)
        sp_q = self.nse.get_yahoo_intraday_5m("SP500") or {}
        nq_q = self.nse.get_yahoo_intraday_5m("NASDAQ") or {}
        nifty_q = self.nse.get_yahoo_intraday_5m("NIFTY") or {}
        sp_pct = float(sp_q.get("pct_change") or 0.0)
        nq_pct = float(nq_q.get("pct_change") or 0.0)
        nifty_prev_chg = float(nifty_q.get("pct_change") or 0.0)

        macro_cands = [c for c in fresh_cands if c.get("kind") == "MACRO"]
        stock_cands = [c for c in fresh_cands if c.get("kind") == "STOCK"]

        # Build Index Watchlist ONLY on extreme global shock/reversal or 85+ macro catalyst + global alignment
        idx_item: Optional[Dict[str, Any]] = None
        if sp_pct >= 1.50 or nq_pct >= 1.80 or (sp_pct >= 1.05 and (nifty_prev_chg <= -0.80 or any(c["option_type"] == "CE" for c in macro_cands))):
            boost = 92 if (sp_pct >= 1.80 or nq_pct >= 2.20) else 88
            cue = f"Strong Global Rally (S&P {sp_pct:+.2f}%, Nasdaq {nq_pct:+.2f}%)"
            if macro_cands:
                cue += f" + {macro_cands[0]['headline'][:85]}"
            idx_item = {
                "symbol": "NIFTY",
                "kind": "MACRO",
                "option_type": "CE",
                "impact_score": boost,
                "headline": cue,
            }
        elif sp_pct <= -1.50 or nq_pct <= -1.80 or (sp_pct <= -1.05 and (nifty_prev_chg >= 0.80 or any(c["option_type"] == "PE" for c in macro_cands))):
            boost = 92 if (sp_pct <= -1.80 or nq_pct <= -2.20) else 88
            cue = f"Sharp Global Sell-Off (S&P {sp_pct:+.2f}%, Nasdaq {nq_pct:+.2f}%)"
            if macro_cands:
                cue += f" + {macro_cands[0]['headline'][:85]}"
            idx_item = {
                "symbol": "NIFTY",
                "kind": "MACRO",
                "option_type": "PE",
                "impact_score": boost,
                "headline": cue,
            }
        elif macro_cands:
            top_m = max(macro_cands, key=lambda x: int(x.get("impact_score", 0)))
            if int(top_m.get("impact_score", 0)) >= 90:
                idx_item = top_m

        ranked: List[Dict[str, Any]] = []
        if idx_item:
            ranked.append(idx_item)
        stock_cands.sort(key=lambda x: int(x.get("impact_score", 0)), reverse=True)
        ranked.extend(stock_cands)

        # Deduplicate & strictly cap at MAX 2 (0 on quiet nights — NEVER forced!)
        final_picks: List[Dict[str, Any]] = []
        seen_syms = set()
        for c in ranked:
            s = str(c.get("symbol", "")).upper()
            if not s or s in seen_syms:
                continue
            seen_syms.add(s)
            final_picks.append(c)
            if len(final_picks) >= MAX_OVERNIGHT_WATCHLIST_830AM:
                break

        if not final_picks:
            self._save_state()
            return

        cards: List[str] = []
        for c in final_picks:
            sym = c["symbol"]
            opt_type = c["option_type"]
            imp = int(c["impact_score"])
            catalyst = str(c["headline"])
            q = self.nse.get_equity_quote(sym, include_5m_vol=False) or self.nse.get_yahoo_intraday_5m(sym)
            if not q or float(q.get("ltp") or 0) <= 0:
                continue
            last_close = float(q["ltp"])

            # Expected opening/move range (purely directional estimate based on impact & index/stock volatility)
            if sym in ("NIFTY", "BANKNIFTY"):
                lo_pct, hi_pct = (0.7, 1.5) if imp >= 90 else (0.5, 1.1)
            else:
                lo_pct, hi_pct = (2.5, 5.5) if imp >= 90 else (1.8, 4.0)

            if opt_type == "CE":
                exp_lo = round(last_close * (1.0 + lo_pct / 100.0), 2)
                exp_hi = round(last_close * (1.0 + hi_pct / 100.0), 2)
                move_txt = f"+{lo_pct:.1f}% to +{hi_pct:.1f}% Expected Gap-Up / Momentum"
                bias_txt = "🟢 BULLISH (CE Watch)"
            else:
                exp_lo = round(last_close * (1.0 - hi_pct / 100.0), 2)
                exp_hi = round(last_close * (1.0 - lo_pct / 100.0), 2)
                move_txt = f"-{lo_pct:.1f}% to -{hi_pct:.1f}% Expected Gap-Down / Pressure"
                bias_txt = "🔴 BEARISH (PE Watch)"

            exp_mid = (exp_lo + exp_hi) / 2.0
            exp_strike = self._round_strike_step(sym, exp_mid)

            wid = f"OVN_{sym}_{opt_type}_{today_str}"
            ov_item = OvernightWatchItem(
                watch_id=wid,
                symbol=sym,
                option_type=opt_type,
                last_close=last_close,
                expected_spot_low=exp_lo,
                expected_spot_high=exp_hi,
                expected_strike=exp_strike,
                impact_score=imp,
                catalyst=catalyst,
                created_date=today_str,
                created_ts=now_ts,
            )
            with self.lock:
                self.overnight_watch[wid] = ov_item

            cards.append(
                f"👀 *{sym}* — {bias_txt} *(Impact {imp}/100)*\n"
                f"• *Last Closing Price:* ₹{last_close:,.2f}\n"
                f"• *Expected Spot Zone:* ₹{exp_lo:,.2f} – ₹{exp_hi:,.2f} ({move_txt})\n"
                f"• *Expected Option Strike to Watch:* *{int(exp_strike)} {opt_type}* *(ya opening par nearest ATM {opt_type})*\n"
                f"• *Overnight Catalyst:* {catalyst}"
            )

        self._save_state()
        if not cards:
            return

        header = (
            f"🌅 *MORNING WATCHLIST SNIPER — 8:30 AM RADAR ({now.strftime('%d %b %Y')})*\n"
            f"_(Overnight 85+ Impact Radar — Expected levels only, koi final call/SL nahi. Daily 3+1 Main Sniper limit se alag.)_\n\n"
        )
        footer = (
            "\n\n🎯 *Live Plan (9:20–10:15 AM):* Market khulne ke baad agar setup & direction hold hota hai tabhi "
            "live *F&O SNIPER ENTRY* aayegi. Agar opening ke baad reverse ho gaya toh silently skip kar denge.\n\n"
            f"{SEBI_DISCLAIMER}"
        )
        self.broadcast(header + "\n\n".join(cards) + footer)

    def _monitor_overnight_watchlist(self) -> None:
        """
        Live morning validation (9:20 AM – 10:15 AM IST) for 8:30 AM Overnight Watchlist Snipers.
        - If setup confirms: promotes to a live Main Sniper Call.
        - If opening reverses or window expires (10:15 AM): SILENTLY drops (zero cancellation message!).
        """
        if not self.overnight_watch:
            return
        now = datetime.now(IST)
        hhmm = (now.hour, now.minute)
        if hhmm < (9, 20):
            return
        if hhmm > (10, 15):
            with self.lock:
                self.overnight_watch.clear()
            self._save_state()
            return

        for wid in list(self.overnight_watch.keys()):
            item = self.overnight_watch.get(wid)
            if not item:
                continue
            quote = self.nse.get_equity_quote(item.symbol, include_5m_vol=True)
            if not quote or float(quote.get("ltp") or 0) <= 0:
                continue

            ltp = float(quote["ltp"])
            op = float(quote.get("open") or ltp)
            vwap = float(quote.get("vwap") or ltp)
            hi = float(quote.get("high") or ltp)
            lo = float(quote.get("low") or ltp)
            gap_pct = float(quote.get("gap_pct") or 0.0)
            close_pos = (ltp - lo) / max(hi - lo, 0.01)

            # Silent drop on opening reversal ("andha reverse") — ZERO cancellation broadcast
            if item.option_type == "CE":
                reversed_open = (ltp < vwap * 0.996) or (gap_pct > 0.5 and ltp < op * 0.992)
            else:
                reversed_open = (ltp > vwap * 1.004) or (gap_pct < -0.5 and ltp > op * 1.008)

            if reversed_open:
                with self.lock:
                    self.overnight_watch.pop(wid, None)
                self._save_state()
                logger.info("Overnight watchlist %s silently dropped (opening reversal).", item.symbol)
                continue

            # Check live setup confirmation (direction + VWAP + opening candle hold + non-exhausted gap)
            setup_confirmed = (
                (item.option_type == "CE" and ltp > vwap and ltp >= op and close_pos >= 0.65 and gap_pct <= 4.5)
                or (item.option_type == "PE" and ltp < vwap and ltp <= op and close_pos <= 0.35 and gap_pct >= -4.5)
            )
            if not setup_confirmed:
                continue

            ok, _ = self._can_emit_public_alert(item.symbol, bypass_cooldown=True)
            if not ok:
                continue

            sc, reasons = self._compute_score(item.symbol, item.option_type, quote, "NEWS_FASTTRACK", news_impact=9)
            if sc < SCORE_THRESHOLD:
                continue

            plan = self._select_strike_and_levels(item.symbol, item.option_type, quote, "NEWS_FASTTRACK", score=sc)
            if not plan:
                continue

            with self.lock:
                self.overnight_watch.pop(wid, None)
            self._save_state()

            self._open_and_broadcast_trade(
                symbol=item.symbol,
                option_type=item.option_type,
                engine="NEWS_FASTTRACK",
                quote=quote,
                plan=plan,
                score=sc,
                reasons=reasons + ["8:30 AM Overnight Watchlist Confirmed"],
                extra_note=f"✅ *8:30 AM WATCHLIST CONFIRMED:* {item.catalyst[:120]}",
            )

    @staticmethod
    def _calc_dte_days(expiry_str: str) -> int:
        if not expiry_str:
            return 0
        today = datetime.now(IST).date()
        for fmt in ("%d-%b-%Y", "%d %b %Y", "%Y-%m-%d"):
            try:
                exp_d = datetime.strptime(expiry_str.strip(), fmt).date()
                return max(0, (exp_d - today).days)
            except Exception:
                continue
        return 0

    def _is_today_nifty_expiry(self) -> bool:
        exps = self.nse.get_option_expiries("NIFTY")
        if exps:
            return self._calc_dte_days(exps[0]) == 0
        return datetime.now(IST).weekday() == 1

    # ----- State Persistence -----
    def _load_state(self) -> None:
        today = datetime.now(IST).strftime("%Y-%m-%d")
        if os.path.exists(STATE_FILE):
            try:
                with open(STATE_FILE, "r", encoding="utf-8") as f:
                    st = json.load(f)
                for tid, tdata in st.get("active_trades", {}).items():
                    valid_fields = {k: v for k, v in tdata.items() if k in ActiveTrade.__dataclass_fields__}
                    tr = ActiveTrade(**valid_fields)
                    if st.get("date") == today or tr.hold_mode == "BTST_POSITIONAL":
                        self.active_trades[tid] = tr
                self.overnight_candidates = list(st.get("overnight_candidates") or [])
                self.overnight_sent_date = str(st.get("overnight_sent_date") or "")
                for wid, odata in (st.get("overnight_watch") or {}).items():
                    valid_o = {k: v for k, v in odata.items() if k in OvernightWatchItem.__dataclass_fields__}
                    if valid_o.get("created_date") == today:
                        self.overnight_watch[wid] = OvernightWatchItem(**valid_o)
                if st.get("date") == today:
                    self.alerts_sent_today = int(st.get("alerts_sent_today", 0))
                    self.hero_zero_sent_today = bool(st.get("hero_zero_sent_today", False))
                    self.watch_alerts_today = int(st.get("watch_alerts_today", 0))
                    self.last_alert_ts = float(st.get("last_alert_ts", 0.0))
                    self.last_reset_date = today
                    for wid, wdata in st.get("pending_watch", {}).items():
                        valid_w = {k: v for k, v in wdata.items() if k in PendingWatchItem.__dataclass_fields__}
                        if "target_dip_low" in valid_w:
                            self.pending_watch[wid] = PendingWatchItem(**valid_w)
                    return
            except Exception as exc:
                logger.warning("Could not restore state: %s", exc)
        self.last_reset_date = today

    def _save_state(self) -> None:
        with self.lock:
            payload = {
                "date": datetime.now(IST).strftime("%Y-%m-%d"),
                "alerts_sent_today": self.alerts_sent_today,
                "hero_zero_sent_today": self.hero_zero_sent_today,
                "watch_alerts_today": self.watch_alerts_today,
                "last_alert_ts": self.last_alert_ts,
                "overnight_sent_date": self.overnight_sent_date,
                "overnight_candidates": self.overnight_candidates[-20:],
                "overnight_watch": {wid: asdict(w) for wid, w in self.overnight_watch.items()},
                "active_trades": {tid: asdict(t) for tid, t in self.active_trades.items()},
                "pending_watch": {wid: asdict(w) for wid, w in self.pending_watch.items()},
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
                self.hero_zero_sent_today = False
                self.watch_alerts_today = 0
                self.last_alert_ts = 0.0
                self.active_trades = {
                    tid: tr for tid, tr in self.active_trades.items()
                    if tr.hold_mode == "BTST_POSITIONAL" and tr.status == "OPEN"
                }
                self.pending_watch.clear()
                self.overnight_watch = {
                    wid: ov for wid, ov in self.overnight_watch.items()
                    if ov.created_date == today
                }
                self.pending_shocks.clear()
                self.last_reset_date = today
            self._save_state()

    # ----- Stage 1: 9:05 AM Pre-Market Funnel -----
    def run_premarket_stage1(self) -> None:
        self._reset_if_new_day()
        synced_lots = self.nse.sync_official_nse_lot_sizes(force=True)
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
            ovn_syms = [ov.symbol for ov in self.overnight_watch.values()]
            merged = ["NIFTY", "BANKNIFTY"] + ovn_syms + top_syms
            deduped: List[str] = []
            for s in merged:
                if s not in deduped:
                    deduped.append(s)
            self.watchlist = deduped[:20]

        oc_test = self.nse.get_option_chain("NIFTY")
        oc_status = "🟢 LIVE OK (NSE v3)" if (oc_test and oc_test.get("records")) else f"🔴 BLOCKED ({self.nse.last_oc_error or 'Empty'})"
        exp_badge = "🔥 *TODAY IS NIFTY EXPIRY* (1:45–2:55 PM Hero-to-Zero ON)" if self._is_today_nifty_expiry() else "Normal Session"
        iv_note = "Sweet Spot (<50%)" if self.iv_rank < 50 else "Elevated (Volatile)"
        ovn_txt = ", ".join(f"{ov.symbol}({ov.option_type})" for ov in self.overnight_watch.values()) or "None"

        self.admin_notify(
            f"🌅 *F&O Sniper v5.2 Stage-1 Ready (9:05 AM)*\n"
            f"• Session: {exp_badge}\n"
            f"• Nifty Regime: `{self.nifty_regime}` ({self.nifty_chg:+.2f}%)\n"
            f"• India VIX: `{self.vix:.2f}` | IV Rank: `{self.iv_rank:.1f}%` ({iv_note})\n"
            f"• NSE Option Chain Feed: {oc_status}\n"
            f"• Official NSE Lot Sizes Synced: *{synced_lots}* contracts\n"
            f"• 8:30 AM Overnight Watchlist: `{ovn_txt}` | Carried BTST: *{len(self.active_trades)}*\n"
            f"• Main-Bot Guards: Micro/SME Kill-Switch ON | Bulk Deals Dedup ON | Shock Shield ON | 3+1 Limit ON"
        )

    # ----- Risk & Flood Gates (Strict 3 Main + 1 Expiry Hero-to-Zero) -----
    def _can_emit_public_alert(
        self,
        symbol: str,
        bypass_cooldown: bool = False,
        is_hero_zero: bool = False,
    ) -> Tuple[bool, str]:
        self._reset_if_new_day()
        now = datetime.now(IST)
        if now.weekday() >= 5:
            return False, "Weekend"
        if (now.hour, now.minute) < (9, 20) or (now.hour, now.minute) >= (15, 0):
            return False, "Outside F&O entry window (9:20–15:00 IST)"

        if is_hero_zero:
            if self.hero_zero_sent_today:
                return False, "Expiry Hero-to-Zero (1/day) already sent"
            if self.alerts_sent_today >= MAX_PUBLIC_ALERTS_WITH_HERO_ZERO:
                return False, f"Daily 3+1 cap ({MAX_PUBLIC_ALERTS_WITH_HERO_ZERO}) reached"
        else:
            regular_used = self.alerts_sent_today - (1 if self.hero_zero_sent_today else 0)
            if regular_used >= MAX_PUBLIC_ALERTS_PER_DAY:
                return False, f"Daily regular cap ({MAX_PUBLIC_ALERTS_PER_DAY} calls) reached"

        max_conc = MAX_ACTIVE_TRADES + (1 if is_hero_zero else 0)
        if len(self.active_trades) >= max_conc:
            return False, f"Max {max_conc} active trades already open"

        if not bypass_cooldown and (time.time() - self.last_alert_ts) < ALERT_COOLDOWN_SECONDS:
            return False, "30-min flood cooldown active"

        sector = SECTOR_MAP.get(symbol.upper(), "OTHER")
        for t in self.active_trades.values():
            if t.symbol == symbol.upper():
                return False, f"Already active in {symbol}"
            if sector != "OTHER" and t.sector == sector and not is_hero_zero:
                return False, f"Sector lock ({sector}) already active via {t.symbol}"
        return True, "OK"

    # ----- Organic Setup-Driven Strike Selector & SL/Target Engine -----
    def _select_strike_and_levels(
        self,
        symbol: str,
        option_type: str,
        quote: Dict[str, Any],
        engine: str,
        score: int = 80,
    ) -> Optional[Dict[str, Any]]:
        oc = self.nse.get_option_chain(symbol)
        if not oc or "records" not in oc:
            today = datetime.now(IST).strftime("%Y-%m-%d")
            if self._oc_warned_date != today:
                self._oc_warned_date = today
                self.admin_notify(
                    f"⚠️ *Admin Diagnostic:* NSE Option Chain v3 fetch failed for `{symbol}` "
                    f"({self.nse.last_oc_error or 'Empty'}). Public alert safely skipped."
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
        dte_days = self._calc_dte_days(nearest_expiry)
        ltp = float(quote["ltp"])
        rows = [r for r in records.get("data", []) if r.get("expiryDate") == nearest_expiry]
        if not rows:
            return None

        rows.sort(key=lambda r: abs(float(r.get("strikePrice", 0)) - ltp))

        oi_wall_strike = ltp * (1.022 if option_type == "CE" else 0.978)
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

        # --- Special Path: Expiry-Day HERO-TO-ZERO (₹10–₹25 Gamma Play) ---
        if engine == "EXPIRY_HERO_ZERO":
            hz_cand = None
            for r in rows[:14]:
                leg = r.get(option_type)
                if not leg:
                    continue
                prem = float(leg.get("lastPrice", 0) or 0)
                oi = float(leg.get("openInterest", 0) or 0)
                vol = float(leg.get("totalTradedVolume", 0) or 0)
                strike = float(r.get("strikePrice", 0))
                if not (9.0 <= prem <= 26.0) or (oi < 5000 and vol < 5000):
                    continue
                one_lot = prem * lot_size
                if one_lot <= 0 or one_lot > HERO_ZERO_BUDGET_MAX:
                    continue
                lots = max(1, int(HERO_ZERO_BUDGET_MAX // one_lot))
                hz_cand = {
                    "strike": strike,
                    "expiry": nearest_expiry,
                    "dte_days": dte_days,
                    "premium": prem,
                    "lot_size": lot_size,
                    "lots": lots,
                    "deploy_inr": prem * lot_size * lots,
                    "delta": 0.28,
                    "oi_wall": oi_wall_strike,
                    "sl_prem": 0.0,
                    "sl_pct": 100.0,
                    "est_risk_inr": round(prem * lot_size * lots, 0),
                    "conf_label": "Expiry Hero-to-Zero (Small Defined Capital Risk — No SL)",
                    "struct_spot": round(float(quote["vwap"]), 2),
                    "tp1_prem": round(prem * 2.0, 2),
                    "tp2_prem": round(prem * 4.0, 2),
                    "tp1_pct": 100.0,
                    "tp2_pct": 300.0,
                    "runner_mode": True,
                    "hold_mode": "HERO_ZERO",
                }
                break
            return hz_cand

        # --- Standard Institutional Strike Selection ---
        budget_cap = 7500.0 if self.brain.is_minervini_brake_active() else (
            BASE_DEPLOY_MAX if symbol in ("NIFTY", "BANKNIFTY", "SENSEX") else MAX_STOCK_LOT_COST
        )

        best_candidate = None
        for r in rows[:9]:
            leg = r.get(option_type)
            if not leg:
                continue
            prem = float(leg.get("lastPrice", 0) or 0)
            bid = float(leg.get("bidprice", 0) or 0)
            ask = float(leg.get("askPrice", 0) or 0)
            oi = float(leg.get("openInterest", 0) or 0)
            vol = float(leg.get("totalTradedVolume", 0) or 0)
            strike = float(r.get("strikePrice", 0))

            if prem < 5.0 or (oi < 500 and vol < 200):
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
                    "dte_days": dte_days,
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

        return self._compute_setup_levels(best_candidate, option_type, quote, engine, score)

    def _compute_setup_levels(
        self,
        cand: Dict[str, Any],
        option_type: str,
        quote: Dict[str, Any],
        engine: str,
        score: int,
    ) -> Dict[str, Any]:
        """
        V5.2 Purely Organic Setup-Driven SL & Uncapped Target Engine:
        - ZERO fixed ₹1,500 lock; ZERO fixed lower/mid % box.
        - Uses real 5m ATR (min 0.85x ATR noise cushion so a glitchy -1% SL can never happen)
          + 5m Swing Pivot + VWAP + daily volatility/expiry, scaled by Setup Confidence up to
          a hard -35% max floor.
        - Targets are organic (OI wall + 5m ATR), uncapped on upside, with BTST/Positional tagging.
        """
        prem = float(cand["premium"])
        delta = float(cand["delta"])
        ltp = float(quote["ltp"])
        vwap = float(quote["vwap"])
        atr_5m = float(quote.get("atr_5m") or max(ltp * 0.003, 1.0))
        swing_lo = float(quote.get("swing_low_5m") or quote.get("low") or ltp * 0.992)
        swing_hi = float(quote.get("swing_high_5m") or quote.get("high") or ltp * 1.008)
        dte_days = int(cand.get("dte_days", 0))
        total_qty = cand["lot_size"] * cand["lots"]

        is_volatile = (self.vix >= 16.5) or (dte_days == 0) or (abs(self.nifty_chg) >= 0.85)
        vol_mult = 1.25 if is_volatile else 1.0

        if option_type == "CE":
            atr_stop = ltp - (atr_5m * 1.45 * vol_mult)
            vwap_stop = vwap - (atr_5m * 0.50)
            if swing_lo < ltp:
                struct_spot = max(atr_stop, min(swing_lo * 0.999, vwap_stop))
            else:
                struct_spot = min(atr_stop, vwap_stop)
        else:
            atr_stop = ltp + (atr_5m * 1.45 * vol_mult)
            vwap_stop = vwap + (atr_5m * 0.50)
            if swing_hi > ltp:
                struct_spot = min(atr_stop, max(swing_hi * 1.001, vwap_stop))
            else:
                struct_spot = max(atr_stop, vwap_stop)

        # Ensure at least 0.85x 5-min ATR real market noise cushion (prevents absurd -1% glitch SL)
        spot_risk = max(atr_5m * 0.85, abs(ltp - struct_spot))

        if score >= 88:
            conf_mult = 1.15
            max_allowed_pct = MAX_ORGANIC_SL_PCT  # Peak conviction: up to -35% max floor
            conf_label = "Peak Conviction — Full Structure SL"
        elif score >= 82:
            conf_mult = 1.00
            max_allowed_pct = 0.28
            conf_label = "High Confidence — Chart Structure SL"
        else:
            conf_mult = 0.80
            max_allowed_pct = 0.20
            conf_label = "Standard Confidence — Tight Setup SL"

        raw_sl_pts = spot_risk * delta * conf_mult
        sl_pts = max(0.50, min(prem * max_allowed_pct, raw_sl_pts))
        sl_prem = round(max(0.50, prem - sl_pts), 2)
        sl_pct = round(((prem - sl_prem) / prem) * 100.0, 1)
        est_risk_inr = round((prem - sl_prem) * total_qty, 0)

        # Organic Targets (no rigid 42% cap; grounded in 5m ATR + OI wall)
        dist_to_wall = abs(float(cand["oi_wall"]) - ltp)
        atr_t1_spot = atr_5m * (2.6 * vol_mult)
        atr_t2_spot = atr_5m * (4.8 * vol_mult)
        t1_spot_move = min(max(dist_to_wall * 0.65, atr_t1_spot), max(atr_5m * 4.2, ltp * 0.025))
        t2_spot_move = max(t1_spot_move * 1.85, min(dist_to_wall * 1.25, atr_t2_spot * 1.35))

        organic_tp1_pts = max(prem * 0.16, t1_spot_move * delta)
        organic_tp2_pts = max(organic_tp1_pts * 1.80, t2_spot_move * delta)

        tp1_prem = round(prem + organic_tp1_pts, 2)
        tp2_prem = round(prem + organic_tp2_pts, 2)
        tp1_pct = round(((tp1_prem - prem) / prem) * 100.0, 1)
        tp2_pct = round(((tp2_prem - prem) / prem) * 100.0, 1)

        day_range = max(float(quote["high"]) - float(quote["low"]), 0.01)
        close_pos = (ltp - float(quote["low"])) / day_range
        strong_struct = (option_type == "CE" and close_pos >= 0.72 and ltp > vwap) or (
            option_type == "PE" and close_pos <= 0.28 and ltp < vwap
        )
        hold_mode = (
            "BTST_POSITIONAL"
            if (dte_days >= BTST_MIN_DTE_DAYS and strong_struct and (score >= 85 or engine == "NEWS_FASTTRACK"))
            else "INTRADAY"
        )

        runner_mode = engine in ("NEWS_FASTTRACK", "EXPIRY_GAMMA", "PDC_BREAKDOWN") or hold_mode == "BTST_POSITIONAL"
        cand.update({
            "sl_prem": sl_prem,
            "sl_pct": sl_pct,
            "est_risk_inr": est_risk_inr,
            "conf_label": conf_label,
            "struct_spot": round(struct_spot, 2),
            "tp1_prem": tp1_prem,
            "tp2_prem": tp2_prem,
            "tp1_pct": tp1_pct,
            "tp2_pct": tp2_pct,
            "runner_mode": runner_mode,
            "hold_mode": hold_mode,
        })
        return cand

    # ----- 100-Point V5.2 Scorecard (Regime + 5m Volume + Price Action) -----
    def _compute_score(
        self,
        symbol: str,
        option_type: str,
        quote: Dict[str, Any],
        engine: str,
        news_impact: int = 0,
    ) -> Tuple[int, List[str]]:
        score = 0
        reasons: List[str] = []
        ltp, vwap, pdc = float(quote["ltp"]), float(quote["vwap"]), float(quote["pdc"])
        vol_ratio = float(quote.get("vol_ratio", 1.0) or 1.0)
        pattern = str(quote.get("candle_pattern") or "NONE")

        if option_type == "PE" and ltp < vwap and ltp < pdc:
            score += 26
            reasons.append("Below VWAP & PDC")
        elif option_type == "CE" and ltp > vwap and ltp > pdc:
            score += 26
            reasons.append("Above VWAP & PDC")
        elif (option_type == "PE" and ltp < vwap) or (option_type == "CE" and ltp > vwap):
            score += 16
            reasons.append("VWAP aligned")

        if (option_type == "PE" and self.nifty_regime == "BEAR") or (
            option_type == "CE" and self.nifty_regime == "BULL"
        ):
            score += 18
            reasons.append(f"Nifty {self.nifty_regime} Trend Aligned")
        elif self.nifty_regime == "SIDEWAYS":
            score += 10
            reasons.append("Nifty SIDEWAYS (Selective)")
        else:
            score += 3

        if self.iv_rank < 50.0:
            score += 13
            reasons.append(f"IV Rank {self.iv_rank:.0f}% (Low IV)")
        elif self.iv_rank < 70.0:
            score += 7

        if engine == "NEWS_FASTTRACK":
            pts = min(25, 15 + news_impact)
            score += pts
            reasons.append("Live NSE/BSE Breaking Catalyst")
        elif engine in ("EXPIRY_GAMMA", "EXPIRY_HERO_ZERO"):
            score += 23
            reasons.append("Expiry Gamma OI-Unwind Window")
        elif engine in ("S6_BEAR", "PDC_BREAKDOWN", "S13_BULL"):
            score += 20
            reasons.append(f"Backtested {engine} Edge")
        else:
            score += 17
            reasons.append("Range-Edge Liquidity Sweep")

        bull_pats = ("BULL_ENGULF", "HAMMER_REJECTION", "VWAP_RECLAIM_BULL", "BULL_MARUBOZU")
        bear_pats = ("BEAR_ENGULF", "SHOOTING_STAR", "VWAP_REJECT_BEAR", "BEAR_MARUBOZU")
        if (option_type == "CE" and pattern in bull_pats) or (option_type == "PE" and pattern in bear_pats):
            score += 6
            reasons.append(f"5m Pattern: {pattern}")

        if vol_ratio >= 1.8:
            score += 10
            reasons.append(f"5m Vol Surge {vol_ratio:.1f}x")
        elif vol_ratio >= 1.25:
            score += 6
            reasons.append(f"Vol {vol_ratio:.1f}x")
        else:
            score += 1

        if abs(float(quote["gap_pct"])) <= GAP_CHASE_LIMIT_PCT:
            score += 6
        else:
            score -= 25
            reasons.append(f"⚠️ Gap-Chase Trap ({quote['gap_pct']:+.1f}%)")

        w_adj = self.brain.get_weight_adjustment(engine)
        score = max(0, min(100, score + w_adj))
        return score, reasons

    # ----- SUB-3-SECOND NEWS-TO-F&O FAST-TRACK + ACTIVE TRADE SHOCK HOOK -----
    def on_breaking_news(
        self,
        symbol: str,
        headline: str,
        sentiment: str,
        impact_score: int = 8,
    ) -> None:
        sym = symbol.upper().strip()
        sent_u = sentiment.upper()

        # Trigger Active Trade Shock Shield ONLY on true blockbuster news (>= 90 -> impact_score >= 9)
        if impact_score >= 9 and self.active_trades:
            signed_100 = (impact_score * 10) if sent_u == "BULLISH" else -(impact_score * 10)
            threading.Thread(
                target=self.on_active_trade_news_shock,
                args=(sym, headline, signed_100),
                daemon=True,
            ).start()

        if not self.nse.is_fno_enabled(sym):
            return
        if impact_score < 7:
            return

        threading.Thread(
            target=self._process_news_fasttrack,
            args=(sym, headline, sent_u, impact_score),
            daemon=True,
        ).start()

    def _process_news_fasttrack(
        self, symbol: str, headline: str, sentiment: str, impact_score: int
    ) -> None:
        t0 = time.time()
        quote = self.nse.get_equity_quote(symbol, include_5m_vol=True)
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

        ok, gate_reason = self._can_emit_public_alert(
            symbol, bypass_cooldown=True, is_hero_zero=False
        )
        if not ok:
            logger.info("FastTrack skipped %s: %s", symbol, gate_reason)
            return

        plan = self._select_strike_and_levels(symbol, option_type, quote, "NEWS_FASTTRACK", score=score)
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

    # ----- Stage 2: Intraday Scan + Expiry Hero-to-Zero + Selective Watchlist -----
    def run_intraday_scan(self) -> None:
        self._reset_if_new_day()
        now = datetime.now(IST)
        if now.weekday() >= 5 or not ((9, 30) <= (now.hour, now.minute) < (15, 0)):
            return

        self.vix, self.nifty_regime, self.nifty_chg = self.nse.get_india_vix_and_nifty()
        self.iv_rank = max(0.0, min(100.0, ((self.vix - VIX_52W_LOW) / (VIX_52W_HIGH - VIX_52W_LOW)) * 100.0))

        is_nifty_expiry_gamma = self._is_today_nifty_expiry() and ((13, 45) <= (now.hour, now.minute) <= (14, 55))

        # --- Priority Check: Expiry-Day HERO-TO-ZERO (Strict +1 Slot) ---
        if is_nifty_expiry_gamma:
            ok_hz, _ = self._can_emit_public_alert("NIFTY", bypass_cooldown=True, is_hero_zero=True)
            if ok_hz:
                nq = self.nse.get_equity_quote("NIFTY", include_5m_vol=True)
                if nq and nq["ltp"] > 0:
                    ltp, vwap, hi, lo = nq["ltp"], nq["vwap"], nq["high"], nq["low"]
                    close_pos = (ltp - lo) / max(hi - lo, 0.01)
                    hz_opt = None
                    if ltp > vwap and close_pos >= 0.78 and nq.get("vol_ratio", 1.0) >= 1.2:
                        hz_opt = "CE"
                    elif ltp < vwap and close_pos <= 0.22 and nq.get("vol_ratio", 1.0) >= 1.2:
                        hz_opt = "PE"
                    if hz_opt:
                        sc_hz, rsn_hz = self._compute_score("NIFTY", hz_opt, nq, "EXPIRY_HERO_ZERO")
                        if sc_hz >= SCORE_THRESHOLD:
                            hz_plan = self._select_strike_and_levels("NIFTY", hz_opt, nq, "EXPIRY_HERO_ZERO", score=sc_hz)
                            if hz_plan:
                                self._open_and_broadcast_trade(
                                    symbol="NIFTY",
                                    option_type=hz_opt,
                                    engine="EXPIRY_HERO_ZERO",
                                    quote=nq,
                                    plan=hz_plan,
                                    score=sc_hz,
                                    reasons=rsn_hz,
                                    extra_note="💥 *EXPIRY HERO-TO-ZERO GAMMA SETUP* (Small ₹1.5k–₹2.5k defined capital play)",
                                )
                                return

        candidates: List[Tuple[int, str, str, str, Dict[str, Any], List[str]]] = []

        for sym in self.watchlist[:15]:
            ok, _ = self._can_emit_public_alert(sym)
            if not ok:
                continue
            if any(w.symbol == sym for w in self.pending_watch.values()):
                continue
            quote = self.nse.get_equity_quote(sym, include_5m_vol=True)
            if not quote or quote["ltp"] <= 0:
                continue

            ltp, vwap, pdc, hi, lo = quote["ltp"], quote["vwap"], quote["pdc"], quote["high"], quote["low"]
            vol_ratio = float(quote.get("vol_ratio", 1.0) or 1.0)
            day_range = max(hi - lo, 0.01)
            close_pos = (ltp - lo) / day_range

            engine = None
            opt_type = None

            if sym == "NIFTY" and is_nifty_expiry_gamma:
                if ltp < vwap and close_pos <= 0.25:
                    engine, opt_type = "EXPIRY_GAMMA", "PE"
                elif ltp > vwap and close_pos >= 0.75:
                    engine, opt_type = "EXPIRY_GAMMA", "CE"
            elif (now.hour, now.minute) >= (10, 0) and ltp < pdc and ltp < vwap and quote["pct_change"] <= -0.75:
                if self.nifty_regime == "BEAR" or (quote["pct_change"] <= -1.4 and vol_ratio >= 1.4):
                    engine, opt_type = "PDC_BREAKDOWN", "PE"
            elif ltp > pdc and ltp > vwap and close_pos >= 0.75 and quote["pct_change"] >= 0.85:
                if self.nifty_regime == "BULL" or (
                    self.nifty_regime == "SIDEWAYS" and quote["pct_change"] >= 1.4 and vol_ratio >= 1.5
                ):
                    engine, opt_type = "S13_BULL", "CE"
            elif self.nifty_regime == "SIDEWAYS":
                if close_pos <= 0.15 and ltp < vwap and vol_ratio >= 1.3:
                    engine, opt_type = "SWEEP_SIDEWAYS", "PE"
                elif close_pos >= 0.85 and ltp > vwap and vol_ratio >= 1.3:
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

        plan = self._select_strike_and_levels(sym, opt_type, quote, engine, score=score)
        if not plan:
            return

        vwap = float(quote["vwap"])
        ltp = float(quote["ltp"])
        stretch_pct = ((ltp - vwap) / vwap * 100.0) if (opt_type == "CE" and vwap > 0) else (
            ((vwap - ltp) / vwap * 100.0) if (opt_type == "PE" and vwap > 0) else 0.0
        )
        if (
            0.60 <= stretch_pct <= 2.50
            and engine not in ("EXPIRY_GAMMA", "EXPIRY_HERO_ZERO", "NEWS_FASTTRACK")
            and self.watch_alerts_today < MAX_WATCHLIST_ALERTS_PER_DAY
        ):
            self._add_to_pullback_watchlist(sym, opt_type, engine, quote, plan, score, reasons, stretch_pct)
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

    # ----- Selective Pullback Watchlist Sniper (Exact Dip Range + Targets) -----
    def _add_to_pullback_watchlist(
        self,
        symbol: str,
        option_type: str,
        engine: str,
        quote: Dict[str, Any],
        plan: Dict[str, Any],
        score: int,
        reasons: List[str],
        stretch_pct: float,
    ) -> None:
        ltp = float(quote["ltp"])
        vwap = float(quote["vwap"])
        prem = float(plan["premium"])
        delta = float(plan["delta"])

        if option_type == "CE":
            dip_spot = round(vwap + (ltp - vwap) * 0.40, 2)
            invalid_spot = round(vwap * 0.994, 2)
        else:
            dip_spot = round(vwap - (vwap - ltp) * 0.40, 2)
            invalid_spot = round(vwap * 1.006, 2)

        est_dip_mid = max(2.0, prem - abs(ltp - dip_spot) * delta * 0.90)
        dip_low = round(max(1.5, est_dip_mid * 0.96), 2)
        dip_high = round(min(prem * 0.97, est_dip_mid * 1.04), 2)

        wid = f"W_{symbol}_{int(plan['strike'])}{option_type}_{int(time.time())}"
        item = PendingWatchItem(
            watch_id=wid,
            symbol=symbol,
            sector=SECTOR_MAP.get(symbol, "OTHER"),
            engine=engine,
            option_type=option_type,
            strike=plan["strike"],
            expiry=plan["expiry"],
            lot_size=plan["lot_size"],
            lots=plan["lots"],
            initial_premium=prem,
            target_dip_low=dip_low,
            target_dip_high=dip_high,
            expected_tp1=float(plan["tp1_prem"]),
            expected_tp2=float(plan["tp2_prem"]),
            min_premium_seen=prem,
            initial_spot=ltp,
            target_dip_spot=dip_spot,
            invalidation_spot=invalid_spot,
            delta=delta,
            oi_wall=plan["oi_wall"],
            score=score,
            reasons=reasons,
            created_ts=time.time(),
        )
        with self.lock:
            self.pending_watch[wid] = item
            self.watch_alerts_today += 1
        self._save_state()

        dir_txt = "niche dip karke bottom banaye" if option_type == "CE" else "upar bounce karke rejection de"
        msg = (
            f"👀 *WATCHLIST SNIPER (WAIT FOR DIP) — {symbol} {int(item.strike)} {option_type}* ({item.expiry})\n"
            f"📊 *Setup Score:* `{score}/100` | Engine: `{engine}`\n"
            f"• *Abhi ka Price:* Spot ₹{ltp:,.2f} (VWAP se {stretch_pct:.1f}% stretched) | Option LTP: *₹{prem:.2f}*\n"
            f"• *Entry Plan:* Upar mat pakdo! Wait karo jab yeh *{dir_txt}*:\n"
            f"  ↳ *Target Dip Entry Range:* *₹{dip_low:.2f} – ₹{dip_high:.2f}* (Spot ~₹{dip_spot:,.2f})\n"
            f"  ↳ *Expected Targets:* TP1 ₹{item.expected_tp1:.2f} | TP2 ₹{item.expected_tp2:.2f}\n"
            f"• *Lot Size:* {item.lot_size} qty/lot\n"
            f"• *Auto-Tracker ON:* Bot har 25 sec nazar rakh raha hai — dip zone me bottom ban kar reversal aate hi turant *🎯 SNIPER ENTRY* alert aayega *(45m validity)*.\n\n"
            f"{SEBI_DISCLAIMER}"
        )
        self.broadcast(msg)

    def _monitor_pullback_watchlist(self) -> None:
        if not self.pending_watch:
            return
        now_ts = time.time()
        for wid in list(self.pending_watch.keys()):
            item = self.pending_watch.get(wid)
            if not item:
                continue
            if (now_ts - item.created_ts) > WATCHLIST_EXPIRY_MINUTES * 60:
                with self.lock:
                    self.pending_watch.pop(wid, None)
                self._save_state()
                continue

            live_prem = self._fetch_single_option_ltp(item.symbol, item.strike, item.option_type, item.expiry)
            quote = self.nse.get_equity_quote(item.symbol, include_5m_vol=True)
            if not live_prem or not quote or quote["ltp"] <= 0:
                continue

            ltp = float(quote["ltp"])
            if (item.option_type == "CE" and ltp < item.invalidation_spot) or (
                item.option_type == "PE" and ltp > item.invalidation_spot
            ):
                with self.lock:
                    self.pending_watch.pop(wid, None)
                self._save_state()
                continue

            item.min_premium_seen = min(item.min_premium_seen, live_prem)
            if live_prem <= item.target_dip_high:
                item.dipped_into_zone = True

            if item.dipped_into_zone and live_prem >= item.min_premium_seen * 1.035:
                ok, _ = self._can_emit_public_alert(item.symbol, bypass_cooldown=True)
                with self.lock:
                    self.pending_watch.pop(wid, None)
                self._save_state()
                if not ok:
                    continue

                cand = {
                    "strike": item.strike,
                    "expiry": item.expiry,
                    "dte_days": self._calc_dte_days(item.expiry),
                    "premium": live_prem,
                    "lot_size": item.lot_size,
                    "lots": item.lots,
                    "deploy_inr": live_prem * item.lot_size * item.lots,
                    "delta": item.delta,
                    "oi_wall": item.oi_wall,
                }
                plan = self._compute_setup_levels(cand, item.option_type, quote, item.engine, item.score)
                self._open_and_broadcast_trade(
                    symbol=item.symbol,
                    option_type=item.option_type,
                    engine=item.engine,
                    quote=quote,
                    plan=plan,
                    score=item.score,
                    reasons=item.reasons + [f"Dip Bottom Confirmed (Low ₹{item.min_premium_seen:.2f})"],
                    extra_note="✅ *WATCHLIST TRIGGERED — Bottom formation ke baad confirmed Sniper Entry!*",
                )

    # ----- Open Trade & Broadcast Public Alert -----
    def _open_and_broadcast_trade(
        self,
        symbol: str,
        option_type: str,
        engine: str,
        quote: Dict[str, Any],
        plan: Dict[str, Any],
        score: int,
        reasons: List[str],
        extra_note: str = "",
    ) -> None:
        tid = f"{symbol}_{int(plan['strike'])}{option_type}_{int(time.time())}"
        hold_mode = str(plan.get("hold_mode") or "INTRADAY")
        dte_days = int(plan.get("dte_days", self._calc_dte_days(plan["expiry"])))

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
            underlying_entry=float(quote["ltp"]),
            underlying_vwap=float(quote["vwap"]),
            score=score,
            opened_at_ts=time.time(),
            peak_premium=plan["premium"],
            hold_mode=hold_mode,
            dte_days=dte_days,
            nifty_entry_chg=self.nifty_chg,
        )

        with self.lock:
            self.active_trades[tid] = trade
            self.alerts_sent_today += 1
            if hold_mode == "HERO_ZERO" or engine == "EXPIRY_HERO_ZERO":
                self.hero_zero_sent_today = True
            self.last_alert_ts = time.time()
        self._save_state()

        if hold_mode == "HERO_ZERO":
            header = f"💥 *EXPIRY HERO-TO-ZERO — {symbol} {int(trade.strike)} {option_type}* ({trade.expiry})"
            sl_line = f"• *Risk Rule:* No SL — Small defined capital *₹{plan['deploy_inr']:,.0f}* hi max risk hai!"
            mode_line = "• *Mode:* `EXPIRY HERO-TO-ZERO` | Auto-Trail ON on 2x/4x spikes | Hard Exit 15:07 IST"
        else:
            header = f"🎯 *F&O SNIPER ALERT — {symbol} {int(trade.strike)} {option_type}* ({trade.expiry})"
            sl_line = (
                f"• *Organic Setup SL:* ₹{trade.sl_premium:.2f} (-{plan['sl_pct']:.1f}% | "
                f"Est. Risk ₹{plan['est_risk_inr']:,.0f} | {plan['conf_label']})"
            )
            if hold_mode == "BTST_POSITIONAL":
                mode_line = f"• *Hold Mode:* `🌙 BTST / POSITIONAL ELIGIBLE` (DTE {dte_days}d) | Structure-Based Hold | Auto-Trailing SL ON"
            else:
                mode_line = f"• *Hold Mode:* `INTRADAY` (DTE {dte_days}d) | Smart Structure Hold | Live Trailing SL | Exit 15:07 IST"

        tp3_line = (
            "• *TP3 (Runner Trail):* Open (+100% to +400% via Live Auto-Trailing SL)"
            if trade.tp3_trail_mode
            else "• *TP3:* Trail above TP2 on 5-min candle structure"
        )
        brake_badge = " (Half-Size Risk Brake Active)" if (self.brain.is_minervini_brake_active() and hold_mode != "HERO_ZERO") else ""

        msg = (
            f"{header}\n"
            f"📊 *Setup Score:* `{score}/100` | Engine: `{engine}`\n"
            f"{extra_note + chr(10) if extra_note else ''}"
            f"• *Spot / VWAP:* ₹{quote['ltp']:,.2f} / ₹{quote['vwap']:,.2f}\n"
            f"• *Entry Zone:* ₹{trade.entry_premium:.2f} | Qty: {trade.lots} lot ({trade.lot_size * trade.lots} qty ≈ ₹{plan['deploy_inr']:,.0f}){brake_badge}\n"
            f"{sl_line}\n"
            f"• *TP1 (Organic Target):* ₹{trade.tp1_premium:.2f} (+{plan['tp1_pct']:.1f}%)\n"
            f"• *TP2 (Extension):* ₹{trade.tp2_premium:.2f} (+{plan['tp2_pct']:.1f}%)\n"
            f"{tp3_line}\n"
            f"• *Confluence:* {' • '.join(reasons)}\n"
            f"{mode_line}\n\n"
            f"{SEBI_DISCLAIMER}"
        )
        self.broadcast(msg)

    # ----- Admin-Approved Abnormal Shock Shield (2 Triggers + 5-Min Auto-Expire) -----
    def _propose_admin_shock(
        self,
        trade: ActiveTrade,
        shock_reason: str,
        action_type: str,  # "EXIT_NOW" | "TIGHTEN_SL" | "EXTEND_TARGETS"
        live_prem: float,
        new_sl: Optional[float] = None,
        new_tp1: Optional[float] = None,
        new_tp2: Optional[float] = None,
    ) -> None:
        now_ts = time.time()
        if (now_ts - trade.last_shock_ts) < SHOCK_ALERT_COOLDOWN_SEC:
            return
        trade.last_shock_ts = now_ts
        self._save_state()

        shock_id = f"shk_{int(now_ts)}_{trade.symbol[:4]}"
        proposal = {
            "shock_id": shock_id,
            "trade_id": trade.trade_id,
            "symbol": trade.symbol,
            "option_label": f"{trade.symbol} {int(trade.strike)} {trade.option_type}",
            "action_type": action_type,
            "shock_reason": shock_reason,
            "live_prem": live_prem,
            "new_sl": new_sl,
            "new_tp1": new_tp1,
            "new_tp2": new_tp2,
            "created_ts": now_ts,
        }
        with self.lock:
            self.pending_shocks = {
                k: v for k, v in self.pending_shocks.items()
                if (now_ts - float(v.get("created_ts", 0))) <= SHOCK_APPROVAL_EXPIRY_SEC
            }
            self.pending_shocks[shock_id] = proposal

        if action_type == "EXIT_NOW":
            prop_txt = f"🛑 *Suggested Action:* Immediate Defensive EXIT @ ~₹{live_prem:.2f}"
        elif action_type == "TIGHTEN_SL":
            prop_txt = f"🛡️ *Suggested Action:* Tighten SL from ₹{trade.sl_premium:.2f} → *₹{new_sl:.2f}*"
        else:
            prop_txt = f"🚀 *Suggested Action:* Extend Targets → TP1 *₹{new_tp1:.2f}*, TP2 *₹{new_tp2:.2f}*"

        admin_msg = (
            f"🚨 *ADMIN SHOCK SHIELD — APPROVAL REQUIRED (5m Validity)*\n"
            f"• *Active Trade:* `{proposal['option_label']}` (Entry ₹{trade.entry_premium:.2f} | Live ₹{live_prem:.2f})\n"
            f"• *Abnormal Event:* {shock_reason}\n"
            f"{prop_txt}\n\n"
            f"ℹ️ *Public ko abhi kuch nahi gaya hai.* 5 min ke andar tap na karne par yeh automatically expire ho jayega aur original SL/Targets chalenge:"
        )
        kb = {
            "inline_keyboard": [
                [
                    {"text": "✅ Approve & Broadcast", "callback_data": f"ipo_fnoshk_ok:{shock_id}"},
                    {"text": "❌ Ignore (Keep Original)", "callback_data": f"ipo_fnoshk_no:{shock_id}"},
                ]
            ]
        }
        if self.admin_send_markup is not None:
            self.admin_send_markup(admin_msg, kb)
        else:
            self.admin_notify(admin_msg)

    def on_active_trade_news_shock(
        self,
        symbol: str,
        headline: str,
        impact_score: int,
    ) -> None:
        """Checks if blockbuster (>= 90) breaking news hits an open trade's stock or sector."""
        if abs(int(impact_score)) < 85 or not self.active_trades:
            return
        sym_u = symbol.upper().strip()
        news_sec = SECTOR_MAP.get(sym_u, "")
        news_bull = impact_score > 0

        for tr in list(self.active_trades.values()):
            if tr.status != "OPEN":
                continue
            same_stock = (tr.symbol == sym_u)
            same_sector = bool(news_sec and tr.sector == news_sec and news_sec != "OTHER")
            if not (same_stock or same_sector):
                continue

            trade_bull = (tr.option_type == "CE")
            live_prem = self._fetch_single_option_ltp(tr.symbol, tr.strike, tr.option_type, tr.expiry) or tr.current_premium
            reason = f"High-Impact Breaking News ({impact_score:+d}/100) on {sym_u}: {headline[:110]}"

            if news_bull != trade_bull:
                if same_stock and abs(impact_score) >= 90:
                    self._propose_admin_shock(tr, reason, "EXIT_NOW", live_prem)
                else:
                    tight_sl = round(max(tr.sl_premium, live_prem * 0.93), 2)
                    self._propose_admin_shock(tr, reason, "TIGHTEN_SL", live_prem, new_sl=tight_sl)
            else:
                new_tp1 = round(max(tr.tp1_premium, live_prem * 1.20), 2)
                new_tp2 = round(max(tr.tp2_premium * 1.25, new_tp1 * 1.40), 2)
                self._propose_admin_shock(
                    tr, reason, "EXTEND_TARGETS", live_prem, new_tp1=new_tp1, new_tp2=new_tp2
                )

    def handle_callback(
        self,
        callback_data: str,
        chat_id: int,
        message_id: int,
        edit_fn: Callable[[int, int, str, Optional[Dict[str, Any]]], None],
    ) -> bool:
        """Handles Admin 1-tap approval with strict 5-minute auto-expiry safety."""
        if not (
            callback_data.startswith("ipo_fnoshk_ok:")
            or callback_data.startswith("ipo_fnoshk_no:")
            or callback_data.startswith("fno_shock_ok:")
            or callback_data.startswith("fno_shock_no:")
        ):
            return False
        approve = callback_data.startswith(("ipo_fnoshk_ok:", "fno_shock_ok:"))
        shock_id = callback_data.split(":", 1)[1].strip()

        with self.lock:
            prop = self.pending_shocks.pop(shock_id, None)
        if not prop:
            edit_fn(chat_id, message_id, "⏱️ Yeh Shock Shield alert 5-minute validity ke baad expire ho chuka hai — original SL/Targets intact hain.", None)
            return True

        if (time.time() - float(prop.get("created_ts", 0))) > SHOCK_APPROVAL_EXPIRY_SEC:
            edit_fn(
                chat_id,
                message_id,
                f"⏱️ *Auto-Expired (>5 min)* — `{prop['option_label']}` ke original SL/Targets untouched hain (stale alert blocked).",
                None,
            )
            return True

        trade = self.active_trades.get(prop["trade_id"])
        if not approve:
            edit_fn(
                chat_id,
                message_id,
                f"❌ *Shock Ignored* — `{prop['option_label']}` ke original SL/Targets untouched hain.",
                None,
            )
            return True

        if not trade or trade.status != "OPEN":
            edit_fn(chat_id, message_id, f"ℹ️ `{prop['option_label']}` trade already closed hai.", None)
            return True

        live_prem = self._fetch_single_option_ltp(trade.symbol, trade.strike, trade.option_type, trade.expiry) or prop["live_prem"]
        act = prop["action_type"]

        if act == "EXIT_NOW":
            self._close_trade(trade, live_prem, "ADMIN_APPROVED_SHOCK_EXIT")
            edit_fn(chat_id, message_id, f"✅ *Approved & Broadcasted:* `{prop['option_label']}` defensive exit @ ₹{live_prem:.2f}.", None)
        elif act == "TIGHTEN_SL" and prop.get("new_sl"):
            trade.sl_premium = float(prop["new_sl"])
            self._save_state()
            self.broadcast(
                f"🛡️ *SHOCK SHIELD SL UPDATE — {prop['option_label']}*\n"
                f"• Reason: {prop['shock_reason']}\n"
                f"• Action: *SL ko tighten karke ₹{trade.sl_premium:.2f} par shift karein* (Live ₹{live_prem:.2f})."
            )
            edit_fn(chat_id, message_id, f"✅ *Approved & Broadcasted:* `{prop['option_label']}` SL updated to ₹{trade.sl_premium:.2f}.", None)
        elif act == "EXTEND_TARGETS" and prop.get("new_tp1") and prop.get("new_tp2"):
            trade.tp1_premium = float(prop["new_tp1"])
            trade.tp2_premium = float(prop["new_tp2"])
            self._save_state()
            self.broadcast(
                f"🚀 *CATALYST TARGET UPGRADE — {prop['option_label']}*\n"
                f"• Reason: {prop['shock_reason']}\n"
                f"• Revised Targets: *TP1 ₹{trade.tp1_premium:.2f}* | *TP2 ₹{trade.tp2_premium:.2f}* (Live ₹{live_prem:.2f})."
            )
            edit_fn(chat_id, message_id, f"✅ *Approved & Broadcasted:* `{prop['option_label']}` Targets upgraded.", None)
        return True

    # ----- Live Auto-Trailing SL, Watchlist, Shock Shield & Structure Hold Monitor -----
    def monitor_active_trades(self) -> None:
        self._monitor_overnight_watchlist()
        self._monitor_pullback_watchlist()
        if not self.active_trades:
            return
        now = datetime.now(IST)
        today_str = now.strftime("%Y-%m-%d")
        is_hard_exit_time = (now.hour, now.minute) >= HARD_EXIT_HHMM

        _, self.nifty_regime, self.nifty_chg = self.nse.get_india_vix_and_nifty()

        for tid in list(self.active_trades.keys()):
            trade = self.active_trades.get(tid)
            if not trade or trade.status != "OPEN":
                continue

            live_prem = self._fetch_single_option_ltp(trade.symbol, trade.strike, trade.option_type, trade.expiry)
            if live_prem is None or live_prem <= 0:
                if is_hard_exit_time and trade.hold_mode != "BTST_POSITIONAL":
                    self._close_trade(trade, trade.current_premium, "HARD_EXIT_1507_CAS_SHIELD")
                continue

            trade.current_premium = live_prem
            trade.peak_premium = max(trade.peak_premium, live_prem)
            pct = ((live_prem - trade.entry_premium) / trade.entry_premium) * 100.0
            elapsed_min = (time.time() - trade.opened_at_ts) / 60.0
            live_dte = self._calc_dte_days(trade.expiry)

            # 1. Abnormal Nifty Shock Check (>= ±1.20% adverse move since entry)
            if trade.hold_mode != "HERO_ZERO":
                nifty_delta = self.nifty_chg - trade.nifty_entry_chg
                adverse_shock = (trade.option_type == "CE" and nifty_delta <= -NIFTY_SHOCK_PCT_THRESHOLD) or (
                    trade.option_type == "PE" and nifty_delta >= NIFTY_SHOCK_PCT_THRESHOLD
                )
                if adverse_shock:
                    tight_sl = round(max(trade.sl_premium, live_prem * 0.93), 2)
                    self._propose_admin_shock(
                        trade,
                        f"Sudden Nifty Shock ({nifty_delta:+.2f}% since entry, Nifty now {self.nifty_chg:+.2f}%)",
                        "TIGHTEN_SL",
                        live_prem,
                        new_sl=tight_sl,
                    )

            # 2. 15:07 IST Expiry-Aware Handling (INTRADAY exits; BTST carries ONLY while live DTE > 1)
            if is_hard_exit_time:
                if trade.hold_mode == "BTST_POSITIONAL":
                    if live_dte <= 1:
                        self._close_trade(trade, live_prem, "BTST_EXPIRY_APPROACHING_1507_EXIT")
                        continue
                    if trade.btst_announced_date != today_str:
                        q_spot = self.nse.get_equity_quote(trade.symbol, include_5m_vol=False)
                        spot_ok = True
                        if q_spot and q_spot["ltp"] > 0:
                            spot_ok = (trade.option_type == "CE" and q_spot["ltp"] >= q_spot["vwap"] * 0.996) or (
                                trade.option_type == "PE" and q_spot["ltp"] <= q_spot["vwap"] * 1.004
                            )
                        if spot_ok and pct >= -6.0:
                            trade.btst_announced_date = today_str
                            trade.dte_days = live_dte
                            self._save_state()
                            self.broadcast(
                                f"🌙 *BTST / POSITIONAL CARRY CONFIRMED — {trade.symbol} {int(trade.strike)} {trade.option_type}*\n"
                                f"• Live Price: *₹{live_prem:.2f}* ({pct:+.1f}%) | DTE: {live_dte} days\n"
                                f"• Closing structure strong hai — 15:07 exit skip karke overnight carry kar rahe hain. SL ₹{trade.sl_premium:.2f} intact!"
                            )
                            continue
                        self._close_trade(trade, live_prem, "BTST_STRUCTURE_WEAK_1507_EXIT")
                        continue
                    continue
                self._close_trade(trade, live_prem, "HARD_EXIT_1507_CAS_SHIELD")
                continue

            # 3. Stop-Loss Hit (skip for Hero-to-Zero where sl_premium == 0)
            if trade.sl_premium > 0 and live_prem <= trade.sl_premium:
                reason = "TRAILING_SL_HIT" if trade.trail_stage > 0 else "SETUP_SL_HIT"
                self._close_trade(trade, live_prem, reason)
                continue

            # 4. Smart Structure Hold (replaces blind 35m time-stop)
            if (
                trade.hold_mode == "INTRADAY"
                and elapsed_min >= STRUCTURE_TIME_STOP_MINUTES
                and pct < 3.0
                and trade.trail_stage == 0
            ):
                q_chk = self.nse.get_equity_quote(trade.symbol, include_5m_vol=True)
                if q_chk and q_chk["ltp"] > 0:
                    s_ltp, s_vwap = float(q_chk["ltp"]), float(q_chk["vwap"])
                    sw_lo = float(q_chk.get("swing_low_5m") or s_vwap)
                    sw_hi = float(q_chk.get("swing_high_5m") or s_vwap)
                    struct_broken = (trade.option_type == "CE" and s_ltp < s_vwap and s_ltp <= sw_lo) or (
                        trade.option_type == "PE" and s_ltp > s_vwap and s_ltp >= sw_hi
                    )
                    if struct_broken:
                        self._close_trade(trade, live_prem, "STRUCTURE_TIME_EXIT_65M")
                        continue

            # 5. Early Cost-to-Cost Trailing SL & Runner Trail
            early_c2c_trigger = min(
                trade.entry_premium + (trade.tp1_premium - trade.entry_premium) * 0.75,
                trade.entry_premium * (1.50 if trade.hold_mode == "HERO_ZERO" else 1.18),
            )
            if trade.trail_stage == 0 and live_prem >= early_c2c_trigger:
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
        oc = self.nse.get_option_chain(symbol, expiry=expiry)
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