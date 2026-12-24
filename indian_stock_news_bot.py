"""
DeepX Stock News v2.0 — Clean, Ultra-Fast Indian Stock Market AI Bot
====================================================================
Engineered for 24/7 operation on 256MB RAM (Python 3.11):
- 5-Second Parallel NSE/BSE Exchange Radar (Direct JSON + Official RSS + Persistent Cookie Session)
- 35-Second Media, RBI, PIB & Global Cycle (Strict 5-Min Freshness Gate for Instant Alerts)
- Crystal-Clear Performance Separation: Daily Picks | 4 PM Report | Yesterday | Weekly (Day-by-Day) | Monthly Timeline
- Self-Learning AI Catalyst Brain (Auto-learns at 4:05 PM IST from Target Hits, SL Hits & Daily 10-20% Circuit Gainers)
- Clean 6-Button Main Menu + 6 Live Institutional Scanners + Universal Stock/Company Deep Research & Charts

Requirements:
    pip install google-genai feedparser requests pydantic pypdf
"""

from __future__ import annotations

import argparse
import calendar
import difflib
import hashlib
import html
import io
import json
import logging
import os
import re
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Literal
from urllib.parse import quote_plus

import feedparser
import requests
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_API_KEYS = [
    k.strip() for k in (os.getenv("GEMINI_API_KEYS", "") or f"{GEMINI_API_KEY},{os.getenv('GEMINI_API_KEY_2', '')}").split(",") if k.strip()
]
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_CHAT_IDS = [
    cid.strip()
    for cid in os.getenv("TELEGRAM_CHAT_ID", "").split(",")
    if cid.strip()
]

GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
FALLBACK_MODEL = os.getenv("FALLBACK_MODEL", "gemini-3.8-flash")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "35"))
FAST_EXCHANGE_POLL_SECONDS = int(os.getenv("FAST_EXCHANGE_POLL_SECONDS", "5"))
MEDIA_POLL_SECONDS = int(os.getenv("MEDIA_POLL_SECONDS", "30"))
DEFAULT_FLASH_SCORE = int(os.getenv("FLASH_ALERT_ABS_SCORE", "75"))
INSTANT_MAX_AGE_SECONDS = 300  # Strict 5-minute freshness gate for instant flash alerts
NEWSPAPER_MIN_ABS_SCORE = int(os.getenv("DIGEST_MIN_ABS_SCORE", "25"))
COMMODITY_SHOCK_PCT = float(os.getenv("COMMODITY_SHOCK_PCT", "3.0"))
FILTER_ROUTINE_NOISE = os.getenv("FILTER_ROUTINE_NOISE", "true").lower() == "true"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "15"))
COMPANY_COOLDOWN_HOURS = int(os.getenv("COMPANY_COOLDOWN_HOURS", "24"))
DB_PATH = os.getenv("BOT_DB_PATH", "seen_news.db")

IST = timezone(timedelta(hours=5, minutes=30))

MARKET_HOLIDAYS = {
    "2026-01-26", "2026-03-03", "2026-03-26", "2026-03-31", "2026-04-03",
    "2026-04-14", "2026-05-01", "2026-05-27", "2026-06-26", "2026-09-14",
    "2026-10-02", "2026-10-20", "2026-11-10", "2026-11-24", "2026-12-25",
    "2027-01-26", "2027-03-22", "2027-03-29", "2027-04-14", "2027-05-01",
    "2027-08-15", "2027-10-02", "2027-12-25",
}


def is_market_open_day(dt_ist: datetime) -> bool:
    if dt_ist.weekday() >= 5:
        return False
    return dt_ist.strftime("%Y-%m-%d") not in MARKET_HOLIDAYS


FEEDS: list[dict[str, str]] = [
    {"name": "NSE Announcements", "url": "https://nsearchives.nseindia.com/content/RSS/Online_announcements.xml", "kind": "news"},
    {"name": "NSE Financial Results", "url": "https://nsearchives.nseindia.com/content/RSS/Financial_Results.xml", "kind": "news"},
    {"name": "BSE Corporate Announcements", "url": "https://www.bseindia.com/data/xml/announcements.xml", "kind": "news"},
    {"name": "BSE Corporate Actions", "url": "https://www.bseindia.com/data/XML/CorpActionFeed.aspx", "kind": "event"},
    {"name": "BSE Financial Results", "url": "https://www.bseindia.com/Data/XML/FinancialResultsFeed.aspx", "kind": "news"},
    {"name": "BSE Upcoming Board Meetings", "url": "https://beta.bseindia.com/Data/XML/BoardMeetingsFeed.xml", "kind": "event"},
    {"name": "BSE Insider & Promoter Deals", "url": "https://www.bseindia.com/data/XML/InsiderTradingFeed.aspx", "kind": "insider"},
    {"name": "Govt of India (PIB) Policy", "url": "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=1", "kind": "policy"},
    {"name": "RBI Press Releases", "url": "https://rbi.org.in/pressreleases_rss.xml", "kind": "policy"},
    {"name": "Moneycontrol Stocks (Live)", "url": "https://news.google.com/rss/search?q=site:moneycontrol.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Zee Business (Live)", "url": "https://news.google.com/rss/search?q=site:zeebiz.com+stock+OR+market+OR+company+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "CNBC-TV18 Markets (Live)", "url": "https://news.google.com/rss/search?q=site:cnbctv18.com+market+OR+stock+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Business Standard Markets", "url": "https://news.google.com/rss/search?q=site:business-standard.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Economic Times Stocks", "url": "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms", "kind": "news"},
    {"name": "NDTV Profit Markets (Live)", "url": "https://news.google.com/rss/search?q=site:ndtvprofit.com+stocks+OR+order+OR+results+OR+USFDA+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "Financial Express Markets", "url": "https://www.financialexpress.com/market/feed/", "kind": "news"},
    {"name": "ET Auto & EV Policy", "url": "https://auto.economictimes.indiatimes.com/rss/topstories", "kind": "policy"},
    {"name": "CNBC-TV18 Markets (Live)", "url": "https://news.google.com/rss/search?q=site:cnbctv18.com+market+OR+stocks+OR+order+OR+USFDA+OR+RBI+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "news"},
    {"name": "PTI / India Business Flash", "url": "https://news.google.com/rss/search?q=(NSE+OR+BSE+OR+RBI+OR+SEBI+OR+Cabinet+OR+tender)+India+stocks+when:6h&hl=en-IN&gl=IN&ceid=IN:en", "kind": "policy"},
    {"name": "Global Markets & Fed", "url": "https://news.google.com/rss/search?q=(Fed+OR+tariff+OR+OPEC+OR+crude+OR+USFDA+OR+MSCI)+stock+market+when:1d&hl=en-IN&gl=IN&ceid=IN:en", "kind": "policy"},
    {"name": "CNBC Awaaz / Hindi Market", "url": "https://news.google.com/rss/search?q=site:hindi.moneycontrol.com+OR+site:zeebiz.com/hindi+share+market+when:1d&hl=hi&gl=IN&ceid=IN:hi", "kind": "news"},
]

ROUTINE_NOISE_KEYWORDS = (
    "loss of share certificate", "duplicate share certificate", "newspaper publication",
    "newspaper advertisement", "closure of trading window", "trading window",
    "certificate under regulation 74(5)", "reconciliation of share capital",
    "statement of investor complaints", "corporate governance report",
    "intimation of schedule of analyst", "transcript of earnings call",
    "audio recording", "postal ballot", "scrutinizer", "voting results",
    "re-lodgement", "physical shares", "special window", "dematerialisation",
    "change in senior management", "analyst meet", "investor meet",
    "esop", "allotment of equity shares under", "credit rating reaffirmed",
    "reaffirmed", "intimation of board meeting", "clarification on price movement",
    "clarification on volume", "outcome of agm", "notice of agm", "notice of egm",
    # Media fluff / listicles that burn Gemini quota without hard company catalysts
    "stocks to watch", "buzzing stocks", "top gainers", "top losers",
    "share price today", "market live", "sensex today", "nifty today",
    "opening bell", "closing bell", "morning scan", "mid-day",
    "should you buy", "buy or sell", "expert view", "technical picks",
    "do you own", "ytd gains", "already rallied", "multibagger",
    "in last 2 sessions", "in 2 sessions", "in 3 sessions", "shares jump",
    "shares surge", "stock zooms", "why is ", "all you need to know",
)

HIGH_IMPACT_KEYWORDS = (
    "order", "contract", "award", "loa", "epc", "acquisition", "merger", "demerger",
    "buyback", "bonus", "split", "quarterly results", "financial results",
    "net profit", "ebitda", "turnaround", "debt free", "debt-free",
    "qip", "preferential", "rights issue", "joint venture", "capex",
    "commercial production", "commissioning", "usfda", "form 483", "eir",
    "import alert", "sebi", "rbi", "penalty", "raid", "default", "insolvency",
    "nclt", "cirp", "downgrade", "upgrade", "cfo", "auditor", "pledge",
    "promoter", "bulk deal", "block deal", "stake", "msci", "ftse",
    "anti-dumping", "pli", "tariff",
)

POLICY_RELEVANCE_KEYWORDS = (
    "pli", "tariff", "customs", "anti-dumping", "rbi", "sebi", "repo",
    "cabinet", "fed", "rate cut", "rate hike", "opec", "crude", "usfda",
)

GLOBAL_TICKERS = [
    ("Nifty 50", "^NSEI"), ("Sensex", "^BSESN"), ("India VIX", "^INDIAVIX"),
    ("S&P 500 (US)", "^GSPC"), ("Nasdaq (US)", "^IXIC"), ("Nikkei 225", "^N225"),
    ("US 10Y Yield", "^TNX"), ("Brent Crude ($)", "BZ=F"), ("Gold ($)", "GC=F"),
    ("USD/INR", "INR=X"),
]

COMMODITY_WATCH = [
    {"symbol": "BZ=F", "name": "Brent Crude Oil", "up_companies": "ONGC, Oil India (+) | Asian Paints, IndiGo, BPCL, HPCL (-)", "down_companies": "Asian Paints, Pidilite, IndiGo, MRF (+) | ONGC, Oil India (-)"},
    {"symbol": "HG=F", "name": "Copper", "up_companies": "Hindalco, Vedanta, Hindustan Copper (+) | Polycab, KEI, Havells (-)", "down_companies": "Polycab, KEI, Havells (+) | Hindalco, Hindustan Copper (-)"},
    {"symbol": "NG=F", "name": "Natural Gas", "up_companies": "ONGC, GAIL (+) | IGL, MGL, Gujarat Gas (-)", "down_companies": "IGL, MGL, Gujarat Gas (+) | ONGC, GAIL (-)"},
]

CONTRARIAN_UNIVERSE = [
    ("Tata Power", "TATAPOWER", "Large Cap"),
    ("Trent", "TRENT", "Large Cap"),
    ("BEL", "BEL", "Large Cap"),
    ("HAL", "HAL", "Large Cap"),
    ("SBI", "SBIN", "Large Cap"),
    ("ICICI Bank", "ICICIBANK", "Large Cap"),
    ("Larsen & Toubro", "LT", "Large Cap"),
    ("Sun Pharma", "SUNPHARMA", "Large Cap"),
    ("Polycab India", "POLYCAB", "Mid Cap"),
    ("KPIT Technologies", "KPITTECH", "Mid Cap"),
    ("Persistent Systems", "PERSISTENT", "Mid Cap"),
    ("Dixon Technologies", "DIXON", "Mid Cap"),
    ("Cummins India", "CUMMINSIND", "Mid Cap"),
    ("Mazagon Dock", "MAZDOCK", "Mid Cap"),
    ("Suzlon Energy", "SUZLON", "Mid Cap"),
    ("Cochin Shipyard", "COCHINSHIP", "Mid Cap"),
    ("Kaynes Technology", "KAYNES", "Small Cap"),
    ("Apar Industries", "APARINDS", "Small Cap"),
    ("Data Patterns", "DATAPATTNS", "Small Cap"),
    ("Action Construction", "ACE", "Small Cap"),
    ("Tejas Networks", "TEJASNET", "Small Cap"),
    ("Netweb Technologies", "NETWEB", "Small Cap"),
    ("Praj Industries", "PRAJIND", "Small Cap"),
    ("Zen Technologies", "ZENTEC", "Small Cap"),
]

MARKET_FACTS = [
    "📈 <b>Compounding Magic:</b> Nifty 50 ne 1995 ke ~1,000 level se ab tak ~12-13% CAGR return diya hai — patience hamesha panic ko harata hai.",
    "🛡️ <b>Stop-Loss Golden Rule:</b> Agar koi stock 50% gir jaye, toh wapas breakeven aane ke liye use +100% badhna padta hai. Chhota SL capital bachata hai.",
    "🏦 <b>Institutional Footprints:</b> Asli breakout wahi tikta hai jahan price ke saath volume kam se kam 1.5x–2x ho — warna fakeout risk zyada hota hai.",
    "📊 <b>Risk-Reward Secret:</b> Sirf 50% accuracy ke saath bhi agar aapka Risk:Reward 1:2 hai, toh aap lambe samay me consistently profitable rahenge.",
    "💎 <b>Promoter Skin-in-the-Game:</b> Jab promoter open market se apna stake badhata hai aur pledging 0% ho, toh yeh sabse strong insider confidence signal hota hai.",
    "⚡ <b>Earnings Drive Price:</b> Short-term me market voting machine hai (news/hype), par 1–3 saal me weighing machine hai (sirf EPS & cashflow growth chalti hai).",
]

COMMON_GROUP_PREFIXES = {
    "tata", "adani", "reliance", "bajaj", "birla", "aditya", "mahindra",
    "hdfc", "icici", "sbi", "kotak", "axis", "hero", "larsen", "jsw",
    "jindal", "godrej", "hinduja", "sun", "india", "indian", "bharat",
    "national", "state", "bank", "new", "shri", "sri",
}

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("deepx_stock_bot")

DB_LOCK = threading.RLock()
_CACHE_LOCK = threading.Lock()
_QUOTE_CACHE: dict[str, tuple[float, dict]] = {}
_FUND_CACHE: dict[str, tuple[float, dict]] = {}
# Lightweight requests.Session() to save ~40MB RAM on 256MB hosts (cloud IPs hit NSE 403 regardless of TLS)
_NSE_SESSION = requests.Session()
_NSE_USING_CFFI = False
_NSE_COOKIE_TS = 0.0
_NSE_LOCK = threading.Lock()


def _nse_warm_cookies(force: bool = False) -> None:
    global _NSE_COOKIE_TS
    now = time.time()
    if not force and (now - _NSE_COOKIE_TS) < 180:
        return
    with _NSE_LOCK:
        if not force and (time.time() - _NSE_COOKIE_TS) < 180:
            return
        try:
            _NSE_SESSION.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=7)
            _NSE_COOKIE_TS = time.time()
        except Exception:
            pass
_GEMINI_LOCK = threading.Lock()
_DEDUP_LOCK = threading.Lock()
_GEMINI_COOLDOWN_UNTIL = 0.0
_GEMINI_KEY_IDX = 0


# ---------------------------------------------------------------------------
# Structured AI Schemas
# ---------------------------------------------------------------------------

class NewsAnalysis(BaseModel):
    item_index: int
    headline_title: str
    company_name: str
    ticker_or_code: str
    market_cap: Literal["Large Cap", "Mid Cap", "Small Cap", "Micro / SME", "Macro / Sector"]
    category: Literal[
        "Promoter / FII-DII", "Order / Contract", "Results / Turnaround",
        "Govt / Global Policy", "Governance Red Flag", "Rating / USFDA / Index",
        "Upcoming Event", "Corporate Action / Other",
    ]
    impact_score: int = Field(ge=-100, le=100)
    sentiment: Literal["Positive", "Negative", "Neutral"]
    is_red_flag: bool
    is_upcoming_event: bool
    is_sector_wide: bool
    impacted_companies: str
    affected_sectors: str
    is_sme_or_circuit_risk: bool
    event_date: str
    event_type: str
    summary_hinglish: str


class BatchAnalysisResponse(BaseModel):
    results: list[NewsAnalysis]


class MarketOutlookResponse(BaseModel):
    market_bias: Literal["Bullish", "Cautiously Bullish", "Sideways / Volatile", "Cautiously Bearish", "Bearish"]
    nifty_estimate_hinglish: str
    sectors_in_focus: str


class StockEntry(BaseModel):
    official_name: str
    symbol: str


class UserQueryIntent(BaseModel):
    intent_type: Literal[
        "add_watchlist", "set_watchlist_only", "remove_from_watchlist",
        "show_watchlist", "clear_watchlist", "update_settings",
        "reset_to_normal", "price_lookup", "market_prediction",
        "top_stock_picks", "ask_news_query", "buy_sell_query", "unrelated_chat",
    ]
    stocks: list[StockEntry]
    set_digest_enabled: int
    set_cap_filter: Literal["unchanged", "all", "large", "mid", "small"]
    set_min_score: int
    set_instant_mode: Literal["unchanged", "smart", "all"]
    matching_row_ids: list[int]
    answer_hinglish: str


def score_to_horizon_label(score: int) -> str:
    if score >= 75:
        return "1–2 Days me Tezi (Immediate Bullish)"
    if score >= 50:
        return "1 Month ke andar Tezi (Short-Term Bullish)"
    if score >= 25:
        return "1–2 Months me Tezi (Medium-Term Bullish)"
    if score >= 1:
        return "Long Term me Gain (Long-Term Bullish)"
    if score <= -75:
        return "1–2 Days me Giravat (Immediate Bearish)"
    if score <= -50:
        return "1 Month ke andar Giravat (Short-Term Bearish)"
    if score <= -25:
        return "1–2 Months me Giravat (Medium-Term Bearish)"
    if score <= -1:
        return "Long Term me Giravat (Long-Term Bearish)"
    return "Neutral / No Major Impact"


def fmt_short_date(yyyy_mm_dd: str) -> str:
    if not yyyy_mm_dd:
        return "-"
    try:
        return datetime.strptime(yyyy_mm_dd[:10], "%Y-%m-%d").strftime("%d %b")
    except Exception:
        return yyyy_mm_dd[:10]


# ---------------------------------------------------------------------------
# SQLite Store (100% Backwards-Compatible + Upgraded Performance Columns)
# ---------------------------------------------------------------------------

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute("CREATE TABLE IF NOT EXISTS seen_items (item_hash TEXT PRIMARY KEY, source TEXT, title TEXT, score INTEGER, created_at INTEGER)")
    conn.execute("CREATE TABLE IF NOT EXISTS company_cooldown (company_key TEXT PRIMARY KEY, last_alert_at INTEGER)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS digest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_name TEXT, ticker TEXT, market_cap TEXT, category TEXT,
            score INTEGER, event_type TEXT, summary_hinglish TEXT,
            link TEXT, headline_title TEXT, published_ist TEXT, created_at INTEGER
        )
        """
    )
    existing_dq = {r[1] for r in conn.execute("PRAGMA table_info(digest_queue)").fetchall()}
    for cname, cdef in (
        ("market_cap", "TEXT DEFAULT 'Mid Cap'"),
        ("category", "TEXT DEFAULT 'Corporate Action / Other'"),
        ("headline_title", "TEXT DEFAULT ''"),
        ("published_ist", "TEXT DEFAULT ''"),
    ):
        if cname not in existing_dq:
            conn.execute(f"ALTER TABLE digest_queue ADD COLUMN {cname} {cdef}")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS upcoming_events (
            event_key TEXT PRIMARY KEY, company_name TEXT, event_type TEXT,
            event_date TEXT, score INTEGER, summary_hinglish TEXT, created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS subscribers (
            chat_id TEXT PRIMARY KEY, username TEXT, first_name TEXT, subscribed_at INTEGER,
            instant_mode TEXT DEFAULT 'smart', min_instant_score INTEGER DEFAULT 75,
            instant_cap TEXT DEFAULT 'all', watchlist TEXT DEFAULT '',
            watchlist_only INTEGER DEFAULT 0, digest_enabled INTEGER DEFAULT 1
        )
        """
    )
    existing_sub = {r[1] for r in conn.execute("PRAGMA table_info(subscribers)").fetchall()}
    for cname, cdef in (
        ("instant_mode", "TEXT DEFAULT 'smart'"),
        ("min_instant_score", "INTEGER DEFAULT 75"),
        ("instant_cap", "TEXT DEFAULT 'all'"),
        ("watchlist", "TEXT DEFAULT ''"),
        ("watchlist_only", "INTEGER DEFAULT 0"),
        ("digest_enabled", "INTEGER DEFAULT 1"),
        ("only_top_picks", "INTEGER DEFAULT 0"),
    ):
        if cname not in existing_sub:
            conn.execute(f"ALTER TABLE subscribers ADD COLUMN {cname} {cdef}")

    conn.execute("UPDATE subscribers SET min_instant_score = 75 WHERE instant_mode = 'smart' AND min_instant_score IN (65, 73, 80, 85)")

    conn.execute("CREATE TABLE IF NOT EXISTS blocked_users (chat_id TEXT PRIMARY KEY, blocked_at INTEGER)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS stock_picks_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pick_date TEXT,
            horizon_type TEXT,
            company_name TEXT,
            symbol TEXT,
            market_cap TEXT,
            entry_price REAL,
            target_price REAL,
            sl_price REAL,
            timeframe_label TEXT,
            impact_score INTEGER,
            reason TEXT,
            status TEXT DEFAULT 'OPEN',
            last_price REAL DEFAULT 0,
            pct_change REAL DEFAULT 0,
            day_high_pct REAL DEFAULT 0,
            peak_price REAL DEFAULT 0,
            peak_pct REAL DEFAULT 0,
            peak_date TEXT DEFAULT '',
            hit_date TEXT DEFAULT '',
            days_to_hit INTEGER DEFAULT -1,
            category TEXT DEFAULT 'Order / Contract',
            learned_scored INTEGER DEFAULT 0,
            created_at INTEGER
        )
        """
    )
    ph_cols = {r[1] for r in conn.execute("PRAGMA table_info(stock_picks_history)").fetchall()}
    for cname, cdef in (
        ("day_high_pct", "REAL DEFAULT 0"),
        ("peak_price", "REAL DEFAULT 0"),
        ("peak_pct", "REAL DEFAULT 0"),
        ("peak_date", "TEXT DEFAULT ''"),
        ("hit_date", "TEXT DEFAULT ''"),
        ("days_to_hit", "INTEGER DEFAULT -1"),
        ("category", "TEXT DEFAULT 'Order / Contract'"),
        ("learned_scored", "INTEGER DEFAULT 0"),
        ("postmortem_done", "INTEGER DEFAULT 0"),
        ("hours_to_hit", "REAL DEFAULT -1"),
        ("win_analyzed", "INTEGER DEFAULT 0"),
    ):
        if cname not in ph_cols:
            conn.execute(f"ALTER TABLE stock_picks_history ADD COLUMN {cname} {cdef}")

    conn.execute("CREATE TABLE IF NOT EXISTS user_pick_receipts (chat_id TEXT, pick_date TEXT, PRIMARY KEY (chat_id, pick_date))")
    conn.execute("CREATE TABLE IF NOT EXISTS bot_state (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_fno_picks (
            pick_date TEXT PRIMARY KEY,
            symbol TEXT,
            strike REAL,
            opt_type TEXT,
            expiry TEXT,
            lot_size INTEGER,
            spot_entry REAL,
            entry_premium REAL,
            lot_cost REAL,
            sl_premium REAL,
            t1_premium REAL,
            t2_premium REAL,
            reason TEXT,
            status TEXT DEFAULT 'OPEN',
            last_premium REAL DEFAULT 0,
            max_high_premium REAL DEFAULT 0,
            max_high_pct REAL DEFAULT 0,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS fno_calls_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            call_date TEXT,
            source_type TEXT,
            symbol TEXT,
            strike REAL,
            opt_type TEXT,
            expiry TEXT,
            lot_size INTEGER,
            spot_entry REAL,
            entry_premium REAL,
            sl_premium REAL,
            t1_premium REAL,
            t2_premium REAL,
            pattern TEXT,
            reason TEXT,
            is_estimated INTEGER DEFAULT 0,
            gate_status TEXT DEFAULT 'LIVE_SENT',
            status TEXT DEFAULT 'OPEN',
            close_premium REAL DEFAULT 0,
            max_high_premium REAL DEFAULT 0,
            pnl_pct REAL DEFAULT 0,
            max_high_pct REAL DEFAULT 0,
            pnl_inr REAL DEFAULT 0,
            lesson TEXT DEFAULT '',
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bulk_deal_alerts (
            deal_key TEXT PRIMARY KEY,
            trade_date TEXT,
            symbol TEXT,
            buy_sell TEXT,
            value_cr REAL,
            score INTEGER,
            client_name TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS brain_postmortem_lessons (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT,
            symbol TEXT,
            company_name TEXT,
            outcome TEXT,
            category TEXT,
            pct_change REAL,
            nifty_pct REAL,
            rsi_at_check REAL,
            avoid_rule TEXT,
            lesson_summary TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS price_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id TEXT, symbol TEXT, target_price REAL,
            direction TEXT, triggered INTEGER DEFAULT 0, created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS catalyst_learning_weights (
            category TEXT PRIMARY KEY,
            wins INTEGER DEFAULT 0, losses INTEGER DEFAULT 0,
            circuit_hits INTEGER DEFAULT 0, weight REAL DEFAULT 1.0,
            last_updated INTEGER DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS brain_winning_lessons (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT,
            symbol TEXT,
            company_name TEXT,
            category TEXT,
            pct_change REAL,
            days_to_hit INTEGER DEFAULT -1,
            hours_to_hit REAL DEFAULT -1,
            nifty_pct REAL,
            rsi_at_check REAL,
            vol_ratio REAL,
            ret_5d REAL,
            win_pattern TEXT,
            lesson_summary TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sector_theme_signals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT,
            theme_name TEXT,
            direction TEXT DEFAULT 'BULLISH',
            stock_count INTEGER DEFAULT 0,
            avg_move_pct REAL DEFAULT 0,
            sample_stocks TEXT,
            catalyst_summary TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS circuit_gainer_lessons (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT, symbol TEXT, company_name TEXT,
            pct_gain REAL, cap_bucket TEXT, catalyst_category TEXT,
            reason_summary TEXT, created_at INTEGER,
            direction TEXT DEFAULT 'UP',
            move_tier TEXT DEFAULT '10%',
            theme_tag TEXT DEFAULT ''
        )
        """
    )
    cg_cols = {r[1] for r in conn.execute("PRAGMA table_info(circuit_gainer_lessons)").fetchall()}
    for cname, cdef in (
        ("direction", "TEXT DEFAULT 'UP'"),
        ("move_tier", "TEXT DEFAULT '10%'"),
        ("theme_tag", "TEXT DEFAULT ''"),
    ):
        if cname not in cg_cols:
            conn.execute(f"ALTER TABLE circuit_gainer_lessons ADD COLUMN {cname} {cdef}")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sent_event_fingerprints (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            stock_key TEXT, company_stem TEXT DEFAULT '', topic TEXT DEFAULT '',
            category TEXT, headline_norm TEXT, created_at INTEGER
        )
        """
    )
    sef_cols = {r[1] for r in conn.execute("PRAGMA table_info(sent_event_fingerprints)").fetchall()}
    for cname, cdef in (("company_stem", "TEXT DEFAULT ''"), ("topic", "TEXT DEFAULT ''")):
        if cname not in sef_cols:
            conn.execute(f"ALTER TABLE sent_event_fingerprints ADD COLUMN {cname} {cdef}")

    now = int(time.time())
    for admin_id in ADMIN_CHAT_IDS:
        conn.execute(
            """
            INSERT OR IGNORE INTO subscribers
            (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled)
            VALUES (?, 'admin', 'Owner', ?, 'smart', ?, 'all', '', 0, 1)
            """,
            (admin_id, now, DEFAULT_FLASH_SCORE),
        )

    for cat, w, l, ch, wt in (
        ("Order / Contract", 18, 7, 9, 1.25),
        ("Results / Turnaround", 17, 7, 10, 1.24),
        ("Promoter / FII-DII", 16, 8, 8, 1.20),
        ("Rating / USFDA / Index", 14, 7, 6, 1.15),
        ("Govt / Global Policy", 12, 8, 5, 1.08),
        ("Corporate Action / Other", 10, 9, 3, 0.94),
        ("Upcoming Event", 8, 9, 2, 0.88),
    ):
        conn.execute(
            "INSERT OR IGNORE INTO catalyst_learning_weights (category, wins, losses, circuit_hits, weight, last_updated) VALUES (?, ?, ?, ?, ?, ?)",
            (cat, w, l, ch, wt, now),
        )

    conn.commit()
    return conn


def get_state(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    with DB_LOCK:
        row = conn.execute("SELECT value FROM bot_state WHERE key = ?", (key,)).fetchone()
    return row[0] if row else default


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    with DB_LOCK:
        conn.execute("INSERT OR REPLACE INTO bot_state (key, value) VALUES (?, ?)", (key, value))
        conn.commit()


def is_blocked_user(conn: sqlite3.Connection, chat_id: str) -> bool:
    with DB_LOCK:
        row = conn.execute("SELECT 1 FROM blocked_users WHERE chat_id = ?", (str(chat_id),)).fetchone()
    return row is not None


def add_subscriber(conn: sqlite3.Connection, chat_id: str, username: str = "", first_name: str = "") -> bool:
    cid = str(chat_id)
    with DB_LOCK:
        conn.execute("DELETE FROM blocked_users WHERE chat_id = ?", (cid,))
        existing = conn.execute("SELECT 1 FROM subscribers WHERE chat_id = ?", (cid,)).fetchone()
        if existing:
            conn.execute("UPDATE subscribers SET username = ?, first_name = ? WHERE chat_id = ?", (username, first_name, cid))
            conn.commit()
            return False
        conn.execute(
            """
            INSERT INTO subscribers
            (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled)
            VALUES (?, ?, ?, ?, 'smart', ?, 'all', '', 0, 1)
            """,
            (cid, username, first_name, int(time.time()), DEFAULT_FLASH_SCORE),
        )
        conn.commit()
        return True


def remove_subscriber(conn: sqlite3.Connection, chat_id: str) -> None:
    with DB_LOCK:
        conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (str(chat_id),))
        conn.commit()


def update_subscriber_prefs(conn: sqlite3.Connection, chat_id: str, **kwargs) -> None:
    allowed = {"instant_mode", "min_instant_score", "instant_cap", "watchlist", "watchlist_only", "digest_enabled", "only_top_picks"}
    fields = {k: v for k, v in kwargs.items() if k in allowed}
    if not fields:
        return
    cols = ", ".join(f"{k} = ?" for k in fields)
    vals = list(fields.values()) + [str(chat_id)]
    with DB_LOCK:
        conn.execute(f"UPDATE subscribers SET {cols} WHERE chat_id = ?", vals)
        conn.commit()


def _row_to_pref(row) -> dict:
    return {
        "chat_id": str(row[0]),
        "instant_mode": row[1] or "smart",
        "min_instant_score": int(row[2] if row[2] is not None else DEFAULT_FLASH_SCORE),
        "instant_cap": (row[3] or "all").lower(),
        "watchlist": row[4] or "",
        "watchlist_only": int(row[5] or 0),
        "digest_enabled": int(row[6] if row[6] is not None else 1),
        "only_top_picks": int(row[7] or 0),
    }


def get_all_subscriber_prefs(conn: sqlite3.Connection) -> list[dict]:
    with DB_LOCK:
        rows = conn.execute(
            "SELECT chat_id, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled, COALESCE(only_top_picks, 0) FROM subscribers"
        ).fetchall()
    return [_row_to_pref(r) for r in rows]


def get_subscriber_pref(conn: sqlite3.Connection, chat_id: str) -> dict:
    with DB_LOCK:
        row = conn.execute(
            "SELECT chat_id, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only, digest_enabled, COALESCE(only_top_picks, 0) FROM subscribers WHERE chat_id = ?",
            (str(chat_id),),
        ).fetchone()
    if row:
        return _row_to_pref(row)
    return {
        "chat_id": str(chat_id), "instant_mode": "smart", "min_instant_score": DEFAULT_FLASH_SCORE,
        "instant_cap": "all", "watchlist": "", "watchlist_only": 0, "digest_enabled": 1, "only_top_picks": 0,
    }


def make_item_hash(source: str, title: str, link: str) -> str:
    raw = f"{source.strip().lower()}|{title.strip().lower()}|{link.strip()}"
    return hashlib.sha256(raw.encode("utf-8", errors="ignore")).hexdigest()


def is_seen(conn: sqlite3.Connection, item_hash: str) -> bool:
    with DB_LOCK:
        row = conn.execute("SELECT 1 FROM seen_items WHERE item_hash = ?", (item_hash,)).fetchone()
    return row is not None


def mark_seen(conn: sqlite3.Connection, item_hash: str, source: str, title: str, score: int) -> None:
    with DB_LOCK:
        conn.execute(
            "INSERT OR IGNORE INTO seen_items (item_hash, source, title, score, created_at) VALUES (?, ?, ?, ?, ?)",
            (item_hash, source, title[:300], score, int(time.time())),
        )
        conn.commit()


def _company_stem(company_name: str) -> str:
    c = re.sub(r"\([^)]*\)", " ", (company_name or "").lower())
    c = re.sub(r"\b(company|co|limited|ltd|india|industries|corp|corporation|pvt|private|enterprises|projects|infra|solutions|technologies|systems|llp|inc|the)\b", " ", c)
    return re.sub(r"[^a-z0-9]", "", c)[:18] or "unknown"


def normalize_stock_key(company_name: str, ticker: str) -> str:
    t = re.sub(r"[^A-Z0-9]", "", (ticker or "").upper())
    if t and not t.isdigit() and t not in ("NA", "NONE", "N", "MACRO", "SECTOR"):
        return t
    return _company_stem(company_name).upper()


def _extract_event_topic(text: str, category: str) -> str:
    t = (text or "").lower()
    if any(k in t for k in ("promoter", "stake", "shareholding", "open market", "acquires", "acquired", "disposal", "29(1)", "29(2)", "sast", "insider")):
        return "stake_insider"
    if any(k in t for k in ("order", "contract", "award", "loa", "epc", "project")):
        return "order_win"
    if any(k in t for k in ("q1", "q2", "q3", "q4", "quarterly", "net profit", "ebitda", "revenue", "results")):
        return "results"
    if any(k in t for k in ("usfda", "form 483", "eir", "import alert")):
        return "usfda"
    if any(k in t for k in ("buyback", "bonus", "split", "dividend")):
        return "corp_action"
    if any(k in t for k in ("fraud", "resignation", "auditor", "cfo", "nclt", "default", "sebi", "raid", "pledge")):
        return "red_flag"
    if any(k in t for k in ("rating", "crisil", "icra", "care", "upgrade", "downgrade")):
        return "rating"
    return (category or "other").lower()


def is_duplicate_stock_event(
    conn: sqlite3.Connection,
    stock_key: str,
    category: str,
    headline: str,
    company_name: str = "",
    summary: str = "",
) -> bool:
    """Ironclad 24h cross-source deduplicator: blocks same news from 2nd/3rd source regardless of ticker/phrasing, allows genuinely new events on same stock."""
    cstem = _company_stem(company_name)
    full_txt = f"{headline or ''} {summary or ''}".lower()
    topic = _extract_event_topic(full_txt, category)
    norm_hl = " ".join(w for w in re.sub(r"[^a-z0-9 ]", " ", full_txt).split() if len(w) > 2)
    tokens_new = set(norm_hl.split())
    nums_new = set(re.findall(r"\d+(?:\.\d+)?", full_txt))
    cutoff = int(time.time()) - (24 * 3600)

    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT COALESCE(topic, ''), category, headline_norm
            FROM sent_event_fingerprints
            WHERE created_at >= ? AND (stock_key = ? OR (company_stem != '' AND company_stem != 'unknown' AND company_stem = ?))
            """,
            (cutoff, stock_key, cstem),
        ).fetchall()

    for prev_topic, prev_cat, prev_hl in rows:
        prev_hl_s = prev_hl or ""
        # 1. Exact same event topic on the same company within 24h (e.g. Promoter 20% stake hike on BSE -> Moneycontrol -> ET)
        if prev_topic and prev_topic == topic:
            return True
        if prev_cat == category and category in ("Promoter / FII-DII", "Results / Turnaround", "Rating / USFDA / Index", "Governance Red Flag"):
            return True
        # 2. Text similarity / Jaccard overlap
        sim = difflib.SequenceMatcher(None, norm_hl[:180], prev_hl_s[:180]).ratio()
        if sim >= 0.48:
            return True
        toks_prev = set(prev_hl_s.split())
        if tokens_new and toks_prev:
            jacc = len(tokens_new & toks_prev) / max(1, len(tokens_new | toks_prev))
            if jacc >= 0.34:
                return True
        # 3. Overlapping specific numbers (e.g. 20%, 500 Cr) on same company
        nums_prev = set(re.findall(r"\d+(?:\.\d+)?", prev_hl_s))
        if nums_new and nums_prev and (nums_new & nums_prev) and prev_cat == category:
            return True
    return False


def record_sent_stock_event(
    conn: sqlite3.Connection,
    stock_key: str,
    category: str,
    headline: str,
    company_name: str = "",
    summary: str = "",
) -> None:
    cstem = _company_stem(company_name)
    full_txt = f"{headline or ''} {summary or ''}".lower()
    topic = _extract_event_topic(full_txt, category)
    norm_hl = " ".join(w for w in re.sub(r"[^a-z0-9 ]", " ", full_txt).split() if len(w) > 2)[:260]
    with DB_LOCK:
        conn.execute(
            "INSERT INTO sent_event_fingerprints (stock_key, company_stem, topic, category, headline_norm, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (stock_key, cstem, topic, category, norm_hl, int(time.time())),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Telegram Delivery Helpers (Parallel Broadcast < 0.3s)
# ---------------------------------------------------------------------------

def send_telegram_text(chat_id: str, text: str, reply_markup: dict | None = None) -> bool:
    if not TELEGRAM_BOT_TOKEN or not chat_id:
        return False
    payload: dict = {
        "chat_id": str(chat_id),
        "text": text[:4050],
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        r = requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage", json=payload, timeout=10)
        if r.status_code == 200:
            return True
        if r.status_code == 400 and "can't parse entities" in r.text.lower():
            payload.pop("parse_mode", None)
            r2 = requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage", json=payload, timeout=10)
            return r2.status_code == 200
        logger.warning("Telegram send failed (%s): %s", r.status_code, r.text[:160])
    except Exception as exc:
        logger.warning("Telegram send error: %s", exc)
    return False


def send_telegram_photo_url(chat_id: str, photo_url: str, caption: str = "") -> bool:
    if not TELEGRAM_BOT_TOKEN or not chat_id:
        return False
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendPhoto",
            json={"chat_id": str(chat_id), "photo": photo_url, "caption": caption[:950], "parse_mode": "HTML"},
            timeout=12,
        )
        return r.status_code == 200
    except Exception:
        return False


def edit_telegram_text(chat_id: str, message_id: int | None, text: str, reply_markup: dict | None = None) -> bool:
    """Edits an existing Telegram message in place (smooth pagination); falls back to sending a new message."""
    if not message_id or not TELEGRAM_BOT_TOKEN:
        return send_telegram_text(chat_id, text, reply_markup=reply_markup)
    payload: dict = {
        "chat_id": chat_id,
        "message_id": int(message_id),
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText",
            json=payload,
            timeout=10,
        )
        if r.status_code == 200:
            return True
        if "message is not modified" in (r.text or "").lower():
            return True
    except Exception:
        pass
    return send_telegram_text(chat_id, text, reply_markup=reply_markup)


def answer_callback_query(cb_id: str, text: str = "") -> None:
    if not TELEGRAM_BOT_TOKEN or not cb_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": cb_id, "text": text[:180]},
            timeout=5,
        )
    except Exception:
        pass


def broadcast_to_subscribers(conn: sqlite3.Connection, subs: list[dict], text: str, reply_markup: dict | None = None) -> int:
    if not subs:
        return 0
    sent = 0
    with ThreadPoolExecutor(max_workers=min(8, len(subs))) as ex:
        futs = [ex.submit(send_telegram_text, s["chat_id"], text, reply_markup) for s in subs]
        for fut in as_completed(futs):
            try:
                if fut.result():
                    sent += 1
            except Exception:
                pass
    return sent


# ---------------------------------------------------------------------------
# Live Market Data, Caching, Fundamentals, Technicals & PDF Reader
# ---------------------------------------------------------------------------

def _cache_get(store: dict, key: str, ttl: int = 60) -> dict | None:
    with _CACHE_LOCK:
        hit = store.get(key)
        if hit and (time.time() - hit[0]) < ttl:
            return hit[1]
    return None


def _trim_ram() -> None:
    """Forces Python GC + glibc heap trim so container RSS stays low (<150 MB)."""
    try:
        import gc
        gc.collect()
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _cache_set(store: dict, key: str, val: dict) -> None:
    with _CACHE_LOCK:
        if len(store) > 80:
            now = time.time()
            # Drop oldest half instead of keeping 350 heavy dicts
            keys_sorted = sorted(store.keys(), key=lambda k: store[k][0])
            for k in keys_sorted[: max(1, len(keys_sorted) // 2)]:
                store.pop(k, None)
        store[key] = (time.time(), val)


def fetch_yahoo_quote_details(symbol: str) -> dict | None:
    cached = _cache_get(_QUOTE_CACHE, symbol, ttl=60)
    if cached is not None:
        return cached
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(symbol)}?interval=1d&range=5d"
        r = requests.get(url, headers=HTTP_HEADERS, timeout=6)
        if r.status_code != 200:
            return None
        res = (r.json().get("chart", {}).get("result") or [None])[0]
        if not res:
            return None
        meta = res.get("meta", {})
        price = meta.get("regularMarketPrice")
        prev = meta.get("chartPreviousClose") or meta.get("previousClose")
        if price is None:
            return None
        pct = ((price - prev) / prev * 100.0) if prev else 0.0
        out = {
            "symbol": symbol,
            "price": float(price),
            "prev_close": float(prev or price),
            "pct": float(pct),
            "day_high": float(meta.get("regularMarketDayHigh") or price),
            "day_low": float(meta.get("regularMarketDayLow") or price),
            "high_52w": float(meta.get("fiftyTwoWeekHigh") or 0),
            "low_52w": float(meta.get("fiftyTwoWeekLow") or 0),
            "volume": int(meta.get("regularMarketVolume") or 0),
            "currency": meta.get("currency", "INR"),
            "name": meta.get("longName") or meta.get("shortName") or symbol,
        }
        _cache_set(_QUOTE_CACHE, symbol, out)
        return out
    except Exception:
        return None


def fetch_stock_fundamentals(symbol_base: str) -> dict:
    clean = re.sub(r"\.(NS|BO)$", "", (symbol_base or "").upper().strip())
    if not clean:
        return {}
    cached = _cache_get(_FUND_CACHE, clean, ttl=300)
    if cached is not None:
        return cached
    out: dict = {}
    try:
        url = f"https://www.screener.in/company/{quote_plus(clean)}/consolidated/"
        r = requests.get(url, headers=HTTP_HEADERS, timeout=6)
        if r.status_code != 200:
            r = requests.get(f"https://www.screener.in/company/{quote_plus(clean)}/", headers=HTTP_HEADERS, timeout=6)
        if r.status_code == 200:
            txt = r.text
            def _grab(label: str) -> str:
                # Strictly anchor to Screener ratio <li> so ROE never grabs Market Cap / Profit numbers
                pat_li = rf'<span class="name">\s*{re.escape(label)}\s*</span>\s*<span class="nowrap value">.*?<span class="number">([^<]+)</span>'
                m = re.search(pat_li, txt, re.S | re.I)
                return m.group(1).strip() if m else ""
            out["mcap_cr"] = _grab("Market Cap")
            pe_raw = _grab("Stock P/E")
            pe_num = _parse_float_metric(pe_raw)
            out["pe"] = f"{pe_num:.1f}" if (pe_num is not None and -500 <= pe_num <= 500) else ""
            roe_raw = _grab("ROE")
            roe_num = _parse_float_metric(roe_raw)
            out["roe"] = f"{roe_num:.1f}%" if (roe_num is not None and -150 <= roe_num <= 150) else ""
            roce_raw = _grab("ROCE")
            roce_num = _parse_float_metric(roce_raw)
            out["roce"] = f"{roce_num:.1f}%" if (roce_num is not None and -150 <= roce_num <= 150) else ""
            out["book_val"] = _grab("Book Value")
            m_prom = re.search(r"Promoters.*?<td[^>]*>([0-9.]+%?)</td>", txt, re.S | re.I)
            if m_prom:
                out["promoter_pct"] = m_prom.group(1).strip()
    except Exception:
        pass
    _cache_set(_FUND_CACHE, clean, out)
    return out


def _parse_float_metric(val) -> float | None:
    if val is None:
        return None
    m = re.search(r"-?\d+(?:\.\d+)?", str(val).replace(",", ""))
    return float(m.group(0)) if m else None


def score_fundamental_quality(fund: dict) -> tuple[int, list[str]]:
    score = 50
    notes: list[str] = []
    pe = _parse_float_metric(fund.get("pe"))
    roe = _parse_float_metric(fund.get("roe"))
    roce = _parse_float_metric(fund.get("roce"))
    prom = _parse_float_metric(fund.get("promoter_pct"))
    if roe is not None:
        if roe >= 18:
            score += 18
            notes.append(f"Strong ROE {roe:.1f}%")
        elif roe >= 12:
            score += 8
        elif roe < 6:
            score -= 12
    if roce is not None and roce >= 18:
        score += 10
    if pe is not None:
        if 8 <= pe <= 38:
            score += 10
        elif pe > 85 or pe <= 0:
            score -= 12
            notes.append(f"High/Neg PE {pe:.1f}")
    if prom is not None:
        if prom >= 50:
            score += 12
            notes.append(f"Promoter {prom:.1f}%")
        elif prom < 25:
            score -= 8
    return max(0, min(100, score)), notes


def _calc_ema(vals: list[float], period: int) -> float:
    if not vals:
        return 0.0
    k = 2.0 / (period + 1)
    ema = vals[0]
    for v in vals[1:]:
        ema = v * k + ema * (1 - k)
    return ema


def _calc_rsi(closes: list[float], period: int = 14) -> float:
    if len(closes) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(-period, 0):
        diff = closes[i] - closes[i - 1]
        gains.append(max(0.0, diff))
        losses.append(max(0.0, -diff))
    avg_g = sum(gains) / period
    avg_l = sum(losses) / period
    if avg_l == 0:
        return 100.0
    rs = avg_g / avg_l
    return 100.0 - (100.0 / (1.0 + rs))


def compute_technical_profile(symbol_base: str) -> dict | None:
    clean = re.sub(r"\.(NS|BO)$", "", (symbol_base or "").upper().strip())
    for suffix in (".NS", ".BO"):
        try:
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(clean + suffix)}?interval=1d&range=6mo"
            r = requests.get(url, headers=HTTP_HEADERS, timeout=7)
            if r.status_code != 200:
                continue
            res = (r.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                continue
            q = res.get("indicators", {}).get("quote", [{}])[0]
            closes = [c for c in (q.get("close") or []) if c is not None]
            highs = [h for h in (q.get("high") or []) if h is not None]
            lows = [l for l in (q.get("low") or []) if l is not None]
            vols = [v for v in (q.get("volume") or []) if v is not None]
            if len(closes) < 25:
                continue
            meta_live = res.get("meta", {}).get("regularMarketPrice")
            cmp_p = float(meta_live) if (meta_live and float(meta_live) > 0) else float(closes[-1])
            ema20 = _calc_ema(closes[-40:], 20)
            ema50 = _calc_ema(closes[-80:], 50)
            rsi14 = _calc_rsi(closes, 14)
            trs = [max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1])) for i in range(-14, 0) if i + len(closes) > 0 and i + len(highs) >= 0 and i + len(lows) >= 0]
            atr14 = (sum(trs) / len(trs)) if trs else (cmp_p * 0.025)
            ret_5d = ((cmp_p - closes[-6]) / closes[-6] * 100.0) if len(closes) >= 6 and closes[-6] > 0 else 0.0
            high_52w = float(res.get("meta", {}).get("fiftyTwoWeekHigh") or max(highs))
            drawdown_52w = ((cmp_p - high_52w) / high_52w * 100.0) if high_52w > 0 else 0.0
            avg_vol = (sum(vols[-21:-1]) / max(1, len(vols[-21:-1]))) if len(vols) >= 10 else 1
            vol_ratio = (vols[-1] / avg_vol) if avg_vol > 0 and vols else 1.0
            recent_range = ((max(highs[-10:]) - min(lows[-10:])) / cmp_p * 100.0) if cmp_p > 0 else 10.0
            is_vcp = recent_range <= 9.5 and cmp_p >= ema20 * 0.98
            is_contrarian = drawdown_52w <= -14.0 and 26.0 <= rsi14 <= 49.0
            support = round(min(lows[-15:]), 2)
            resistance = round(max(highs[-20:]), 2)
            return {
                "symbol": clean, "cmp": round(cmp_p, 2), "ema20": round(ema20, 2), "ema50": round(ema50, 2),
                "rsi14": round(rsi14, 1), "atr14": round(atr14, 2), "ret_5d": round(ret_5d, 2),
                "high_52w": round(high_52w, 2), "drawdown_52w": round(drawdown_52w, 1),
                "vol_ratio": round(vol_ratio, 2), "is_vcp": is_vcp, "is_contrarian": is_contrarian,
                "support": support, "resistance": resistance, "closes_30": [round(x, 2) for x in closes[-30:]],
            }
        except Exception:
            continue
    return None


def compute_target_sl(cmp_p: float, tech: dict | None, horizon: str = "Short-Term") -> tuple[float, float]:
    atr = (tech or {}).get("atr14") or (cmp_p * 0.025)
    if horizon == "Short-Term":
        sl_dist = max(cmp_p * 0.032, min(cmp_p * 0.065, atr * 1.5))
        tgt_dist = max(sl_dist * 2.1, cmp_p * 0.075)
    else:
        sl_dist = max(cmp_p * 0.075, min(cmp_p * 0.12, atr * 2.5))
        tgt_dist = max(sl_dist * 2.3, cmp_p * 0.18)
    return round(cmp_p + tgt_dist, 2), round(max(0.5, cmp_p - sl_dist), 2)


def detect_operator_trap(company_name: str, cap: str, fund: dict, score: int) -> str:
    if cap == "Micro / SME" and score >= 60:
        return "⚠️ SME / Low-Liquidity Circuit Risk"
    prom = _parse_float_metric(fund.get("promoter_pct"))
    pe = _parse_float_metric(fund.get("pe"))
    if prom is not None and prom < 20 and score >= 65:
        return f"⚠️ Low Promoter Stake ({prom:.1f}%) — Verify Before Entry"
    if pe is not None and pe > 120 and score >= 65:
        return f"⚠️ Extreme Valuation (PE {pe:.0f}) — High Volatility Risk"
    return ""


def compute_order_mcap_badge(text: str, fund: dict) -> str:
    m_ord = re.search(r"(?:rs\.?|₹|inr)\s*([\d,]+(?:\.\d+)?)\s*(crore|cr)\b", text or "", re.I)
    mcap = _parse_float_metric(fund.get("mcap_cr"))
    if not m_ord or not mcap or mcap <= 0:
        return ""
    ord_cr = float(m_ord.group(1).replace(",", ""))
    pct = (ord_cr / mcap) * 100.0
    if pct >= 15:
        return f"🔥 JACKPOT ORDER: ₹{ord_cr:,.0f} Cr = <b>{pct:.1f}% of MCap!</b>"
    if pct >= 5:
        return f"📦 Order Size: ₹{ord_cr:,.0f} Cr ({pct:.1f}% of MCap)"
    return ""


def send_stock_chart_image(chat_id: str, sym: str, company_name: str, tech: dict | None) -> None:
    if not tech or not tech.get("closes_30"):
        return
    closes = tech["closes_30"]
    labels = [f"D{i+1}" for i in range(len(closes))]
    cfg = {
        "type": "line",
        "data": {
            "labels": labels,
            "datasets": [
                {"label": f"{sym} (₹{tech['cmp']})", "data": closes, "borderColor": "#16a34a", "fill": False, "pointRadius": 1, "borderWidth": 2},
                {"label": f"Support ₹{tech['support']}", "data": [tech["support"]] * len(closes), "borderColor": "#dc2626", "borderDash": [5, 5], "pointRadius": 0, "borderWidth": 1},
                {"label": f"Resistance ₹{tech['resistance']}", "data": [tech["resistance"]] * len(closes), "borderColor": "#2563eb", "borderDash": [5, 5], "pointRadius": 0, "borderWidth": 1},
            ],
        },
        "options": {"plugins": {"title": {"display": True, "text": f"{company_name} ({sym}) — 30D Chart | RSI {tech['rsi14']}"}}},
    }
    url = "https://quickchart.io/chart?w=600&h=320&bkg=white&c=" + quote_plus(json.dumps(cfg, separators=(",", ":")))
    send_telegram_photo_url(chat_id, url, f"📈 <b>{html.escape(sym)}</b> | Sup: ₹{tech['support']} | Res: ₹{tech['resistance']} | RSI: {tech['rsi14']}")


def extract_pdf_first_pages(pdf_url: str) -> str:
    if not pdf_url or ".pdf" not in pdf_url.lower():
        return ""
    r = None
    buf = None
    reader = None
    try:
        from pypdf import PdfReader
        r = requests.get(pdf_url, headers=HTTP_HEADERS, timeout=7, stream=True)
        if r.status_code != 200:
            return ""
        clen = int(r.headers.get("Content-Length") or 0)
        if clen > 2_000_000:
            return ""
        chunks, total = [], 0
        for ch in r.iter_content(chunk_size=32768):
            total += len(ch)
            if total > 2_000_000:
                return ""
            chunks.append(ch)
        buf = io.BytesIO(b"".join(chunks))
        del chunks
        reader = PdfReader(buf)
        txt = " ".join((pg.extract_text() or "") for pg in reader.pages[:2])
        return re.sub(r"\s+", " ", txt).strip()[:900]
    except Exception:
        return ""
    finally:
        if r is not None:
            try: r.close()
            except Exception: pass
        del reader, buf, r
        _trim_ram()


def fetch_nse_fii_dii() -> str:
    try:
        s = requests.Session()
        hdrs = {**HTTP_HEADERS, "Accept": "application/json", "Referer": "https://www.nseindia.com/"}
        s.get("https://www.nseindia.com", headers=hdrs, timeout=6)
        r = s.get("https://www.nseindia.com/api/fiidiiTradeReact", headers=hdrs, timeout=6)
        if r.status_code == 200:
            data = r.json()
            lines = []
            for row in data[:2]:
                cat = row.get("category", "")
                net = row.get("netValue", "0")
                dt = row.get("date", "")
                lines.append(f"• <b>{cat}</b> ({dt}): Net <b>₹{net} Cr</b>")
            if lines:
                return "\n".join(lines)
    except Exception:
        pass
    return "• NSE FII/DII live data abhi update ho raha hai."


def resolve_indian_stock_via_yahoo(query: str) -> tuple[str, str] | None:
    q = (query or "").strip()
    if not q:
        return None
    try:
        r = requests.get(
            f"https://query1.finance.yahoo.com/v1/finance/search?q={quote_plus(q)}&quotesCount=6&newsCount=0",
            headers=HTTP_HEADERS,
            timeout=6,
        )
        if r.status_code == 200:
            for item in r.json().get("quotes", []):
                sym = item.get("symbol", "")
                if sym.endswith(".NS") or sym.endswith(".BO"):
                    name = item.get("longname") or item.get("shortname") or sym
                    return name, sym.replace(".NS", "").replace(".BO", "")
    except Exception:
        pass
    return None


# ---------------------------------------------------------------------------
# Ultra-Fast 5-Second Direct NSE/BSE JSON + Official RSS Engine
# ---------------------------------------------------------------------------

def parse_exchange_datetime_epoch(raw_dt: str) -> int:
    """Parses IST/RFC exchange timestamps accurately. Returns 0 on unknown/missing date (NEVER fakes now())."""
    if not raw_dt:
        return 0
    s = str(raw_dt).strip()
    try:
        dt = parsedate_to_datetime(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=IST)
        return int(dt.timestamp())
    except Exception:
        pass
    clean = re.sub(r"\.\d+$", "", s).replace("T", " ").replace("IST", "").strip()
    for fmt in (
        "%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M",
        "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%d-%m-%Y %H:%M:%S", "%d-%m-%Y %H:%M",
        "%d %b %Y %H:%M:%S", "%d %b %Y %H:%M",
    ):
        try:
            return int(datetime.strptime(clean, fmt).replace(tzinfo=IST).timestamp())
        except Exception:
            continue
    return 0


def parse_published_epoch(entry: dict) -> int:
    for k in ("published", "updated", "pubDate"):
        ep = parse_exchange_datetime_epoch(entry.get(k, ""))
        if ep > 0:
            return ep
    for k in ("published_parsed", "updated_parsed"):
        st = entry.get(k)
        if st:
            try:
                return int(calendar.timegm(st))
            except Exception:
                pass
    return 0


def format_published_ist(entry: dict) -> str:
    ep = int(entry.get("published_epoch") or 0) or parse_published_epoch(entry)
    if ep <= 0:
        return "Live Filing"
    return datetime.fromtimestamp(ep, tz=IST).strftime("%d %b, %I:%M %p IST")


def is_stale_event_in_text(text: str) -> bool:
    """Rejects ANY delayed disclosure or recap (BSE, NSE, Media, PDF) whose trade/event date is >= 1 day old."""
    t = (text or "").lower()
    if re.search(r"\b(\d+\s+days?\s+ago|yesterday|last\s+week)\b", t):
        return True
    today_dt = datetime.now(IST).replace(hour=0, minute=0, second=0, microsecond=0)

    def _is_old(dt: datetime) -> bool:
        diff = (today_dt - dt).days
        return 1 <= diff <= 60

    # 1. '10 Dec', '10-Dec-2026', '10 Dec 2026'
    for m in re.finditer(r"\b(\d{1,2})[-\s/](jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*(?:[-,\s/]+(20\d{2}))?\b", t):
        try:
            dt = datetime.strptime(f"{int(m.group(1)):02d}-{m.group(2)[:3].title()}-{int(m.group(3)) if m.group(3) else today_dt.year}", "%d-%b-%Y").replace(tzinfo=IST)
            if _is_old(dt):
                return True
        except Exception:
            pass
    # 2. 'December 10', 'December 10, 2026'
    for m in re.finditer(r"\b(january|february|march|april|may|june|july|august|september|october|november|december)\s+(\d{1,2})(?:,\s*(20\d{2}))?\b", t):
        try:
            dt = datetime.strptime(f"{int(m.group(2)):02d}-{m.group(1)[:3].title()}-{int(m.group(3)) if m.group(3) else today_dt.year}", "%d-%b-%Y").replace(tzinfo=IST)
            if _is_old(dt):
                return True
        except Exception:
            pass
    # 3. Numeric Indian dates: '10/12/2026', '10-12-2026', '10.12.2026'
    for m in re.finditer(r"\b(\d{1,2})[./-](\d{1,2})[./-](20\d{2})\b", t):
        try:
            dt = datetime.strptime(f"{int(m.group(1)):02d}-{int(m.group(2)):02d}-{int(m.group(3))}", "%d-%m-%Y").replace(tzinfo=IST)
            if _is_old(dt):
                return True
        except Exception:
            pass
    # 4. ISO dates: '2026-12-10'
    for m in re.finditer(r"\b(20\d{2})-(\d{1,2})-(\d{1,2})\b", t):
        try:
            dt = datetime.strptime(f"{int(m.group(1))}-{int(m.group(2)):02d}-{int(m.group(3)):02d}", "%Y-%m-%d").replace(tzinfo=IST)
            if _is_old(dt):
                return True
        except Exception:
            pass
    return False


def fetch_bse_direct_json_announcements() -> list[dict]:
    items: list[dict] = []
    try:
        today_bse = datetime.now(IST).strftime("%Y%m%d")
        url = (
            f"https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
            f"?pageno=1&strCat=-1&strPrevDate={today_bse}&strScrip=&strSearch=P&strToDate={today_bse}&strType=C&subcategory=-1"
        )
        hdrs = {**HTTP_HEADERS, "Referer": "https://www.bseindia.com/", "Origin": "https://www.bseindia.com"}
        r = requests.get(url, headers=hdrs, timeout=6)
        if r.status_code == 200:
            for row in (r.json().get("Table") or [])[:20]:
                comp = (row.get("SLONGNAME") or "").strip()
                subj = (row.get("NEWSSUB") or row.get("HEADLINE") or "").strip()
                dt_raw = (row.get("NEWS_DT") or row.get("DT_TM") or "").strip()
                pdf = (row.get("ATTACHMENTNAME") or "").strip()
                link = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{pdf}" if pdf else "https://www.bseindia.com/corporates/ann.html"
                title = f"{comp}: {subj}" if comp and comp.lower() not in subj.lower() else subj
                if title:
                    items.append({
                        "source": "BSE Direct Live", "kind": "news", "title": title,
                        "summary": (row.get("MORE") or subj)[:450], "link": link,
                        "published": dt_raw, "published_epoch": parse_exchange_datetime_epoch(dt_raw),
                    })
    except Exception:
        pass
    return items


def fetch_nse_direct_json_announcements() -> list[dict]:
    global _NSE_COOKIE_TS
    items: list[dict] = []
    try:
        hdrs = {**HTTP_HEADERS, "Accept": "application/json", "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements"}
        with _NSE_LOCK:
            if (time.time() - _NSE_COOKIE_TS) > 600:
                _NSE_SESSION.get("https://www.nseindia.com", headers=hdrs, timeout=5)
                _NSE_COOKIE_TS = time.time()
            r = _NSE_SESSION.get("https://www.nseindia.com/api/corporate-announcements?index=equities", headers=hdrs, timeout=6)
            if r.status_code in (401, 403):
                _NSE_SESSION.get("https://www.nseindia.com", headers=hdrs, timeout=5)
                _NSE_COOKIE_TS = time.time()
                r = _NSE_SESSION.get("https://www.nseindia.com/api/corporate-announcements?index=equities", headers=hdrs, timeout=6)
        if r.status_code == 200 and isinstance(r.json(), list):
            for row in r.json()[:20]:
                sym = (row.get("symbol") or "").strip()
                comp = (row.get("sm_name") or sym).strip()
                desc = (row.get("desc") or "").strip()
                att = (row.get("attchmntText") or "").strip()
                dt_raw = (row.get("an_dt") or "").strip()
                link = (row.get("attchmntFile") or "https://www.nseindia.com/companies-listing/corporate-filings-announcements").strip()
                title = f"{comp} ({sym}): {desc}" if sym else f"{comp}: {desc}"
                if title:
                    items.append({
                        "source": "NSE Direct Live", "kind": "news", "title": title,
                        "summary": (att or desc)[:450], "link": link,
                        "published": dt_raw, "published_epoch": parse_exchange_datetime_epoch(dt_raw),
                    })
    except Exception:
        pass
    return items


def fetch_feed_entries(feed: dict[str, str], limit: int = 18) -> list[dict]:
    out: list[dict] = []
    try:
        r = requests.get(feed["url"], headers=HTTP_HEADERS, timeout=8)
        if r.status_code != 200:
            return out
        parsed = feedparser.parse(r.content)
        for e in parsed.entries[:limit]:
            title = re.sub(r"<[^>]+>", "", (e.get("title") or "")).strip()
            summary = re.sub(r"<[^>]+>", "", (e.get("summary") or e.get("description") or "")).strip()[:450]
            if not title:
                continue
            out.append({
                "source": feed["name"], "kind": feed["kind"], "title": title,
                "summary": summary, "link": (e.get("link") or "").strip(),
                "published": e.get("published") or e.get("updated") or "",
                "published_epoch": parse_published_epoch(e),
            })
    except Exception:
        pass
    return out


def should_analyze(item: dict) -> bool:
    """Zero-API-cost 50+ potential gate: blocks routine filings & media fluff BEFORE calling Gemini."""
    blob = f"{item.get('title', '')} {item.get('summary', '')}".lower()
    if FILTER_ROUTINE_NOISE and any(k in blob for k in ROUTINE_NOISE_KEYWORDS):
        return False
    if item.get("kind") == "policy":
        return any(k in blob for k in POLICY_RELEVANCE_KEYWORDS)
    # Require an actual high-impact catalyst keyword even for insider/event feeds
    return any(k in blob for k in HIGH_IMPACT_KEYWORDS)


# ---------------------------------------------------------------------------
# Gemini AI Batch Scoring & Flash Alert Formatting
# ---------------------------------------------------------------------------

def score_item_offline_fallback(idx: int, item: dict) -> NewsAnalysis:
    """Zero-API-quota rule-based scorer used automatically when Gemini hits 429 rate limit."""
    title = (item.get("title") or "").strip()
    summary = (item.get("summary") or "").strip()
    blob = f"{title} {summary}".lower()

    # Extract company name & ticker best-effort
    comp = title.split(":")[0].split("-")[0].strip()[:45] or "Market Update"
    m_sym = re.search(r"\(([A-Z0-9]{2,15})\)", title)
    sym = m_sym.group(1) if m_sym else re.sub(r"[^A-Z0-9]", "", comp.upper())[:10] or "NEWS"

    is_red = any(k in blob for k in ("fraud", "nclt", "default", "resignation", "auditor", "cfo", "sebi ban", "raid", "insolvency", "cirp", "pledge"))
    is_sale = any(k in blob for k in ("disposal", "sale of shares", "divest", "ofs", "offer for sale", "sold shares"))
    if is_red:
        score, sent, cat = -80, "Negative", "Governance Red Flag"
    elif is_sale:
        score, sent, cat = -55, "Negative", "Promoter / FII-DII"
    elif any(k in blob for k in ("order", "contract", "award", "loa", "epc")):
        m_cr = re.search(r"(?:rs\.?|₹|inr)\s*([\d,]+(?:\.\d+)?)\s*(?:crore|cr)\b", blob, re.I)
        ord_val = float(m_cr.group(1).replace(",", "")) if m_cr else 0.0
        score, sent, cat = (76 if ord_val >= 500 else 68), "Positive", "Order / Contract"
    elif any(k in blob for k in ("usfda", "approval", "eir")):
        score, sent, cat = 76, "Positive", "Rating / USFDA / Index"
    elif any(k in blob for k in ("profit", "ebitda", "turnaround", "jumps", "surges", "quarterly results")):
        score, sent, cat = 65, "Positive", "Results / Turnaround"
    elif any(k in blob for k in ("promoter", "acquires", "acquisition", "open market", "bulk deal", "block deal")):
        score, sent, cat = 60, "Positive", "Promoter / FII-DII"
    elif any(k in blob for k in ("buyback", "bonus", "split", "dividend")):
        score, sent, cat = 55, "Positive", "Corporate Action / Other"
    elif "mou" in blob:
        score, sent, cat = 25, "Positive", "Corporate Action / Other"
    else:
        score, sent, cat = 35, "Positive", "Corporate Action / Other"

    return NewsAnalysis(
        item_index=idx,
        headline_title=title[:120],
        company_name=comp,
        ticker_or_code=sym,
        market_cap="Mid Cap",
        category=cat,
        impact_score=score,
        sentiment=sent,
        is_red_flag=is_red,
        is_upcoming_event=("board meeting" in blob),
        is_sector_wide=(item.get("kind") == "policy"),
        impacted_companies="",
        affected_sectors="",
        is_sme_or_circuit_risk=("sme" in blob),
        event_date="",
        event_type=cat,
        summary_hinglish=f"{title[:140]} (Auto-scored during AI quota cooldown).",
    )


def _get_active_gemini_client(default_client: genai.Client) -> genai.Client:
    global _GEMINI_KEY_IDX
    if len(GEMINI_API_KEYS) > 1:
        return genai.Client(api_key=GEMINI_API_KEYS[_GEMINI_KEY_IDX % len(GEMINI_API_KEYS)])
    return default_client


def analyze_batch(client: genai.Client, batch: list[dict]) -> list[NewsAnalysis]:
    global _GEMINI_COOLDOWN_UNTIL, _GEMINI_KEY_IDX
    now = time.time()
    if now < _GEMINI_COOLDOWN_UNTIL:
        return []

    lines = []
    for idx, it in enumerate(batch):
        extra_pdf = ""
        blob_l = f"{it['title']} {it['summary']}".lower()
        if any(k in blob_l for k in ("29(1)", "29(2)", "sast", "acquisition", "disposal", "insider", "promoter")) and ".pdf" in it.get("link", "").lower():
            pdf_txt = extract_pdf_first_pages(it["link"])
            if pdf_txt:
                it["_pdf_excerpt"] = pdf_txt
                extra_pdf = f"\n   PDF_EXCERPT: {pdf_txt}"
        lines.append(f"[{idx}] SOURCE: {it['source']} | TITLE: {it['title']}\n   SUMMARY: {it['summary']}{extra_pdf}")

    prompt = (
        "You are an institutional Indian stock market analyst with 8 years of experience.\n"
        "Score each item strictly on -100 to +100 impact scale:\n"
        "- +92..+100 (JACKPOT / HIGHEST-PROBABILITY RALLY): Use ONLY for rare explosive Indian market triggers:\n"
        "   1) Order/Contract >= 25% of Market Cap (EPC/Defence/Railways/Power)\n"
        "   2) Loss-to-Profit Turnaround OR >=100% YoY PAT Jump with EBITDA Margin Expansion\n"
        "   3) Tender-Offer Buyback at >=20% Premium OR Bonus+Debt-Free\n"
        "   4) Clean USFDA Final Approval/EIR OR MSCI Standard Index Inclusion\n"
        "   5) Large Promoter Open-Market Buying (>=Rs 10 Cr)\n"
        "- +75..+91: Strong 1-2 day FRESH catalyst (order >=10-25% of mcap, profit beat, USFDA approval, major rating upgrade, big promoter buying). NEVER give 75+ to recap articles describing an already-happened rally!\n"

        "- +50..+74: 1-month bullish catalyst (solid order win, promoter open-market buying, rating upgrade)\n"
        "- +25..+49: Medium-term bullish (MoU capped strictly at <= +25, routine expansion)\n"
        "- -1..-100: Negative mirror; Governance Red Flags (fraud, auditor/CFO resignation, NCLT, default, SEBI ban, promoter pledge/sale) MUST be -75 to -100 with is_red_flag=true.\n"
        "CRITICAL ZERO-HALLUCINATION BUY vs SELL RULE:\n"
        "- If text/PDF explicitly says ACQUIRED / PURCHASE / BOUGHT: sentiment MUST be POSITIVE (+) and summary MUST say bought/acquired (NEVER sell).\n"
        "- If text/PDF explicitly says DISPOSAL / SOLD / DIVESTMENT / OFS / PLEDGE: score MUST be NEGATIVE (-). Never call a sale a buy.\n"
        "- If a Reg 29(1)/29(2)/SAST filing does NOT clearly state whether shares were bought or sold, NEVER guess — set impact_score = 0 (Neutral) and say 'Details PDF me check karein'.\n"
        "POSITIVE-NEWS-FALLING TRAP RULES (8-Year Veteran Filter):\n"
        "- If a positive order/contract is tiny (<2% of company scale) or just a non-binding MoU, cap score <= +25.\n"
        "- If a Q1/Q2/Q3/Q4 result shows Revenue up BUT Net Profit or EBITDA Margin fell, score NEGATIVE or <= +15.\n"
        "- If fund raising is via OFS / Promoter stake sale / discounted QIP, score NEGATIVE (dilution).\n"
        "DELAYED/TINY FILING RULE: If an insider/SAST/pledge disclosure is for a trade done >=2 days ago OR a tiny routine deal (<Rs 50 Lakh / <0.1% stake), cap |impact_score| <= 20.\n"
        "Write crisp 1-2 line Hinglish summary_hinglish with exact ₹ figures/numbers if present.\n\n"
        + "\n\n".join(lines)
    )
    active_client = _get_active_gemini_client(client)
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = active_client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=BatchAnalysisResponse,
                    temperature=0.1,
                ),
            )
            parsed = BatchAnalysisResponse.model_validate_json(resp.text)
            return parsed.results
        except Exception as exc:
            err_s = str(exc)
            logger.warning("Gemini batch failed on %s: %s", model_name, err_s[:180])
            if "429" in err_s or "RESOURCE_EXHAUSTED" in err_s:
                if len(GEMINI_API_KEYS) > 1:
                    _GEMINI_KEY_IDX += 1
                    active_client = _get_active_gemini_client(client)
                    continue
                wait_sec = 300 if ("PerDay" in err_s or "per day" in err_s.lower()) else 90
                with _GEMINI_LOCK:
                    _GEMINI_COOLDOWN_UNTIL = time.time() + wait_sec
                logger.warning("Gemini 429 cooldown active for %ds — skipping fake auto-score.", wait_sec)
                break
    return []


def format_flash_alert(item: dict, a: NewsAnalysis) -> str:
    """Zero-blocking flash alert formatter; fetches live Entry/Target/SL ONLY for rare >=92 Jackpot alerts."""
    dot = "🟢" if a.impact_score >= 0 else "🔴"
    pub_ist = format_published_ist(item)
    sym_clean = re.sub(r"[^A-Z0-9]", "", (a.ticker_or_code or "").upper())
    is_jackpot = a.impact_score >= 92
    is_extreme_red = a.impact_score <= -92

    if is_jackpot:
        header = "💯💯💶💯💯 <b>JACKPOT IMMEDIATE ENTRY (SCORE 100)</b>"
        score_disp = "💯 <b>100/100 (EXTREME CONVICTION)</b>"
    elif is_extreme_red:
        header = "🚨💯 <b>EXTREME RED FLAG (-100/100)</b>"
        score_disp = "🚨 <b>-100/100 (SEVERE RISK)</b>"
    elif a.is_red_flag:
        header = "🚨 <b>RED FLAG ALERT</b>"
        score_disp = f"<b>{a.impact_score:+d}/100</b>"
    else:
        header = f"{dot} <b>INSTANT STOCK ALERT</b>"
        score_disp = f"<b>{a.impact_score:+d}/100</b>"

    fund_cached = _cache_get(_FUND_CACHE, sym_clean, ttl=3600) if sym_clean else None
    quote_cached = _cache_get(_QUOTE_CACHE, f"{sym_clean}.NS", ttl=300) if sym_clean else None

    extras = []
    if is_jackpot and sym_clean:
        tech = compute_technical_profile(sym_clean)
        q_live = quote_cached or fetch_yahoo_quote_details(f"{sym_clean}.NS") or fetch_yahoo_quote_details(f"{sym_clean}.BO")
        cmp_p = (q_live or {}).get("price") or (tech or {}).get("cmp") or 0.0
        if cmp_p > 0:
            tgt, sl = compute_target_sl(cmp_p, tech, "Short-Term")
            tgt_pct = ((tgt - cmp_p) / cmp_p) * 100.0
            sl_pct = ((sl - cmp_p) / cmp_p) * 100.0
            extras.append(f"💰 <b>Immediate Entry:</b> ₹{cmp_p:,.2f} ({(q_live or {}).get('pct', 0):+.2f}%)")
            extras.append(f"🎯 <b>Target:</b> ₹{tgt:,.2f} (<b>+{tgt_pct:.1f}%</b>) | 🛑 <b>SL:</b> ₹{sl:,.2f} (<b>{sl_pct:.1f}%</b>)")
            extras.append("⏱ <b>Time Period:</b> 1–3 Weeks (Immediate Breakout Momentum)")
            if tech:
                extras.append(f"📈 <b>Setup:</b> RSI {tech['rsi14']} • Vol {tech['vol_ratio']}x • Sup ₹{tech['support']:,.1f}")
    elif quote_cached:
        extras.append(f"💰 CMP: <b>₹{quote_cached['price']:,.2f}</b> ({quote_cached['pct']:+.2f}%)")

    if fund_cached:
        ord_badge = compute_order_mcap_badge(f"{item['title']} {item['summary']}", fund_cached)
        if ord_badge:
            extras.append(ord_badge)
        trap = detect_operator_trap(a.company_name, a.market_cap, fund_cached, a.impact_score)
        if trap:
            extras.append(trap)

    extra_block = ("\n" + "\n".join(extras)) if extras else ""
    link_line = f"\n🔗 <a href=\"{html.escape(item['link'])}\">Source Filing / News</a>" if item.get("link") else ""
    sebi_note = "\n⚠️ <i>SEBI Warning: AI research alert hai, financial advice nahi. SL zaroor lagayein.</i>" if is_jackpot else ""

    return (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{dot} <b>{html.escape(a.company_name)}</b> (<code>{html.escape(a.ticker_or_code)}</code> • {html.escape(a.market_cap)})\n"
        f"📊 Score: {score_disp} | 🏷️ {html.escape(a.category)}\n"
        f"⏱ <b>Impact:</b> {html.escape(score_to_horizon_label(a.impact_score))}\n"
        f"🕒 {html.escape(pub_ist)} • <i>{html.escape(item['source'])}</i>{extra_block}\n\n"
        f"📝 {html.escape(a.summary_hinglish)}{link_line}{sebi_note}"
    )


def parse_watchlist_entries(wl: str) -> list[tuple[str, str]]:
    """Parses watchlists separated by comma, semicolon, or newline; auto-heals 'Name (TICKER)' legacy rows."""
    out: list[tuple[str, str]] = []
    seen_syms: set[str] = set()
    for part in re.split(r"[,;\n]+", wl or ""):
        p = part.strip()
        if not p:
            continue
        if "|" in p:
            n, s = p.split("|", 1)
            n, s = n.strip(), s.strip().upper()
            # Heal legacy 'Name (TICKER)|NAME (TICKER)' entries where s itself contains parens or semicolon
            m_paren_n = re.match(r"^(.+?)\s*\(([A-Za-z0-9&.\-]{2,20})\)\s*$", n)
            if m_paren_n:
                n, s = m_paren_n.group(1).strip(), m_paren_n.group(2).strip().upper()
        else:
            m_paren = re.match(r"^(.+?)\s*\(([A-Za-z0-9&.\-]{2,20})\)\s*$", p)
            if m_paren:
                n, s = m_paren.group(1).strip(), m_paren.group(2).strip().upper()
            else:
                n, s = p, re.sub(r"[^A-Z0-9&.\-]", "", p.upper()) or p.upper()
        if not s or s in seen_syms:
            continue
        seen_syms.add(s)
        out.append((n, s))
    return out


def format_watchlist_display(wl: str) -> str:
    entries = parse_watchlist_entries(wl)
    if not entries:
        return "Abhi koi stock watchlist me nahi hai."
    return "\n".join(f"• <b>{html.escape(n)}</b> (<code>{html.escape(s)}</code>)" for n, s in entries)


def matches_watchlist(wl: str, company_name: str, ticker: str, title: str) -> bool:
    entries = parse_watchlist_entries(wl)
    if not entries:
        return False
    blob = f" {company_name} {ticker} {title} ".lower()
    t_up = (ticker or "").strip().upper()
    for name, sym in entries:
        s_up = (sym or "").strip().upper()
        if s_up and s_up == t_up:
            return True
        if s_up and len(s_up) >= 3 and re.search(rf"\b{re.escape(s_up.lower())}\b", blob):
            return True
        if name:
            clean_n = re.sub(r"\b(limited|ltd|india|industries|technologies|solutions|corp|corporation|inc|plc)\b\.?", "", name, flags=re.I).strip()
            clean_n = re.sub(r"\s+", " ", clean_n).lower()
            if len(clean_n) >= 4 and clean_n in blob:
                return True
    return False


def should_send_instant_to_user(pref: dict, a: NewsAnalysis, item: dict) -> bool:
    if pref.get("only_top_picks"):
        return False
    abs_s = abs(a.impact_score)
    in_wl = matches_watchlist(pref["watchlist"], a.company_name, a.ticker_or_code, item["title"])
    if pref["watchlist_only"]:
        return in_wl and abs_s >= 50
    if in_wl and abs_s >= 50:
        return True
    cap = pref["instant_cap"]
    if cap != "all":
        mcap_l = a.market_cap.lower()
        if cap == "large" and "large" not in mcap_l:
            return False
        if cap == "mid" and "mid" not in mcap_l:
            return False
        if cap == "small" and "small" not in mcap_l and "micro" not in mcap_l:
            return False
    if pref["instant_mode"] == "all":
        return abs_s >= NEWSPAPER_MIN_ABS_SCORE
    min_s = int(pref.get("min_instant_score") or DEFAULT_FLASH_SCORE)
    return abs_s >= min_s


# ---------------------------------------------------------------------------
# Self-Learning AI Catalyst Brain
# ---------------------------------------------------------------------------

def get_category_weight(conn: sqlite3.Connection, category: str) -> float:
    with DB_LOCK:
        row = conn.execute("SELECT weight FROM catalyst_learning_weights WHERE category = ?", (category,)).fetchone()
    return float(row[0]) if row else 1.0


def update_catalyst_weight(conn: sqlite3.Connection, category: str, is_win: bool = False, is_loss: bool = False, is_circuit: bool = False) -> None:
    now = int(time.time())
    with DB_LOCK:
        row = conn.execute("SELECT wins, losses, circuit_hits, weight FROM catalyst_learning_weights WHERE category = ?", (category,)).fetchone()
        w, l, ch, wt = (int(row[0]), int(row[1]), int(row[2]), float(row[3])) if row else (10, 10, 0, 1.0)
        if is_win:
            w += 1
        if is_loss:
            l += 1
        if is_circuit:
            ch += 1
        total = max(1, w + l)
        win_rate = w / total
        new_wt = round(max(0.60, min(1.65, 0.70 + (win_rate * 0.75) + min(0.20, ch * 0.015))), 3)
        conn.execute(
            "INSERT OR REPLACE INTO catalyst_learning_weights (category, wins, losses, circuit_hits, weight, last_updated) VALUES (?, ?, ?, ?, ?, ?)",
            (category, w, l, ch, new_wt, now),
        )
        conn.commit()


def classify_catalyst_from_text(text: str) -> str:
    t = (text or "").lower()
    if any(k in t for k in ("order", "contract", "award", "project", "epc")):
        return "Order / Contract"
    if any(k in t for k in ("profit", "q1", "q2", "q3", "q4", "ebitda", "margin", "turnaround", "results")):
        return "Results / Turnaround"
    if any(k in t for k in ("promoter", "stake", "bulk deal", "block deal", "fii", "dii", "insider")):
        return "Promoter / FII-DII"
    if any(k in t for k in ("usfda", "upgrade", "rating", "msci", "ftse")):
        return "Rating / USFDA / Index"
    if any(k in t for k in ("rbi", "policy", "pli", "govt", "tariff", "gst", "budget")):
        return "Govt / Global Policy"
    return "Corporate Action / Other"


def send_admin_only_text(text: str, reply_markup: dict | None = None) -> None:
    """Sends deep AI Brain learning summaries & instant outcome cards ONLY to ADMIN_CHAT_IDS."""
    if not ADMIN_CHAT_IDS:
        return
    for admin_id in ADMIN_CHAT_IDS:
        try:
            send_telegram_text(admin_id, text, reply_markup=reply_markup)
        except Exception as exc:
            logger.warning("Admin-only Telegram send failed (%s): %s", admin_id, exc)


_SECTOR_THEME_KEYWORDS: dict[str, tuple[str, ...]] = {
    "Cyber Security": ("cyber", "cybersecurity", "security software", "antivirus", "quick heal", "quickheal", "tac security", "infosec", "ransomware", "data protection"),
    "Defence & Aerospace": ("defence", "defense", "aerospace", "missile", "radar", "drone", "hal ", "bel ", "bdl", "mazagon", "cochin shipyard", "data patterns", "paras defence", "solar ind"),
    "Railway & Metro": ("railway", "rail", "rvnl", "irfc", "ircon", "irctc", "titagarh", "texmaco", "beml", "jupiter wagons", "kavach"),
    "Solar / Green Energy": ("solar", "renewable", "green energy", "wind power", "ev ", "battery", "waaree", "premier energies", "suzlon", "inox wind", "ireda", "borosil renewables"),
    "EMS & Electronics": ("ems", "electronics", "semiconductor", "pcb", "dixon", "kaynes", "syrma", "amber", "avalon", "pg electroplast"),
    "Data Center & AI": ("data center", "data centre", "cloud", "ai infra", "gpu", "anant raj", "e2e networks", "netweb", "aurionpro"),
    "Pharma & API": ("pharma", "usfda", "api ", "biosimilar", "vaccine", "zydus", "cipla", "lupin", "divis", "laurus", "neuland", "bajaj healthcare", "bajajhcare"),
    "PSU Bank & NBFC": ("psu bank", "sbi", "pnb", "canara", "bank of baroda", "union bank", "nbfc", "microfinance", "incred", "pfc", "rec "),
    "Capital Markets": ("brokerage", "amc", "exchange", "bse", "cdsl", "kfin", "cams", "angel one", "motilal", "nuvama", "wealth"),
    "Chemicals & Agro": ("chemical", "specialty chem", "agrochem", "fertilizer", "fluoro", "deepak nitrite", "navin", "pi ind", "upl", "srf"),
    "Auto & Ancillary": ("auto ", "ev ", "tyre", "component", "sansera", "uno minda", "samvardhana", "bharat forge", "sona blw"),
    "Real Estate & Infra": ("realty", "real estate", "housing", "township", "hubtown", "dlf", "godrej prop", "oberoi", "lodha", "macrotech", "prestige", "ncc", "irb"),
    "Power & Transmission": ("power", "transformer", "transmission", "grid", "ntpc", "tata power", "triveni turbine", "ge vernova", "hitachi energy", "voltamp", "cgl"),
    "Metals & Mining": ("steel", "aluminium", "copper", "zinc", "mining", "apl apollo", "vedanta", "hindalco", "jindal", "nalco", "nmdc"),
    "Sugar & Ethanol": ("sugar", "ethanol", "biofuel", "balrampur", "praj", "shree renuka", "triveni eng"),
    "Hotels & Tourism": ("hotel", "hospitality", "resort", "tourism", "airline", "indigo", "indian hotels", "lemon tree", "chalet"),
    "Textiles & Apparel": ("textile", "garment", "apparel", "cotton", "spinning", "welspun", "trident", "kpr mill", "gokaldas"),
    "IT & SaaS": ("it services", "saas", "software", "digital", "tcs", "infosys", "wipro", "persistent", "coforge", "kpit", "tata elxsi"),
}


def classify_sector_theme(text: str, symbol: str = "") -> str:
    """Maps a stock/headline to an emerging NSE sector or theme bucket."""
    hay = f" {symbol or ''} {text or ''} ".lower()
    for theme, kws in _SECTOR_THEME_KEYWORDS.items():
        if any(k in hay for k in kws):
            return theme
    return "Broad Market / Stock-Specific"


def _fetch_nifty_pct_today() -> float:
    try:
        nr = requests.get(
            "https://query1.finance.yahoo.com/v8/finance/chart/%5ENSEI?interval=1d&range=5d",
            headers=HTTP_HEADERS,
            timeout=6,
        )
        if nr.status_code == 200:
            nres = (nr.json().get("chart", {}).get("result") or [None])[0]
            if nres:
                nc = [x for x in (nres.get("indicators", {}).get("quote", [{}])[0].get("close") or []) if x]
                if len(nc) >= 2:
                    return ((nc[-1] - nc[-2]) / nc[-2]) * 100.0
    except Exception:
        pass
    return 0.0


def _format_elapsed_duration(pick_date_str: str, created_at_ts: int) -> tuple[int, float, str]:
    """Returns (days_elapsed, hours_elapsed, Hinglish readable label)."""
    now_ts = int(time.time())
    if created_at_ts and created_at_ts > 0:
        hours = max(0.1, round((now_ts - int(created_at_ts)) / 3600.0, 1))
    else:
        try:
            pdt = datetime.strptime((pick_date_str or "")[:10], "%Y-%m-%d").replace(hour=9, minute=17, tzinfo=IST)
            hours = max(0.1, round((now_ts - int(pdt.timestamp())) / 3600.0, 1))
        except Exception:
            hours = 0.0
    try:
        today_dt = datetime.strptime(datetime.now(IST).strftime("%Y-%m-%d"), "%Y-%m-%d")
        p_dt = datetime.strptime((pick_date_str or "")[:10], "%Y-%m-%d")
        days = max(0, (today_dt - p_dt).days)
    except Exception:
        days = int(hours // 24)

    if days == 0 or hours < 24:
        h_int = int(hours)
        m_int = int(round((hours - h_int) * 60))
        lbl = f"{h_int}h {m_int}m (Same Day)" if h_int > 0 else f"{max(1, m_int)} min (Same Day)"
    else:
        lbl = f"{days} din ({hours:.0f}h)"
    return days, hours, lbl


def analyze_pick_outcome_and_learn(
    client: genai.Client | None,
    conn: sqlite3.Connection,
    pick_row: tuple,
    nifty_pct: float | None = None,
    send_instant_admin: bool = False,
) -> dict | None:
    """
    Deep outcome analyzer for BOTH TARGET_HIT (boost similar calls) and SL_HIT / weak picks (reduce similar calls).
    pick_row: (id, pick_date, symbol, company_name, status, category, pct_change, reason, created_at, entry_price, target_price, sl_price, last_price)
    """
    pid, pdate, sym, cname, st, cat, pct_chg, reason, created_ts, entry_p, tgt_p, sl_p, last_p = pick_row
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    now_ts = int(time.time())
    cat = cat or "Order / Contract"
    if nifty_pct is None:
        nifty_pct = _fetch_nifty_pct_today()

    tech = compute_technical_profile(sym) or {}
    rsi_val = float(tech.get("rsi14") or 50.0)
    ret_5d = float(tech.get("ret_5d") or 0.0)
    vol_r = float(tech.get("vol_ratio") or 1.0)
    days_hit, hours_hit, dur_lbl = _format_elapsed_duration(pdate, int(created_ts or 0))
    theme = classify_sector_theme(f"{cname} {reason}", sym)

    if st == "TARGET_HIT":
        # Boost winning catalyst weight so similar high-conviction calls increase
        update_catalyst_weight(conn, cat, is_win=True)
        if days_hit <= 1 and vol_r >= 1.5:
            win_pattern = "fast_volume_breakout"
            lesson = f"{sym} ({cat} | {theme}) sirf {dur_lbl} me TARGET HIT ({pct_chg:+.1f}%) — strong volume ({vol_r:.1f}x) & clean setup! Aise calls badhane hain."
        elif rsi_val <= 60.0 and ret_5d <= 6.0:
            win_pattern = "non_fomo_base_win"
            lesson = f"{sym} non-FOMO base (RSI {rsi_val:.0f}, 5D {ret_5d:+.1f}%) se {dur_lbl} me TARGET HIT ({pct_chg:+.1f}%) — perfect textbook setup!"
        else:
            win_pattern = "strong_catalyst_followthrough"
            lesson = f"{sym} ({cat}) me buyer follow-through strong raha — {dur_lbl} me TARGET HIT ({pct_chg:+.1f}%, Nifty {nifty_pct:+.1f}%)."

        if client and time.time() >= _GEMINI_COOLDOWN_UNTIL:
            try:
                wp = (
                    f"Indian stock {sym} ({cname}, theme: {theme}) was picked for '{cat}' ({str(reason)[:90]}) "
                    f"and hit TARGET ({pct_chg:+.1f}%) in {dur_lbl}. Nifty today: {nifty_pct:+.1f}%, RSI14: {rsi_val:.1f}, "
                    f"5D return: {ret_5d:+.1f}%, Vol ratio: {vol_r:.1f}x. "
                    "Write 1 crisp Hinglish sentence (max 24 words) explaining why this call was perfect and what pattern to repeat more often."
                )
                resp = client.models.generate_content(model=GEMINI_MODEL, contents=wp)
                txt = (getattr(resp, "text", "") or "").strip()
                if 15 <= len(txt) <= 210:
                    lesson = txt.replace("\n", " ")
            except Exception:
                pass

        with DB_LOCK:
            conn.execute(
                """
                INSERT INTO brain_winning_lessons
                (trade_date, symbol, company_name, category, pct_change, days_to_hit, hours_to_hit,
                 nifty_pct, rsi_at_check, vol_ratio, ret_5d, win_pattern, lesson_summary, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (today_str, sym, cname, cat, pct_chg, days_hit, hours_hit, nifty_pct, rsi_val, vol_r, ret_5d, win_pattern, lesson[:240], now_ts),
            )
            conn.execute(
                "UPDATE stock_picks_history SET learned_scored = 1, win_analyzed = 1, days_to_hit = ?, hours_to_hit = ? WHERE id = ?",
                (days_hit, hours_hit, pid),
            )
            conn.commit()

        result = {
            "symbol": sym, "company_name": cname, "status": st, "category": cat, "theme": theme,
            "pct_change": pct_chg, "duration": dur_lbl, "days": days_hit, "hours": hours_hit,
            "rule": win_pattern, "lesson": lesson,
        }
        if send_instant_admin:
            send_admin_only_text(
                f"🧠 <b>AI BRAIN INSTANT LEARNING — 🎯 TARGET HIT</b>\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"📈 <b>{html.escape(sym)}</b> ({html.escape(str(cname)[:28])})\n"
                f"• <b>Category / Theme:</b> {html.escape(cat)} | {html.escape(theme)}\n"
                f"• <b>Result:</b> <b>{pct_chg:+.1f}%</b> | Time Taken: <b>{dur_lbl}</b>\n"
                f"• <b>Stats:</b> RSI {rsi_val:.0f} | Vol {vol_r:.1f}x | 5D {ret_5d:+.1f}% | Nifty {nifty_pct:+.1f}%\n"
                f"• <b>Kya Sikha:</b> {html.escape(lesson)}\n\n"
                f"✅ <i>Action: Is pattern (<b>{win_pattern}</b>) aur catalyst weight ko BOOST kiya gaya hai taaki aise calls badhein!</i>"
            )
        return result

    else:
        # SL_HIT or flat/weak call — analyze failure & tighten rules
        if st == "SL_HIT":
            update_catalyst_weight(conn, cat, is_loss=True)

        low_rsn_pm = f"{reason or ''} {cat or ''}".lower()
        if any(k in low_rsn_pm for k in ("bonus allotment", "allotted bonus", "ex-bonus", "stock split")):
            avoid_rule = "avoid_bonus_unlock"
            lesson = f"{sym} me bonus share unlock/ex-date ke din selling pressure aaya ({pct_chg:+.1f}%, {dur_lbl}) — bonus allotment ko breakout pick nahi banana."
        elif hours_hit <= 2.5 and vol_r < 0.35:
            avoid_rule = "skip_early_partial_vol"
            lesson = f"{sym} early-day partial volume ({vol_r:.1f}x) & opening gap trap tha ({pct_chg:+.1f}%, {dur_lbl}) — live 9:35 AM confirmation zaroori hai."
        elif nifty_pct <= -0.8:
            avoid_rule = "avoid_weak_nifty"
            lesson = f"Nifty {nifty_pct:+.1f}% weak hone par {sym} ({cat}) me follow-through fail hua ({pct_chg:+.1f}%, {dur_lbl})."
        elif rsi_val >= 63.0:
            avoid_rule = "avoid_high_rsi"
            lesson = f"{sym} RSI {rsi_val:.0f} (overbought) par entry ke baad profit booking aayi ({pct_chg:+.1f}%, {dur_lbl})."
        elif ret_5d >= 7.0:
            avoid_rule = "avoid_post_runup_news"
            lesson = f"{sym} news se pehle +{ret_5d:.1f}% chal chuka tha — Sell-on-News trap ({pct_chg:+.1f}%, {dur_lbl})."
        elif vol_r < 1.1:
            avoid_rule = "avoid_low_volume"
            lesson = f"{sym} me volume confirmation ({vol_r:.1f}x) weak hone se breakout sustain nahi hua ({pct_chg:+.1f}%, {dur_lbl})."
        else:
            avoid_rule = "tighten_catalyst"
            lesson = f"{sym} ({cat}) me buyer follow-through nahi aaya ({pct_chg:+.1f}%, {dur_lbl}, Nifty {nifty_pct:+.1f}%)."

        if client and time.time() >= _GEMINI_COOLDOWN_UNTIL:
            try:
                pm_prompt = (
                    f"Indian stock {sym} ({cname}, theme: {theme}) was picked for '{cat}' ({str(reason)[:90]}) "
                    f"but outcome was {st} ({pct_chg:+.1f}%) in {dur_lbl}. Nifty today: {nifty_pct:+.1f}%, "
                    f"RSI14: {rsi_val:.1f}, 5D return: {ret_5d:+.1f}%, Vol ratio: {vol_r:.1f}x. "
                    "Write 1 crisp Hinglish sentence (max 24 words) explaining why it failed so the bot avoids this SL trap next time."
                )
                resp = client.models.generate_content(model=GEMINI_MODEL, contents=pm_prompt)
                txt = (getattr(resp, "text", "") or "").strip()
                if 15 <= len(txt) <= 210:
                    lesson = txt.replace("\n", " ")
            except Exception:
                pass

        with DB_LOCK:
            conn.execute(
                """
                INSERT INTO brain_postmortem_lessons
                (trade_date, symbol, company_name, outcome, category, pct_change, nifty_pct, rsi_at_check, avoid_rule, lesson_summary, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (today_str, sym, cname, st, cat, pct_chg, nifty_pct, rsi_val, avoid_rule, f"[{dur_lbl}] {lesson}"[:240], now_ts),
            )
            conn.execute(
                "UPDATE stock_picks_history SET postmortem_done = 1, learned_scored = CASE WHEN ? = 'SL_HIT' THEN 1 ELSE COALESCE(learned_scored, 0) END, days_to_hit = CASE WHEN ? = 'SL_HIT' THEN ? ELSE days_to_hit END, hours_to_hit = CASE WHEN ? = 'SL_HIT' THEN ? ELSE hours_to_hit END WHERE id = ?",
                (st, st, days_hit, st, hours_hit, pid),
            )
            conn.commit()

        result = {
            "symbol": sym, "company_name": cname, "status": st, "category": cat, "theme": theme,
            "pct_change": pct_chg, "duration": dur_lbl, "days": days_hit, "hours": hours_hit,
            "rule": avoid_rule, "lesson": lesson,
        }
        if send_instant_admin and st == "SL_HIT":
            send_admin_only_text(
                f"🧠 <b>AI BRAIN INSTANT LEARNING — 🛑 SL HIT</b>\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"📉 <b>{html.escape(sym)}</b> ({html.escape(str(cname)[:28])})\n"
                f"• <b>Category / Theme:</b> {html.escape(cat)} | {html.escape(theme)}\n"
                f"• <b>Result:</b> <b>{pct_chg:+.1f}%</b> | Time Taken: <b>{dur_lbl}</b>\n"
                f"• <b>Stats:</b> RSI {rsi_val:.0f} | Vol {vol_r:.1f}x | 5D {ret_5d:+.1f}% | Nifty {nifty_pct:+.1f}%\n"
                f"• <b>Kyu Fail Hua:</b> {html.escape(lesson)}\n\n"
                f"🛡️ <i>Action: Avoid rule <b>{avoid_rule}</b> record hua — agli baar aise risky setups filter/kam kiye jayenge!</i>"
            )
        return result


def _scan_big_movers_rss(conn: sqlite3.Connection, today_str: str) -> tuple[list[dict], list[dict]]:
    """Scans daily 10% / 15% / 20% UP and DOWN movers from Indian market RSS feeds & tags themes."""
    up_movers: list[dict] = []
    down_movers: list[dict] = []
    now_ts = int(time.time())
    queries = [
        ("UP", "https://news.google.com/rss/search?q=(upper+circuit+OR+surges+10%+OR+jumps+15%+OR+rallies+20%+OR+zooms+12%)+NSE+OR+BSE+when:1d&hl=en-IN&gl=IN&ceid=IN:en"),
        ("DOWN", "https://news.google.com/rss/search?q=(lower+circuit+OR+falls+10%+OR+plunges+15%+OR+drops+20%+OR+crashes+10%+OR+tumbles+12%)+NSE+OR+BSE+when:1d&hl=en-IN&gl=IN&ceid=IN:en"),
    ]
    seen_hl: set[str] = set()
    for direction, url in queries:
        try:
            r = requests.get(url, headers=HTTP_HEADERS, timeout=8)
            if r.status_code != 200:
                continue
            for e in feedparser.parse(r.content).entries[:8]:
                hl = (e.get("title") or "").strip()
                if not hl:
                    continue
                hl_short = hl.split(" - ")[0].strip()
                if hl_short.lower() in seen_hl:
                    continue
                seen_hl.add(hl_short.lower())
                m_pct = re.search(r"(\d{1,2}(?:\.\d+)?)\s*%", hl)
                pct_val = float(m_pct.group(1)) if m_pct else 10.0
                if pct_val >= 19.0:
                    tier = "20%"
                elif pct_val >= 14.0:
                    tier = "15%"
                else:
                    tier = "10%"
                sym_raw = re.sub(r"[^A-Za-z0-9]", "", hl_short.split()[0])[:14].upper()
                cat = classify_catalyst_from_text(hl)
                theme = classify_sector_theme(hl, sym_raw)
                if direction == "UP":
                    update_catalyst_weight(conn, cat, is_circuit=True)
                with DB_LOCK:
                    exists = conn.execute(
                        "SELECT 1 FROM circuit_gainer_lessons WHERE trade_date = ? AND reason_summary = ?",
                        (today_str, hl[:180]),
                    ).fetchone()
                    if not exists:
                        conn.execute(
                            """
                            INSERT INTO circuit_gainer_lessons
                            (trade_date, symbol, company_name, pct_gain, cap_bucket, catalyst_category, reason_summary, created_at, direction, move_tier, theme_tag)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (today_str, sym_raw, hl_short[:45], pct_val if direction == "UP" else -pct_val, "All Cap", cat, hl[:180], now_ts, direction, tier, theme),
                        )
                        conn.commit()
                rec = {"symbol": sym_raw, "title": hl_short[:68], "pct": pct_val, "tier": tier, "category": cat, "theme": theme, "direction": direction}
                if direction == "UP":
                    up_movers.append(rec)
                else:
                    down_movers.append(rec)
        except Exception as exc:
            logger.warning("Big movers scan error (%s): %s", direction, exc)
    return up_movers[:5], down_movers[:5]


def _detect_sector_theme_boosts(conn: sqlite3.Connection, today_str: str) -> list[dict]:
    """Detects sector/category momentum clusters (>=2 big movers in same theme within 7 days)."""
    cutoff = int(time.time()) - (7 * 86400)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT symbol, company_name, COALESCE(pct_gain, 10), COALESCE(direction, 'UP'),
                   COALESCE(theme_tag, ''), COALESCE(catalyst_category, '')
            FROM circuit_gainer_lessons
            WHERE created_at >= ? AND COALESCE(theme_tag, '') != '' AND theme_tag != 'Broad Market / Stock-Specific'
            """,
            (cutoff,),
        ).fetchall()
    buckets: dict[tuple[str, str], list[tuple]] = {}
    for r in rows:
        theme = r[4]
        direction = "BULLISH" if r[3] == "UP" else "BEARISH"
        buckets.setdefault((theme, direction), []).append(r)

    signals: list[dict] = []
    now_ts = int(time.time())
    for (theme, direction), items in sorted(buckets.items(), key=lambda kv: len(kv[1]), reverse=True):
        if len(items) < 2:
            continue
        avg_move = sum(abs(float(x[2] or 10.0)) for x in items) / len(items)
        samples = ", ".join(dict.fromkeys([str(x[0]) for x in items if x[0]]))[:80]
        top_cat = items[0][5] or "Sector Momentum"
        summary = f"{len(items)} {direction.lower()} big moves in 7d (avg {avg_move:.1f}%) — trigger: {top_cat}"
        with DB_LOCK:
            exists = conn.execute(
                "SELECT 1 FROM sector_theme_signals WHERE trade_date = ? AND theme_name = ? AND direction = ?",
                (today_str, theme, direction),
            ).fetchone()
            if not exists:
                conn.execute(
                    """
                    INSERT INTO sector_theme_signals
                    (trade_date, theme_name, direction, stock_count, avg_move_pct, sample_stocks, catalyst_summary, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (today_str, theme, direction, len(items), round(avg_move, 1), samples, summary[:180], now_ts),
                )
                conn.commit()
        signals.append({
            "theme": theme, "direction": direction, "count": len(items),
            "avg_move": round(avg_move, 1), "samples": samples, "summary": summary,
        })
    return signals[:4]


def run_daily_self_learning_engine(client: genai.Client | None, conn: sqlite3.Connection, send_admin_summary: bool = True) -> None:
    """Runs daily at 4:05 PM IST: deep Target/SL learning, 10-20% UP/DOWN movers, theme boosts & admin-only summary."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    nifty_pct = _fetch_nifty_pct_today()
    win_insights: list[dict] = []
    loss_insights: list[dict] = []

    # 1. Deep Winning Analysis for newly hit TARGET_HIT picks
    try:
        with DB_LOCK:
            win_rows = conn.execute(
                """
                SELECT id, pick_date, symbol, company_name, status, COALESCE(category, 'Order / Contract'),
                       COALESCE(pct_change, 0), COALESCE(reason, ''), COALESCE(created_at, 0),
                       COALESCE(entry_price, 0), COALESCE(target_price, 0), COALESCE(sl_price, 0), COALESCE(last_price, 0)
                FROM stock_picks_history
                WHERE status = 'TARGET_HIT' AND COALESCE(win_analyzed, 0) = 0
                ORDER BY id DESC LIMIT 10
                """
            ).fetchall()
        for r in win_rows:
            res = analyze_pick_outcome_and_learn(client, conn, r, nifty_pct=nifty_pct, send_instant_admin=False)
            if res:
                win_insights.append(res)
    except Exception as exc:
        logger.warning("Target-hit self-learning error: %s", exc)

    # 2. Deep Post-Mortem for SL_HIT and weak/flat today picks
    try:
        with DB_LOCK:
            missed_rows = conn.execute(
                """
                SELECT id, pick_date, symbol, company_name, status, COALESCE(category, 'Order / Contract'),
                       COALESCE(pct_change, 0), COALESCE(reason, ''), COALESCE(created_at, 0),
                       COALESCE(entry_price, 0), COALESCE(target_price, 0), COALESCE(sl_price, 0), COALESCE(last_price, 0)
                FROM stock_picks_history
                WHERE COALESCE(postmortem_done, 0) = 0
                  AND (
                      status = 'SL_HIT'
                      OR (pick_date = ? AND status IN ('OPEN', 'NEAR_SL') AND COALESCE(pct_change, 0) < 1.0)
                  )
                ORDER BY id DESC LIMIT 8
                """,
                (today_str,),
            ).fetchall()
        for r in missed_rows:
            res = analyze_pick_outcome_and_learn(client, conn, r, nifty_pct=nifty_pct, send_instant_admin=False)
            if res:
                loss_insights.append(res)
    except Exception as exc:
        logger.warning("Post-mortem self-learning error: %s", exc)

    # 3. Any older TARGET/SL rows scored check
    with DB_LOCK:
        unscored = conn.execute(
            "SELECT id, category, status FROM stock_picks_history WHERE status IN ('TARGET_HIT', 'SL_HIT') AND COALESCE(learned_scored, 0) = 0"
        ).fetchall()
    for pid, cat, st in unscored:
        update_catalyst_weight(conn, cat or "Order / Contract", is_win=(st == "TARGET_HIT"), is_loss=(st == "SL_HIT"))
        with DB_LOCK:
            conn.execute("UPDATE stock_picks_history SET learned_scored = 1 WHERE id = ?", (pid,))
            conn.commit()

    # 4. Daily 10% / 15% / 20% UP & DOWN movers
    up_movers, down_movers = _scan_big_movers_rss(conn, today_str)

    # 5. Emerging Sector / Theme Boost Signal Detection (e.g. Cyber Security, Defence, Railway)
    theme_signals = _detect_sector_theme_boosts(conn, today_str)

    # 6. Admin-Only Deep Summary Card
    if send_admin_summary:
        with DB_LOCK:
            top_wts = conn.execute(
                "SELECT category, wins, losses, weight FROM catalyst_learning_weights ORDER BY weight DESC LIMIT 3"
            ).fetchall()
        wt_lines = [f"• <b>{html.escape(c)}</b>: {wt:.2f}x ({w}W/{l}L)" for c, w, l, wt in top_wts]

        parts = [
            f"🧠 <b>DEEPX AI BRAIN — ADMIN DAILY LEARNING ({fmt_short_date(today_str)})</b>",
            "━━━━━━━━━━━━━━━━━━",
            f"📊 <b>Market Mood (Nifty):</b> {nifty_pct:+.2f}% | <i>Sirf aapko (Admin) bheja gaya hai</i>",
        ]

        if win_insights:
            w_txt = "\n".join(
                f"• <b>{html.escape(x['symbol'])}</b> (+{x['pct_change']:.1f}% in <b>{x['duration']}</b>) — {html.escape(x['lesson'][:140])}"
                for x in win_insights[:4]
            )
            parts.append(f"\n🎯 <b>Target Hit — Perfect Calls (Aise Calls Badhenge):</b>\n{w_txt}")
        else:
            parts.append("\n🎯 <b>Target Hit:</b> Aaj koi naya pick target close nahi hua (open picks hit hote hi instant learning card milega).")

        if loss_insights:
            l_txt = "\n".join(
                f"• <b>{html.escape(x['symbol'])}</b> [{x['status']}] ({x['pct_change']:+.1f}%, {x['duration']}) — {html.escape(x['lesson'][:140])}"
                for x in loss_insights[:4]
            )
            parts.append(f"\n🛑 <b>SL / Weak Calls (Kyu Fail Hue — Filter Tight):</b>\n{l_txt}")
        else:
            parts.append("\n🛑 <b>SL / Weak Calls:</b> Aaj koi naya SL hit nahi hua.")

        if up_movers:
            u_txt = "\n".join(
                f"• <b>[{m['tier']}]</b> {html.escape(m['title'])} <i>({html.escape(m['theme'])})</i>"
                for m in up_movers[:4]
            )
            parts.append(f"\n🚀 <b>10–20% Upside Movers & Reason:</b>\n{u_txt}")

        if down_movers:
            d_txt = "\n".join(
                f"• <b>[-{m['tier']}]</b> {html.escape(m['title'])} <i>({html.escape(m['theme'])})</i>"
                for m in down_movers[:4]
            )
            parts.append(f"\n🔻 <b>10–20% Downside Movers & Reason:</b>\n{d_txt}")

        if theme_signals:
            t_txt = "\n".join(
                f"• {'🔥' if s['direction'] == 'BULLISH' else '⚠️'} <b>{html.escape(s['theme'])}</b> ({s['direction']}): {s['count']} movers (avg {s['avg_move']:.1f}%) — {html.escape(s['samples'])}"
                for s in theme_signals[:3]
            )
            parts.append(f"\n🔥 <b>Category / Sector Boost Signal (Watch Closely!):</b>\n{t_txt}")

        if wt_lines:
            parts.append("\n⚖️ <b>Top Boosted Catalysts Right Now:</b>\n" + "\n".join(wt_lines))

        parts.append("\n💡 <i>Open picks jab bhi Target ya SL hit karenge, usi waqt unka time-taken + deep analysis card aapko instant aayega. Full view: /brain</i>")
        send_admin_only_text("\n".join(parts))


def run_5yr_historical_backtest(conn: sqlite3.Connection, chat_id: str | None = None) -> str:
    """Backtests VCP Base Breakout, Contrarian Dip, and FOMO Trap on 5 years of real NSE daily data."""
    vcp_w = vcp_l = con_w = con_l = fomo_w = fomo_l = 0

    def _bt_one(item):
        _, sym, _ = item
        vw = vl = cw = cl = fw = fl = 0
        try:
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(sym + '.NS')}?interval=1d&range=5y"
            r = requests.get(url, headers=HTTP_HEADERS, timeout=8)
            if r.status_code != 200:
                return (0, 0, 0, 0, 0, 0)
            res = (r.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return (0, 0, 0, 0, 0, 0)
            q = res.get("indicators", {}).get("quote", [{}])[0]
            closes = q.get("close") or []
            highs = q.get("high") or []
            lows = q.get("low") or []
            if len(closes) < 260:
                return (0, 0, 0, 0, 0, 0)

            i = 60
            while i < len(closes) - 22:
                c = closes[i]
                if not c or c <= 10 or not closes[i - 5]:
                    i += 1
                    continue
                ret_5d = ((c - closes[i - 5]) / closes[i - 5]) * 100.0
                win_hi = [h for h in highs[max(0, i - 10):i + 1] if h]
                win_lo = [l for l in lows[max(0, i - 10):i + 1] if l]
                hi_252 = max([h for h in highs[max(0, i - 252):i + 1] if h] or [c])
                dd_52 = ((c - hi_252) / hi_252) * 100.0
                rng_10 = ((max(win_hi) - min(win_lo)) / c * 100.0) if (win_hi and win_lo) else 20.0
                ema20 = sum(x for x in closes[i - 19:i + 1] if x) / 20.0

                def _sim_trade(tgt_pct: float, sl_pct: float) -> int:
                    tgt_p = c * (1.0 + tgt_pct)
                    sl_p = c * (1.0 - sl_pct)
                    for j in range(i + 1, min(len(closes), i + 21)):
                        if lows[j] and lows[j] <= sl_p:
                            return -1
                        if highs[j] and highs[j] >= tgt_p:
                            return 1
                    return 0

                if ret_5d >= 12.0:
                    out = _sim_trade(0.08, 0.045)
                    if out == 1:
                        fw += 1
                    elif out == -1:
                        fl += 1
                    i += 10
                elif rng_10 <= 8.5 and c >= ema20 and ret_5d < 8.0:
                    out = _sim_trade(0.08, 0.04)
                    if out == 1:
                        vw += 1
                    elif out == -1:
                        vl += 1
                    i += 12
                elif dd_52 <= -15.0 and ret_5d < 3.0 and c < ema20:
                    out = _sim_trade(0.09, 0.045)
                    if out == 1:
                        cw += 1
                    elif out == -1:
                        cl += 1
                    i += 12
                else:
                    i += 2
        except Exception:
            pass
        return (vw, vl, cw, cl, fw, fl)

    with ThreadPoolExecutor(max_workers=6) as ex:
        for vw, vl, cw, cl, fw, fl in ex.map(_bt_one, CONTRARIAN_UNIVERSE):
            vcp_w += vw; vcp_l += vl
            con_w += cw; con_l += cl
            fomo_w += fw; fomo_l += fl

    def _wr(w, l):
        return f"{(w / max(1, w + l) * 100):.0f}% ({w}W/{l}L)"

    summary = (
        f"• <b>VCP Base Breakout (Non-FOMO):</b> {_wr(vcp_w, vcp_l)}\n"
        f"• <b>Contrarian Quality Dip (-15% off High):</b> {_wr(con_w, con_l)}\n"
        f"• <b>Overextended FOMO Trap (+12% in 5D):</b> {_wr(fomo_w, fomo_l)} <i>(Auto-Rejected!)</i>"
    )
    set_state(conn, "backtest_5y_summary", summary)
    set_state(conn, "backtest_5y_done", datetime.now(IST).strftime("%Y-%m-%d"))

    # Feed real 5Y edge into catalyst weights
    if (vcp_w + vcp_l) > 0:
        edge = (vcp_w / (vcp_w + vcp_l))
        with DB_LOCK:
            conn.execute(
                "UPDATE catalyst_learning_weights SET weight = ? WHERE category = 'Results / Turnaround'",
                (round(max(0.95, min(1.55, 0.85 + edge * 0.75)), 3),),
            )
            conn.commit()

    if chat_id:
        send_telegram_text(
            chat_id,
            f"🔬 <b>5-YEAR NSE HISTORICAL BACKTEST COMPLETE</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"24 Quality NSE Stocks × 5 Years (R:R 1:2, 20-Day Window):\n\n{summary}\n\n"
            f"🧠 <i>AI Brain weights real 5Y data se calibrate ho chuke hain!</i>",
        )
    return summary


def send_ai_brain_dashboard(conn: sqlite3.Connection, chat_id: str) -> None:
    with DB_LOCK:
        w_rows = conn.execute("SELECT category, wins, losses, circuit_hits, weight FROM catalyst_learning_weights ORDER BY weight DESC").fetchall()
        c_rows = conn.execute("SELECT trade_date, catalyst_category, pct_gain, reason_summary FROM circuit_gainer_lessons ORDER BY created_at DESC LIMIT 5").fetchall()
        pm_rows = conn.execute("SELECT trade_date, symbol, outcome, lesson_summary FROM brain_postmortem_lessons ORDER BY created_at DESC LIMIT 4").fetchall()
        win_rows = conn.execute("SELECT trade_date, symbol, pct_change, days_to_hit, hours_to_hit, lesson_summary FROM brain_winning_lessons ORDER BY created_at DESC LIMIT 4").fetchall()
        th_rows = conn.execute("SELECT trade_date, theme_name, direction, stock_count, avg_move_pct, sample_stocks FROM sector_theme_signals ORDER BY created_at DESC LIMIT 4").fetchall()
    w_lines = []
    for cat, w, l, ch, wt in w_rows:
        wr = (w / max(1, w + l)) * 100.0
        w_lines.append(f"• <b>{html.escape(cat)}</b>: Win {wr:.0f}% ({w}W/{l}L) • Circuits: {ch} • Wt: <b>{wt:.2f}x</b>")
    c_lines = [
        f"• [{fmt_short_date(d)}] <b>{html.escape(cat)}</b> (+{pg:.0f}%): {html.escape(rs[:80])}"
        for d, cat, pg, rs in c_rows
    ] or ["• Aaj shaam 4:05 PM IST par live circuit-gainer lessons auto-record honge."]
    bt_sum = get_state(conn, "backtest_5y_summary", "• <i>5Y Backtest abhi run nahi hua — niche button dabakar run karein.</i>")
    pm_lines = [
        f"• [{fmt_short_date(d)}] <b>{html.escape(sym)}</b> ({html.escape(out)}): {html.escape(ls[:110])}"
        for d, sym, out, ls in pm_rows
    ] or ["• Aaj shaam 4:05 PM IST par missed/SL picks ka auto post-mortem record hoga."]
    win_lines = [
        f"• [{fmt_short_date(d)}] <b>{html.escape(sym)}</b> (+{pc:.1f}% | {dh if dh >= 0 else 0}d): {html.escape(ls[:105])}"
        for d, sym, pc, dh, _hh, ls in win_rows
    ] or ["• Target hit hote hi winning pattern & time-to-hit yahan record hoga."]
    th_lines = [
        f"• {'🔥' if dr == 'BULLISH' else '⚠️'} <b>{html.escape(tn)}</b> ({dr}): {sc} movers (avg {am:.1f}%) — {html.escape(str(ss)[:45])}"
        for _d, tn, dr, sc, am, ss in th_rows
    ] or ["• Jab ek hi sector me 2+ big movers aayenge, boost signal yahan dikhega."]
    msg = (
        "🧠 <b>DEEPX SELF-LEARNING AI BRAIN</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "<b>🔬 5-Year NSE Backtest Calibration:</b>\n" + bt_sum +
        "\n\n<b>🎯 Winning Patterns (Target Hits):</b>\n" + "\n".join(win_lines) +
        "\n\n<b>🔥 Sector / Theme Boost Signals:</b>\n" + "\n".join(th_lines) +
        "\n\n<b>🩺 Post-Mortem Lessons (Missed / SL Picks):</b>\n" + "\n".join(pm_lines) +
        "\n\n<b>📊 Live Catalyst Weights:</b>\n" + "\n".join(w_lines) +
        "\n\n<b>🚀 Recent 10–20% Movers (UP/DOWN):</b>\n" + "\n".join(c_lines)
    )
    kb = {"inline_keyboard": [[{"text": "🔬 Run 5-Year NSE Backtest Now", "callback_data": "scan:backtest5y"}], [{"text": "🏠 Main Menu", "callback_data": "menu:home"}]]}
    send_telegram_text(chat_id, msg, reply_markup=kb)


# ---------------------------------------------------------------------------
# Crystal-Clear Top Picks & Separated Performance Engine
# ---------------------------------------------------------------------------

def evaluate_pick_status(entry: float, target: float, sl: float, current: float) -> tuple[str, float]:
    pct = ((current - entry) / entry * 100.0) if entry > 0 else 0.0
    if current >= target:
        return "TARGET_HIT", pct
    if current <= sl:
        return "SL_HIT", pct
    if pct >= ((target - entry) / entry * 100.0) * 0.75:
        return "NEAR_TARGET", pct
    if current <= entry - (entry - sl) * 0.75:
        return "NEAR_SL", pct
    return "OPEN", pct


def status_badge(status: str) -> str:
    return {
        "TARGET_HIT": "💥 TARGET HIT",
        "SL_HIT": "🛑 SL HIT",
        "NEAR_TARGET": "🎯 Near Target",
        "NEAR_SL": "⚠️ Near SL",
        "OPEN": "🟢 Open",
    }.get(status, "🟢 Open")


def refresh_open_picks_performance(conn: sqlite3.Connection, client: genai.Client | None = None, notify_admin_on_exit: bool = False) -> None:
    """Parallel live tracker: records exact peak_price, peak_pct, peak_date, hit_date & days_to_hit."""
    cutoff = int(time.time()) - (35 * 86400)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    today_dt = datetime.strptime(today_str, "%Y-%m-%d")
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT id, pick_date, symbol, entry_price, target_price, sl_price, status,
                   COALESCE(day_high_pct, 0), COALESCE(peak_price, 0), COALESCE(peak_pct, 0), COALESCE(peak_date, ''),
                   COALESCE(company_name, symbol), COALESCE(category, 'Order / Contract'), COALESCE(reason, ''), COALESCE(created_at, 0)
            FROM stock_picks_history
            WHERE created_at >= ? AND status NOT IN ('TARGET_HIT', 'SL_HIT')
            """,
            (cutoff,),
        ).fetchall()
    if not rows:
        return

    def _fetch_row(r):
        sym = r[2]
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        return r, q

    with ThreadPoolExecutor(max_workers=6) as ex:
        results = list(ex.map(_fetch_row, rows))

    newly_exited: list[tuple] = []
    for (pid, pdate, sym, entry, tgt, sl, _st, old_day_high, old_peak_p, old_peak_pct, old_peak_dt, cname, cat, reason, created_ts), q in results:
        if not q or entry <= 0:
            continue
        cur_p = float(q["price"])
        day_hi = float(q.get("day_high") or cur_p)
        day_lo = float(q.get("day_low") or cur_p)
        new_st, pct = evaluate_pick_status(entry, tgt, sl, cur_p)
        high_pct_now = ((day_hi - entry) / entry) * 100.0

        now_ist_chk = datetime.now(IST)
        hhmm_chk = now_ist_chk.hour * 100 + now_ist_chk.minute
        age_sec = int(time.time()) - int(created_ts or 0)
        is_same_day_fresh = (pdate == today_str and (hhmm_chk < 917 or age_sec < 900))
        if is_same_day_fresh:
            # Guard against opening-tick glitches / stale entry prices falsely firing TARGET_HIT or SL_HIT
            if new_st in ("TARGET_HIT", "SL_HIT") or day_hi >= tgt or day_lo <= sl:
                logger.warning("Skipping premature/stale hit check for %s (entry=%.2f, cur=%.2f, hi=%.2f, age=%ds)", sym, entry, cur_p, day_hi, age_sec)
            new_st = "OPEN"
        else:
            if day_hi >= tgt:
                new_st = "TARGET_HIT"
            elif day_lo <= sl and new_st != "TARGET_HIT":
                new_st = "SL_HIT"

        best_price = max(float(old_peak_p or entry), day_hi, cur_p)
        best_pct = ((best_price - entry) / entry) * 100.0
        best_date = today_str if best_price > float(old_peak_p or 0) else (old_peak_dt or pdate)

        new_day_high = max(float(old_day_high or 0.0), high_pct_now, pct) if pdate == today_str else float(old_day_high or 0.0)
        hit_dt = ""
        days_hit = -1
        if new_st in ("TARGET_HIT", "SL_HIT"):
            hit_dt = today_str
            try:
                days_hit = max(0, (today_dt - datetime.strptime(pdate[:10], "%Y-%m-%d")).days)
            except Exception:
                days_hit = 0

        hours_hit = -1.0
        if new_st in ("TARGET_HIT", "SL_HIT"):
            days_hit, hours_hit, _ = _format_elapsed_duration(pdate, int(created_ts or 0))
            newly_exited.append((pid, pdate, sym, cname, new_st, cat, pct, reason, created_ts, entry, tgt, sl, cur_p))

        with DB_LOCK:
            conn.execute(
                """
                UPDATE stock_picks_history
                SET status = ?, last_price = ?, pct_change = ?, day_high_pct = ?,
                    peak_price = ?, peak_pct = ?, peak_date = ?, hit_date = ?, days_to_hit = ?, hours_to_hit = ?
                WHERE id = ?
                """,
                (new_st, cur_p, pct, new_day_high, best_price, best_pct, best_date, hit_dt, days_hit, hours_hit, pid),
            )
            conn.commit()

    if notify_admin_on_exit and newly_exited:
        def _run_exit_learn(items: list[tuple]) -> None:
            npct = _fetch_nifty_pct_today()
            for row_item in items:
                try:
                    analyze_pick_outcome_and_learn(client, conn, row_item, nifty_pct=npct, send_instant_admin=True)
                except Exception as exc:
                    logger.warning("Instant exit learning error (%s): %s", row_item[2], exc)
        threading.Thread(target=_run_exit_learn, args=(newly_exited,), daemon=True).start()


def build_daily_top_picks(conn: sqlite3.Connection, lookback_hours: int = 36) -> list[dict]:
    """Returns today's saved picks if already generated; else builds clean, anti-repeat, anti-FOMO Top Picks."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        existing = conn.execute(
            """
            SELECT horizon_type, company_name, symbol, market_cap, entry_price, target_price, sl_price,
                   timeframe_label, impact_score, reason, COALESCE(category, 'Order / Contract')
            FROM stock_picks_history WHERE pick_date = ? ORDER BY id ASC
            """,
            (today_str,),
        ).fetchall()
    if existing:
        return [
            {
                "horizon_type": r[0], "company_name": r[1], "symbol": r[2], "market_cap": r[3],
                "entry_price": r[4], "target_price": r[5], "sl_price": r[6], "timeframe_label": r[7],
                "impact_score": r[8], "reason": r[9], "category": r[10],
            }
            for r in existing
        ]

    # 7-day strict anti-repeat block on stocks that already hit TARGET_HIT or SL_HIT
    cutoff_7d = int(time.time()) - (7 * 86400)
    cutoff_14d = int(time.time()) - (14 * 86400)
    with DB_LOCK:
        recent_winners = {
            r[0].upper()
            for r in conn.execute(
                "SELECT DISTINCT symbol FROM stock_picks_history WHERE created_at >= ?",
                (cutoff_7d,),
            ).fetchall()
        }
        pm_counts = dict(
            conn.execute(
                "SELECT avoid_rule, COUNT(*) FROM brain_postmortem_lessons WHERE created_at >= ? GROUP BY avoid_rule",
                (cutoff_14d,),
            ).fetchall()
        )
        cutoff_30d = int(time.time()) - (30 * 86400)
        win_counts = dict(
            conn.execute(
                "SELECT win_pattern, COUNT(*) FROM brain_winning_lessons WHERE created_at >= ? GROUP BY win_pattern",
                (cutoff_30d,),
            ).fetchall()
        )
        th_rows_live = conn.execute(
            "SELECT theme_name, direction FROM sector_theme_signals WHERE created_at >= ?",
            (cutoff_7d,),
        ).fetchall()
        hot_bullish_themes = {r[0] for r in th_rows_live if r[1] == "BULLISH"}
        hot_bearish_themes = {r[0] for r in th_rows_live if r[1] == "BEARISH"}
        news_rows = conn.execute(
            """
            SELECT company_name, ticker, market_cap, category, score, summary_hinglish
            FROM digest_queue WHERE created_at >= ? AND score >= 45
            ORDER BY score DESC LIMIT 25
            """,
            (int(time.time()) - lookback_hours * 3600,),
        ).fetchall()
    max_rsi_allowed = 63.0 if pm_counts.get("avoid_high_rsi", 0) >= 2 else 68.0
    max_ret5d_allowed = 7.5 if pm_counts.get("avoid_post_runup_news", 0) >= 2 else 10.0

    candidates: list[dict] = []
    seen_syms: set[str] = set()

    for cname, ticker, mcap, cat, score, summ in news_rows:
        sym = re.sub(r"[^A-Z0-9]", "", (ticker or "").upper())
        if not sym or sym in seen_syms or sym in recent_winners or sym in ("NA", "NONE", "MACRO"):
            continue
        seen_syms.add(sym)
        wt = get_category_weight(conn, cat or "Order / Contract")
        candidates.append({
            "company_name": cname, "symbol": sym, "market_cap": mcap or "Mid Cap",
            "category": cat or "Order / Contract", "impact_score": int(score),
            "weighted_score": score * wt, "reason": (summ or "")[:140],
        })

    # Supplement with Contrarian / VCP Universe if news pool < 10
    if len(candidates) < 10:
        for cname, sym, mcap in CONTRARIAN_UNIVERSE:
            if sym in seen_syms or sym in recent_winners:
                continue
            seen_syms.add(sym)
            candidates.append({
                "company_name": cname, "symbol": sym, "market_cap": mcap,
                "category": "Results / Turnaround", "impact_score": 60,
                "weighted_score": 60.0, "reason": "Technical VCP / Contrarian quality setup.",
            })
            if len(candidates) >= 16:
                break

    def _evaluate_candidate(c: dict) -> dict | None:
        tech = compute_technical_profile(c["symbol"])
        if not tech or tech["cmp"] <= 5:
            return None
        # Skip post-bonus allotment trading day traps (like CHOICEIN 1:1 bonus unlocking)
        low_rsn = (c.get("reason") or "").lower()
        if any(k in low_rsn for k in ("bonus allotment", "allotted bonus", "ex-bonus", "bonus equity shares")):
            return None
        # Cross-verify REAL live LTP (NSE Direct FIRST, then Yahoo fallback!)
        live_q = fetch_nse_live_equity_quote(c["symbol"]) or fetch_yahoo_quote_details(f"{c['symbol']}.NS") or fetch_yahoo_quote_details(f"{c['symbol']}.BO")
        if live_q and float(live_q.get("price") or 0) > 5:
            tech["cmp"] = round(float(live_q["price"]), 2)
            day_pct = float(live_q.get("pct") or 0.0)
            # Keep only healthy non-gapped entries (-2.5% to +4.5%: no gap-down trap, no already-spiked chase!)
            if day_pct <= -2.5 or day_pct >= 4.5:
                return None
        # Strict A+ High-Conviction Anti-FOMO & Trap Filter (prevents Buy-the-Rumor Sell-the-News)
        if tech["ret_5d"] >= max_ret5d_allowed or tech["rsi14"] >= max_rsi_allowed:
            return None
        fund = fetch_stock_fundamentals(c["symbol"])
        f_score, _ = score_fundamental_quality(fund)
        if f_score < 52 and c["impact_score"] < 75:
            return None
        bonus = 0.0
        setup_tag = ""
        if tech["is_vcp"]:
            bonus += 12.0
            setup_tag = "Base Breakout (VCP)"
        elif tech["is_contrarian"] and f_score >= 58:
            bonus += 14.0
            setup_tag = f"Contrarian Dip ({tech['drawdown_52w']:.0f}% from 52W High)"
        horizon = "Short-Term" if (c["impact_score"] >= 62 or tech["is_vcp"]) else "Long-Term"
        tgt, sl = compute_target_sl(tech["cmp"], tech, horizon)
        reason = c["reason"]
        if setup_tag and setup_tag.lower() not in reason.lower():
            reason = f"{setup_tag} • {reason}"
        if tech["vol_ratio"] >= 1.3:
            bonus += 8.0
        if tech["cmp"] >= tech["ema50"]:
            bonus += 6.0
        # Light AI Brain edge (capped, non-overfitting): hot themes, proven winning patterns & low-vol penalty
        cand_theme = classify_sector_theme(f"{c['company_name']} {c['reason']}", c["symbol"])
        if cand_theme in hot_bullish_themes:
            bonus += 10.0
            reason = f"🔥 Hot Theme: {cand_theme} • {reason}"
        elif cand_theme in hot_bearish_themes:
            bonus -= 10.0
        if win_counts.get("fast_volume_breakout", 0) >= 1 and tech["vol_ratio"] >= 1.5:
            bonus += 6.0
        if win_counts.get("non_fomo_base_win", 0) >= 1 and tech["rsi14"] <= 60.0 and tech["ret_5d"] <= 6.0:
            bonus += 6.0
        if pm_counts.get("avoid_low_volume", 0) >= 2 and tech["vol_ratio"] < 1.1:
            bonus -= 8.0
        fig_tag = f"RSI {tech['rsi14']} • Vol {tech['vol_ratio']}x • Qual {f_score}/100"
        if fund.get("roe"):
            fig_tag += f" • ROE {fund['roe']}"
        if fund.get("promoter_pct"):
            fig_tag += f" • Prom {fund['promoter_pct']}"
        full_reason = f"[{fig_tag}] {reason}"
        return {
            "horizon_type": horizon,
            "company_name": c["company_name"],
            "symbol": c["symbol"],
            "market_cap": c["market_cap"],
            "entry_price": tech["cmp"],
            "target_price": tgt,
            "sl_price": sl,
            "timeframe_label": "1–4 Weeks" if horizon == "Short-Term" else "2–6 Months",
            "impact_score": c["impact_score"],
            "reason": full_reason[:210],
            "category": c["category"],
            "rank_score": c["weighted_score"] + bonus + (f_score * 0.25),
        }

    scored: list[dict] = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        for res in ex.map(_evaluate_candidate, candidates[:16]):
            if res:
                scored.append(res)

    scored.sort(key=lambda x: x["rank_score"], reverse=True)
    st_picks = [p for p in scored if p["horizon_type"] == "Short-Term"][:6]
    lt_picks = [p for p in scored if p["horizon_type"] == "Long-Term"][:4]
    final_picks = st_picks + lt_picks

    now_ts = int(time.time())
    with DB_LOCK:
        for p in final_picks:
            conn.execute(
                """
                INSERT INTO stock_picks_history
                (pick_date, horizon_type, company_name, symbol, market_cap, entry_price, target_price, sl_price,
                 timeframe_label, impact_score, reason, status, last_price, pct_change, day_high_pct,
                 peak_price, peak_pct, peak_date, hit_date, days_to_hit, category, learned_scored, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, 0, 0, ?, 0, ?, '', -1, ?, 0, ?)
                """,
                (
                    today_str, p["horizon_type"], p["company_name"], p["symbol"], p["market_cap"],
                    p["entry_price"], p["target_price"], p["sl_price"], p["timeframe_label"],
                    p["impact_score"], p["reason"], p["entry_price"], p["entry_price"], today_str,
                    p["category"], now_ts,
                ),
            )
        conn.commit()
    return final_picks


def build_and_save_daily_fno_pick(conn: sqlite3.Connection) -> dict | None:
    """Builds & saves 1 fixed ₹10K–₹15K F&O Option Buying pick for today (never overwrites once saved)."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        row = conn.execute(
            "SELECT pick_date, symbol, strike, opt_type, expiry, lot_size, spot_entry, entry_premium, lot_cost, sl_premium, t1_premium, t2_premium, reason, status, last_premium, max_high_premium, max_high_pct FROM daily_fno_picks WHERE pick_date = ?",
            (today_str,),
        ).fetchone()
    if row:
        return {
            "pick_date": row[0], "symbol": row[1], "strike": row[2], "opt_type": row[3], "expiry": row[4],
            "lot_size": row[5], "spot_entry": row[6], "entry_premium": row[7], "lot_cost": row[8],
            "sl_premium": row[9], "t1_premium": row[10], "t2_premium": row[11], "reason": row[12],
            "status": row[13], "last_premium": row[14], "max_high_premium": row[15], "max_high_pct": row[16],
        }

    q_vix = fetch_yahoo_quote_details("^INDIAVIX")
    vix_val = float(q_vix["price"]) if q_vix else 13.5
    candidates = list(FNO_SCAN_UNIVERSE)
    try:
        with DB_LOCK:
            nr = conn.execute(
                "SELECT DISTINCT ticker FROM digest_queue WHERE created_at >= ? AND ABS(score) >= 60 ORDER BY ABS(score) DESC LIMIT 8",
                (int(time.time()) - 86400,),
            ).fetchall()
        for (tk,) in nr:
            t_up = re.sub(r"[^A-Z0-9&-]", "", (tk or "").upper())
            if t_up and t_up not in candidates and t_up not in ("NA", "NONE", "MACRO"):
                candidates.insert(0, t_up)
    except Exception:
        pass

    with ThreadPoolExecutor(max_workers=5) as ex:
        results = list(ex.map(lambda s: _evaluate_fno_budget_symbol(s, vix_val, 15000.0), candidates[:24]))
    valid = [r for r in results if r]
    if not valid:
        logger.warning("Daily F&O pick returned no qualifying ₹10K-₹15K setup (scanned %d symbols, VIX=%.2f)", min(24, len(candidates)), vix_val)
        return None
    valid.sort(key=lambda x: x["score"], reverse=True)
    best = valid[0]
    oc = best["oc"]
    pick = best["pick"]
    opt_type = "CE" if best["signal"] == "BUY_CE" else "PE"
    ltp = float(pick["ltp"])
    lot_cost = float(pick["cost"])
    tech_d = compute_technical_profile(best["symbol"]) if best["symbol"] not in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else None
    lvls_d = _compute_dynamic_option_levels(float(best["spot"]), float(pick["strike"]), opt_type, ltp, float(oc["sup_strike"]), float(oc["res_strike"]), tech=tech_d)
    sl_p = lvls_d["sl_p"]
    t1_p = lvls_d["t1_p"]
    t2_p = lvls_d["t2_p"]
    best["reason"] = f"{lvls_d['pattern']} • {best['reason']}"
    now_ts = int(time.time())

    with DB_LOCK:
        conn.execute(
            """
            INSERT OR IGNORE INTO daily_fno_picks
            (pick_date, symbol, strike, opt_type, expiry, lot_size, spot_entry, entry_premium, lot_cost, sl_premium, t1_premium, t2_premium, reason, status, last_premium, max_high_premium, max_high_pct, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, 0.0, ?)
            """,
            (today_str, best["symbol"], float(pick["strike"]), opt_type, oc["expiry"], int(oc["lot"]), float(best["spot"]), ltp, lot_cost, sl_p, t1_p, t2_p, best["reason"], ltp, ltp, now_ts),
        )
        conn.commit()
    log_fno_call(
        conn, "DAILY", best["symbol"], float(pick["strike"]), opt_type, oc["expiry"], int(oc["lot"]),
        float(best["spot"]), ltp, sl_p, t1_p, t2_p, pattern=lvls_d.get("pattern", "Daily F&O"),
        reason=best["reason"], is_estimated=bool(oc.get("is_estimated")),
        gate_status="ADMIN_DIAGNOSTIC" if oc.get("is_estimated") else "LIVE_SENT",
    )

    return {
        "pick_date": today_str, "symbol": best["symbol"], "strike": float(pick["strike"]), "opt_type": opt_type,
        "expiry": oc["expiry"], "lot_size": int(oc["lot"]), "spot_entry": float(best["spot"]),
        "entry_premium": ltp, "lot_cost": lot_cost, "sl_premium": sl_p, "t1_premium": t1_p, "t2_premium": t2_p,
        "reason": best["reason"], "status": "OPEN", "last_premium": ltp, "max_high_premium": ltp, "max_high_pct": 0.0,
    }


def format_daily_fno_pick_card(p: dict) -> str:
    icon = "🟢" if p["opt_type"] == "CE" else "🔴"
    is_est_d = bool(p.get("is_estimated"))
    src_lbl_d = "Est. BS" if is_est_d else "Live"
    cmp_link_d = _fno_live_compare_link(p["symbol"], p["expiry"], float(p["strike"]), p["opt_type"])
    return (
        f"\n\n🎯 <b>FIXED DAILY F&O PICK (₹10K–₹15K Budget)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{icon} <b>BUY {p['symbol']} {p['strike']:,.0f} {p['opt_type']}</b> (Exp {p['expiry']})\n"
        f"💰 <b>{'Est. Entry' if is_est_d else 'Entry Premium'}:</b> ₹{p['entry_premium']:,.1f} | <b>1 Lot ({p['lot_size']} Qty • {src_lbl_d}):</b> ₹{p['lot_cost']:,.0f}\n"
        f"{cmp_link_d}\n"
        f"🛑 <b>SL:</b> ₹{p['sl_premium']:,.1f} ({round((p['sl_premium']-p['entry_premium'])/max(0.1,p['entry_premium'])*100)}%) | 🎯 <b>T1:</b> ₹{p['t1_premium']:,.1f} (+{round((p['t1_premium']-p['entry_premium'])/max(0.1,p['entry_premium'])*100)}%) | <b>T2:</b> ₹{p['t2_premium']:,.1f} (+{round((p['t2_premium']-p['entry_premium'])/max(0.1,p['entry_premium'])*100)}%)\n"
        f"{'🟢 <b>Kyu Bullish lagta hai:</b>' if p['opt_type'] == 'CE' else '🔴 <b>Kyu Bearish lagta hai:</b>'} {html.escape(p['reason'])}\n"
        f"⚠️ <i>SEBI Warning: Research setup hai, broker app me lot margin verify karke strict SL follow karein.</i>"
    )


def _fetch_option_ltp_and_high(symbol: str, expiry: str, strike: float, opt_type: str) -> tuple[float, float]:
    """Fetches (ltp, intraday_high) for a specific option contract from NSE."""
    try:
        sym = symbol.strip().upper()
        is_idx = sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY")
        url = (
            f"https://www.nseindia.com/api/option-chain-indices?symbol={quote_plus(sym)}"
            if is_idx
            else f"https://www.nseindia.com/api/option-chain-equities?symbol={quote_plus(sym)}"
        )
        headers = {**HTTP_HEADERS, "Accept": "application/json, text/plain, */*", "Referer": "https://www.nseindia.com/option-chain"}
        r = _NSE_SESSION.get(url, headers=headers, timeout=8)
        if r.status_code in (401, 403):
            _NSE_SESSION.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=5)
            r = _NSE_SESSION.get(url, headers=headers, timeout=8)
        if r.status_code != 200:
            return (0.0, 0.0)
        rows = (r.json().get("records") or {}).get("data") or []
        for row in rows:
            if row.get("expiryDate") == expiry and abs(float(row.get("strikePrice") or 0) - float(strike)) < 0.01:
                leg = row.get(opt_type.upper()) or {}
                ltp = float(leg.get("lastPrice") or 0.0)
                hi = float(leg.get("highPrice") or leg.get("dayHigh") or ltp)
                return (ltp, max(ltp, hi))
    except Exception:
        pass
    return (0.0, 0.0)


def refresh_and_format_daily_fno_report(conn: sqlite3.Connection) -> str:
    """Refreshes today's fixed daily F&O pick with live LTP + Max High for the 4 PM Day-End report."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        row = conn.execute(
            "SELECT symbol, strike, opt_type, expiry, lot_size, entry_premium, sl_premium, t1_premium, t2_premium, last_premium, max_high_premium FROM daily_fno_picks WHERE pick_date = ?",
            (today_str,),
        ).fetchone()
    if not row:
        return ""
    sym, strike, opt_t, exp, lot, entry_p, sl_p, t1_p, t2_p, last_p, prev_hi = row
    ltp, hi = _fetch_option_ltp_and_high(sym, exp, strike, opt_t)
    if ltp <= 0:
        ltp = float(last_p or entry_p)
    max_hi = max(float(prev_hi or entry_p), float(hi or ltp), ltp)
    pct_close = ((ltp - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0
    max_hi_pct = ((max_hi - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0

    if max_hi >= t2_p:
        status = "TARGET2_HIT"
        badge = "💥 TARGET 2 HIT"
    elif max_hi >= t1_p:
        status = "TARGET1_HIT"
        badge = "🎯 TARGET 1 HIT"
    elif ltp <= sl_p:
        status = "SL_HIT"
        badge = "🛑 SL HIT"
    else:
        status = "OPEN"
        badge = "🟢 OPEN / FLAT"

    with DB_LOCK:
        conn.execute(
            "UPDATE daily_fno_picks SET status = ?, last_premium = ?, max_high_premium = ?, max_high_pct = ? WHERE pick_date = ?",
            (status, ltp, max_hi, max_hi_pct, today_str),
        )
        conn.commit()

    return (
        f"\n\n🎯 <b>DAILY F&O PICK RESULT ({fmt_short_date(today_str)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• <b>{sym} {strike:,.0f} {opt_t}</b> (Exp {exp} • {lot} Qty)\n"
        f"• <b>Entry:</b> ₹{entry_p:,.1f} → <b>Close/LTP:</b> ₹{ltp:,.1f} (<b>{pct_close:+.1f}%</b>)\n"
        f"• <b>🚀 Max High Today:</b> ₹{max_hi:,.1f} (<b>{max_hi_pct:+.1f}%</b>)\n"
        f"• <b>Status:</b> {badge}"
    )


def log_fno_call(
    conn: sqlite3.Connection | None,
    source_type: str,
    symbol: str,
    strike: float,
    opt_type: str,
    expiry: str,
    lot_size: int,
    spot_entry: float,
    entry_premium: float,
    sl_premium: float,
    t1_premium: float,
    t2_premium: float,
    pattern: str = "",
    reason: str = "",
    is_estimated: bool = False,
    gate_status: str = "LIVE_SENT",
) -> None:
    """Logs EVERY F&O call (Daily, Intraday 1-5, Catalyst 80+, Admin Diagnostic) for 4:10 PM learning."""
    if conn is None or entry_premium <= 0:
        return
    try:
        today_str = datetime.now(IST).strftime("%Y-%m-%d")
        now_ts = int(time.time())
        with DB_LOCK:
            dup = conn.execute(
                "SELECT id FROM fno_calls_history WHERE call_date = ? AND source_type = ? AND symbol = ? AND strike = ? AND opt_type = ? AND gate_status = ?",
                (today_str, source_type, symbol.upper(), float(strike), opt_type.upper(), gate_status),
            ).fetchone()
            if dup:
                return
            conn.execute(
                """
                INSERT INTO fno_calls_history
                (call_date, source_type, symbol, strike, opt_type, expiry, lot_size, spot_entry, entry_premium,
                 sl_premium, t1_premium, t2_premium, pattern, reason, is_estimated, gate_status, status,
                 close_premium, max_high_premium, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?)
                """,
                (
                    today_str, source_type, symbol.upper(), float(strike), opt_type.upper(), expiry,
                    int(lot_size), float(spot_entry), float(entry_premium), float(sl_premium),
                    float(t1_premium), float(t2_premium), (pattern or "General")[:80], (reason or "")[:200],
                    1 if is_estimated else 0, gate_status, float(entry_premium), float(entry_premium), now_ts,
                ),
            )
            conn.commit()
    except Exception as exc:
        logger.debug("log_fno_call error: %s", exc)


def _get_fno_ai_weight_boost(conn: sqlite3.Connection | None, pattern: str, opt_type: str) -> int:
    """Returns small capped AI confidence adjustment (-8..+8) learned from past EOD F&O results."""
    if conn is None:
        return 0
    try:
        raw = get_state(conn, "fno_ai_weights", "{}") or "{}"
        w = json.loads(raw) if raw.startswith("{") else {}
        boost = 0
        pat_key = f"pat:{(pattern or '').split('(')[0].strip().lower()[:30]}"
        opt_key = f"opt:{(opt_type or '').upper()}"
        boost += int(w.get(pat_key, 0))
        boost += int(w.get(opt_key, 0))
        return max(-8, min(8, boost))
    except Exception:
        return 0


def run_daily_fno_learning_engine(
    conn: sqlite3.Connection,
    send_admin_summary: bool = True,
    call_date: str | None = None,
    subs: list[dict] | None = None,
    return_admin: bool = True,
) -> str:
    """Runs daily at 4:10 PM IST:
    - Public F&O Performance Report (LIVE_SENT calls, Day High, BOOM/T1/T2/SL, Reason, Live Compare) -> ALL subscribers.
    - Admin-Only F&O AI Learning Report (incl. blocked diagnostics, breakdowns, updated AI weights) -> ADMIN_CHAT_IDS only.
    """
    target_date = call_date or datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT id, source_type, symbol, strike, opt_type, expiry, lot_size, spot_entry,
                   entry_premium, sl_premium, t1_premium, t2_premium, pattern, reason, is_estimated, gate_status,
                   close_premium, max_high_premium
            FROM fno_calls_history
            WHERE call_date = ?
            ORDER BY id ASC
            """,
            (target_date,),
        ).fetchall()

    if not rows:
        return f"📊 <b>F&O DAY-END REPORT ({fmt_short_date(target_date)})</b>\n━━━━━━━━━━━━━━━━━━\n• Aaj koi F&O call log nahi hua."

    wins, losses, flats = 0, 0, 0
    pub_wins, pub_losses, pub_flats = 0, 0, 0
    total_pnl_inr_live = 0.0
    ce_w, ce_l, pe_w, pe_l = 0, 0, 0, 0
    idx_w, idx_l, stk_w, stk_l = 0, 0, 0, 0
    pat_stats: dict[str, list[int]] = {}
    admin_lines: list[str] = []
    pub_lines: list[str] = []
    lessons_list: list[str] = []
    idx_set = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX"}

    for r in rows:
        cid, src_t, sym, strike, opt_t, exp, lot, spot_e, entry_p, sl_p, t1_p, t2_p, pat, reason_txt, is_est, gate_st, prev_cls, prev_hi = r
        ltp, hi = _fetch_option_ltp_and_high(sym, exp, strike, opt_t)
        est_tag = ""
        if ltp <= 0:
            y_sym = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "FINNIFTY": "NIFTY_FIN_SERVICE.NS", "MIDCPNIFTY": "^NSEMDCP50", "SENSEX": "^BSESN"}.get(sym, sym)
            q_s = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(y_sym)
            if q_s and float(q_s.get("price") or 0) > 0:
                sp_now = float(q_s["price"])
                try:
                    d_left = max(1, (datetime.strptime(exp, "%d-%b-%Y").date() - datetime.now(IST).date()).days)
                except Exception:
                    d_left = 5
                ltp = round(_bs_option_price(sp_now, float(strike), d_left, 14.0 if sym in idx_set else 24.0, opt_t), 2)
                hi = max(float(prev_hi or entry_p), ltp)
                est_tag = " <i>(Est. EOD)</i>"
            else:
                ltp = float(prev_cls or entry_p)
                hi = max(float(prev_hi or entry_p), ltp)
                est_tag = " <i>(Cached)</i>"

        max_hi = max(float(prev_hi or entry_p), float(hi or ltp), ltp)
        pnl_pct = ((ltp - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0
        max_hi_pct = ((max_hi - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0
        pnl_inr = (ltp - entry_p) * int(lot or 1)

        if max_hi >= t2_p:
            status, badge, is_win, is_loss = "TARGET2_HIT", "💥 BOOM! TARGET 2 HIT", True, False
            lesson = f"{sym} {opt_t} ({pat}) BOOM T2 (+{max_hi_pct:.0f}%)"
        elif max_hi >= t1_p:
            status, badge, is_win, is_loss = "TARGET1_HIT", "🎯 TARGET 1 HIT", True, False
            lesson = f"{sym} {opt_t} ({pat}) hit T1 (+{max_hi_pct:.0f}%)"
        elif ltp <= sl_p:
            status, badge, is_win, is_loss = "SL_HIT", "🛑 SL HIT", False, True
            lesson = f"{sym} {opt_t} ({pat}) hit SL ({pnl_pct:.1f}%)"
        else:
            status, badge, is_win, is_loss = "EXPIRED_FLAT", "⚪ OPEN / FLAT", False, False
            lesson = f"{sym} {opt_t} closed {pnl_pct:+.1f}% (Day Hi +{max_hi_pct:.1f}%)"

        lessons_list.append(f"• {lesson}")
        with DB_LOCK:
            conn.execute(
                """
                UPDATE fno_calls_history
                SET status = ?, close_premium = ?, max_high_premium = ?, pnl_pct = ?, max_high_pct = ?, pnl_inr = ?, lesson = ?
                WHERE id = ?
                """,
                (status, ltp, max_hi, round(pnl_pct, 2), round(max_hi_pct, 2), round(pnl_inr, 0), lesson, cid),
            )

        pat_key = f"pat:{(pat or 'general').split('(')[0].strip().lower()[:30]}"
        pat_stats.setdefault(pat_key, [0, 0])
        if is_win:
            wins += 1
            pat_stats[pat_key][0] += 1
            if opt_t == "CE": ce_w += 1
            else: pe_w += 1
            if sym in idx_set: idx_w += 1
            else: stk_w += 1
        elif is_loss:
            losses += 1
            pat_stats[pat_key][1] += 1
            if opt_t == "CE": ce_l += 1
            else: pe_l += 1
            if sym in idx_set: idx_l += 1
            else: stk_l += 1
        else:
            flats += 1

        cmp_lnk = _fno_live_compare_link(sym, exp, float(strike), opt_t)
        why_lbl = "🟢 Bullish:" if opt_t == "CE" else "🔴 Bearish:"
        short_rsn = html.escape((reason_txt or pat or "Technical + OI setup")[:110])

        if gate_st == "LIVE_SENT":
            total_pnl_inr_live += pnl_inr
            if is_win: pub_wins += 1
            elif is_loss: pub_losses += 1
            else: pub_flats += 1
            pub_lines.append(
                f"• <b>{sym} {strike:,.0f} {opt_t}</b> [{src_t} • Exp {exp}]\n"
                f"  {badge}{est_tag} | Entry: ₹{entry_p:,.1f} → Close: ₹{ltp:,.1f} (<b>{pnl_pct:+.1f}%</b>)\n"
                f"  🚀 <b>Day High:</b> ₹{max_hi:,.1f} (<b>+{max_hi_pct:.1f}%</b>) | 1 Lot: <b>₹{pnl_inr:+,.0f}</b>\n"
                f"  {why_lbl} {short_rsn}\n"
                f"  {cmp_lnk}"
            )

        g_icon = "🛡️" if gate_st != "LIVE_SENT" else "•"
        admin_lines.append(
            f"{g_icon} <b>{sym} {strike:,.0f} {opt_t}</b> [{src_t}] {badge}{est_tag}\n"
            f"   ₹{entry_p:,.1f} → ₹{ltp:,.1f} (<b>{pnl_pct:+.1f}%</b> | Hi +{max_hi_pct:.1f}% | 1 Lot: <b>₹{pnl_inr:+,.0f}</b>)"
        )

    # Update learned F&O weights in bot_state (light capped -6..+6)
    weights = {}
    try:
        with DB_LOCK:
            raw_w = get_state(conn, "fno_ai_weights", "{}") or "{}"
            weights = json.loads(raw_w) if raw_w.startswith("{") else {}
            for pk, (pw, pl) in pat_stats.items():
                cur = int(weights.get(pk, 0))
                if pw > pl:
                    cur = min(6, cur + 1)
                elif pl > pw:
                    cur = max(-6, cur - 1)
                weights[pk] = cur
            if ce_w + ce_l > 0:
                weights["opt:CE"] = max(-4, min(4, int(weights.get("opt:CE", 0)) + (1 if ce_w > ce_l else -1 if ce_l > ce_w else 0)))
            if pe_w + pe_l > 0:
                weights["opt:PE"] = max(-4, min(4, int(weights.get("opt:PE", 0)) + (1 if pe_w > pe_l else -1 if pe_l > pe_w else 0)))
            set_state(conn, "fno_ai_weights", json.dumps(weights))
            conn.commit()
    except Exception:
        pass

    # 1) PUBLIC F&O PERFORMANCE REPORT (sent to ALL subscribers!)
    pub_dec = pub_wins + pub_losses
    pub_wr = (pub_wins / pub_dec * 100.0) if pub_dec > 0 else 0.0
    public_report = (
        f"🎯 <b>DAILY F&O PERFORMANCE REPORT ({fmt_short_date(target_date)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>Live Calls:</b> {len(pub_lines)} | <b>Win:</b> {pub_wins} | <b>SL:</b> {pub_losses} | <b>Flat:</b> {pub_flats} | <b>Win Rate:</b> {pub_wr:.0f}%\n"
        f"💰 <b>Total 1-Lot Net P&L:</b> <b>₹{total_pnl_inr_live:+,.0f}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        + ("\n\n".join(pub_lines[:8]) if pub_lines else "• Aaj koi verified live F&O call broadcast nahi hua.")
        + "\n\n⚠️ <i>SEBI Warning: Research performance tracking hai, financial advice nahi. Broker app me exact LTP verify karein.</i>"
    )

    # 2) ADMIN-ONLY F&O AI LEARNING REPORT
    tot_dec = wins + losses
    wr = (wins / tot_dec * 100.0) if tot_dec > 0 else 0.0
    admin_report = (
        f"🧠 <b>F&O AI LEARNING REPORT — ADMIN ONLY ({fmt_short_date(target_date)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>All Calls:</b> {len(rows)} (Live: {len(pub_lines)} | Blocked 🛡️: {len(rows) - len(pub_lines)})\n"
        f"🏆 <b>Win:</b> {wins} | <b>SL:</b> {losses} | <b>Flat:</b> {flats} | <b>Win Rate:</b> {wr:.0f}%\n"
        f"💰 <b>Live 1-Lot Net P&L:</b> <b>₹{total_pnl_inr_live:+,.0f}</b>\n"
        f"📈 <b>Breakdown:</b> CE {ce_w}W/{ce_l}L • PE {pe_w}W/{pe_l}L | Index {idx_w}W/{idx_l}L • Stock {stk_w}W/{stk_l}L\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        + "\n".join(admin_lines[:10])
        + "\n\n📝 <b>Today's Lessons:</b>\n" + "\n".join(lessons_list[:6])
        + f"\n\n⚙️ <b>Updated AI Weights:</b> <code>{html.escape(json.dumps(weights)[:220])}</code>"
    )

    if send_admin_summary:
        # Broadcast PUBLIC performance report to ALL subscribers (only when at least 1 live call occurred)
        if pub_lines and subs:
            broadcast_to_subscribers(conn, subs, public_report)
        # Send AI LEARNING report to ADMIN ONLY
        for _acid in ADMIN_CHAT_IDS:
            send_telegram_text(_acid, admin_report)
    return admin_report if return_admin else public_report



THREE_WINDOW_GUIDE = (
    "\n\n🕒 <b>Daily 3-Window Picks System (IST):</b>\n"
    "• <b>9:08 AM:</b> Pre-Open Radar (overnight 75+ news watch — entry nahi)\n"
    "• <b>9:35 AM:</b> Final Live Picks (15-min ORB settled + real NSE price)\n"
    "• <b>3:10 PM:</b> Late-Day / BTST (sirf agar 12–3 PM me fresh non-exhausted news aaye)"
)


def send_908am_preopen_radar(conn: sqlite3.Connection, subs: list[dict]) -> None:
    """Window 1 (9:08 AM IST): Flags overnight 75+ news stocks before bell with Max Gap-Up ceiling."""
    cutoff = int(time.time()) - (20 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT company_name, ticker, score, summary_hinglish
            FROM digest_queue
            WHERE created_at >= ? AND score >= 75
              AND LOWER(company_name) NOT IN ('not mentioned', 'unknown', 'n/a', 'none', 'macro')
            ORDER BY score DESC LIMIT 10
            """,
            (cutoff,),
        ).fetchall()
    seen: set[str] = set()
    lines: list[str] = []
    for cn, tk, sc, summ in rows:
        tk_u = (tk or "").strip().upper()
        if not tk_u or tk_u in seen:
            continue
        low_s = (summ or "").lower()
        if any(k in low_s for k in ("bonus allotment", "allotted bonus", "ex-bonus")):
            continue
        seen.add(tk_u)
        summ_c = re.sub(r"\s+", " ", summ or "")[:115]
        lines.append(f"• <b>{html.escape(cn)}</b> (<code>{html.escape(tk_u)}</code> | <b>+{sc}</b>) — {html.escape(summ_c)}")
        if len(lines) >= 5:
            break
    today_lbl = datetime.now(IST).strftime("%d %b %Y")
    if not lines:
        broadcast_to_subscribers(
            conn, subs,
            f"👀 <b>PRE-OPEN RADAR ({today_lbl} • 9:08 AM)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"ℹ️ Aaj overnight koi <b>75+</b> non-bonus qualifying news stock fetch nahi hua.\n"
            f"⏳ Final live delivery picks scan <b>9:35 AM IST</b> par aayega!"
            + THREE_WINDOW_GUIDE,
        )
        return
    msg = (
        f"👀 <b>PRE-OPEN RADAR — OVERNIGHT 75+ NEWS ({today_lbl} • 9:08 AM)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"<i>Yeh sirf watchlist alert hai (final Entry/SL/Target list <b>9:35 AM IST</b> par aayegi — niche khulne ya gap-down wale stocks automatic filter honge!).</i>\n\n"
        + "\n\n".join(lines)
        + "\n\n⚠️ <b>Rule:</b> Agar koi stock <b>+4.5% se upar</b> gap-up khule to chase mat karna!"
        + THREE_WINDOW_GUIDE
    )
    broadcast_to_subscribers(conn, subs, msg)


def send_310pm_btst_picks(conn: sqlite3.Connection, subs: list[dict]) -> None:
    """Window 3 (3:10 PM IST): 1-2 fresh afternoon (12:00-3:05 PM) news picks ONLY if rally is NOT already exhausted!"""
    now_ts = int(time.time())
    cutoff_3h = now_ts - int(3.5 * 3600)
    cutoff_7d = now_ts - (7 * 86400)
    with DB_LOCK:
        recent_syms = {r[0].upper() for r in conn.execute("SELECT DISTINCT symbol FROM stock_picks_history WHERE created_at >= ?", (cutoff_7d,)).fetchall()}
        rows = conn.execute(
            """
            SELECT company_name, ticker, market_cap, category, score, summary_hinglish
            FROM digest_queue
            WHERE created_at >= ? AND score >= 68
              AND LOWER(company_name) NOT IN ('not mentioned', 'unknown', 'n/a', 'none', 'macro')
            ORDER BY score DESC LIMIT 12
            """,
            (cutoff_3h,),
        ).fetchall()
    picks: list[str] = []
    seen: set[str] = set()
    for cn, tk, mcap, cat, sc, summ in rows:
        sym = re.sub(r"[^A-Z0-9]", "", (tk or "").upper())
        if not sym or sym in seen or sym in recent_syms or sym in ("NA", "NONE", "MACRO"):
            continue
        low_s = (summ or "").lower()
        if any(k in low_s for k in ("bonus allotment", "allotted bonus", "ex-bonus")):
            continue
        seen.add(sym)
        live_q = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(f"{sym}.NS")
        tech = compute_technical_profile(sym)
        if not live_q or not tech or float(live_q.get("price") or 0) <= 5:
            continue
        cmp_p = float(live_q["price"])
        day_pct = float(live_q.get("pct") or 0.0)
        # Strict Anti-Exhaustion Check: skip if stock ALREADY rallied +6%+ today or overbought RSI!
        if day_pct < -1.5 or day_pct > 6.0 or float(tech.get("rsi14") or 50) >= 66.0 or float(tech.get("vol_ratio") or 1.0) < 1.05:
            continue
        tgt, sl = compute_target_sl(cmp_p, tech, "Short-Term")
        tgt_pct = ((tgt - cmp_p) / cmp_p) * 100.0
        sl_pct = ((sl - cmp_p) / cmp_p) * 100.0
        picks.append(
            f"{len(picks)+1}. 🟢 <b>{html.escape(cn)}</b> (<code>{sym}</code> • {html.escape(mcap or 'Mid Cap')})\n"
            f"   💰 Live Entry: <b>₹{cmp_p:,.2f}</b> (Today {day_pct:+.1f}%) | 🎯 Target: <b>₹{tgt:,.2f}</b> (+{tgt_pct:.1f}%) | 🛑 SL: <b>₹{sl:,.2f}</b> ({sl_pct:.1f}%)\n"
            f"   📊 RSI {tech['rsi14']} • Vol {tech['vol_ratio']}x • Score: <b>+{sc}</b>\n"
            f"   📝 <i>{html.escape(' '.join((summ or '').split())[:140])}</i>"
        )
        if len(picks) >= 2:
            break
    today_lbl = datetime.now(IST).strftime("%d %b %Y")
    if not picks:
        broadcast_to_subscribers(
            conn, subs,
            f"🌆 <b>LATE-DAY / BTST SCAN ({today_lbl} • 3:10 PM)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"ℹ️ Aaj <b>12:00–3:05 PM</b> me koi fresh non-exhausted BTST stock fetch nahi hua (already rallied/risky setups filter out kiye gaye).\n"
            f"📊 <b>4:00 PM IST:</b> Daily Stock Report • <b>4:10 PM IST:</b> Daily F&O Report!"
            + THREE_WINDOW_GUIDE,
        )
        return
    msg = (
        f"🌆 <b>LATE-DAY / BTST PICKS ({today_lbl} • 3:10 PM)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"<i>12:00–3:05 PM ki fresh news jinme rally abhi exhaust nahi hui hai (next-day follow-through setup):</i>\n\n"
        + "\n\n".join(picks)
        + THREE_WINDOW_GUIDE
        + "\n\n⚠️ <i>SEBI Warning: Research setup hai, strict SL follow karein.</i>"
    )
    broadcast_to_subscribers(conn, subs, msg)


def send_daily_top_picks(conn: sqlite3.Connection, chat_id: str, lookback_hours: int = 36) -> None:
    """Sends ONLY Today's Clean Top Picks — zero monthly/yesterday clutter mixed in."""
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    today_lbl = datetime.now(IST).strftime("%d %b %Y")
    picks = build_daily_top_picks(conn, lookback_hours=lookback_hours)
    if not picks:
        send_telegram_text(
            chat_id,
            f"⚡ <b>DAILY PICKS SCAN ({today_lbl} • 9:35 AM)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"ℹ️ Aaj abhi koi high-conviction anti-FOMO stock qualify nahi hua (gap-down / already spiked / bonus stocks auto-filter kiye gaye).\n"
            f"⏳ Agla fresh scan <b>3:10 PM IST</b> par aayega!"
            + THREE_WINDOW_GUIDE,
        )
        return

    with DB_LOCK:
        conn.execute("INSERT OR IGNORE INTO user_pick_receipts (chat_id, pick_date) VALUES (?, ?)", (chat_id, today_str))
        conn.commit()

    def _fmt(items: list[dict]) -> str:
        out = []
        for i, p in enumerate(items, 1):
            tgt_pct = ((p["target_price"] - p["entry_price"]) / p["entry_price"] * 100.0) if p["entry_price"] else 0
            sl_pct = ((p["sl_price"] - p["entry_price"]) / p["entry_price"] * 100.0) if p["entry_price"] else 0
            out.append(
                f"{i}. 🟢 <b>{html.escape(p['company_name'])}</b> (<code>{html.escape(p['symbol'])}</code> • {html.escape(p['market_cap'])})\n"
                f"   💰 Entry: <b>₹{p['entry_price']:,.2f}</b> | 🎯 Target: <b>₹{p['target_price']:,.2f}</b> (+{tgt_pct:.1f}%) | 🛑 SL: <b>₹{p['sl_price']:,.2f}</b> ({sl_pct:.1f}%)\n"
                f"   ⏱ {html.escape(p['timeframe_label'])} • Score: <b>+{p['impact_score']}</b>\n"
                f"   📝 <i>{html.escape(p['reason'])}</i>"
            )
        return "\n\n".join(out)

    st_list = [p for p in picks if p["horizon_type"] == "Short-Term"]
    lt_list = [p for p in picks if p["horizon_type"] == "Long-Term"]

    if st_list:
        send_telegram_text(chat_id, f"⚡ <b>TODAY'S SHORT-TERM PICKS ({today_lbl})</b>\n━━━━━━━━━━━━━━━━━━\n\n" + _fmt(st_list))
    try:
        fno_p = None  # Option Chain tips disabled per user request (replaced by Big F&O News Siren Alert)
        if fno_p:
            send_telegram_text(chat_id, format_daily_fno_pick_card(fno_p).strip())
    except Exception:
        pass

    footer = THREE_WINDOW_GUIDE + "\n\n⚠️ <i>SEBI Warning: Yeh sirf live news & technical/fundamental AI research hai, SEBI-registered advice nahi. Stop-Loss zaroor lagayein.</i>"
    kb = {
        "inline_keyboard": [
            [
                {"text": "🔍 Live Status (Today)", "callback_data": "perf:today"},
                {"text": "📊 Performance Hub", "callback_data": "menu:perf_hub"},
            ]
        ]
    }
    if lt_list:
        send_telegram_text(chat_id, f"💎 <b>TODAY'S LONG-TERM PICKS ({today_lbl})</b>\n━━━━━━━━━━━━━━━━━━\n\n" + _fmt(lt_list) + footer, reply_markup=kb)
    else:
        send_telegram_text(chat_id, "📊 Aaj ke picks ka live status ya purana record dekhne ke liye niche tap karein:" + footer, reply_markup=kb)


def send_performance_hub(chat_id: str) -> None:
    msg = (
        "📊 <b>PERFORMANCE HUB (Clean & Separated)</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Har report alag hai — exact <b>Pick Date</b>, <b>Entry → Peak/Now</b> aur <b>Hit Date</b> ke saath:"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": "📅 Today's Picks (Live / 4 PM)", "callback_data": "perf:today"},
                {"text": "⏮️ Yesterday's Picks", "callback_data": "perf:yesterday"},
            ],
            [
                {"text": "📆 Weekly (Day-by-Day)", "callback_data": "perf:weekly"},
                {"text": "🗓️ Monthly Recap (Timeline)", "callback_data": "perf:monthly"},
            ],
            [{"text": "🏠 Main Menu", "callback_data": "menu:home"}],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=kb)


def send_daily_4pm_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    """ONLY Today's Picks Performance — shows Entry -> Now %, Day High %, and Status."""
    refresh_open_picks_performance(conn)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    today_lbl = datetime.now(IST).strftime("%d %b %Y")
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT symbol, horizon_type, entry_price, target_price, last_price, pct_change,
                   COALESCE(day_high_pct, pct_change), status
            FROM stock_picks_history WHERE pick_date = ? ORDER BY pct_change DESC
            """,
            (today_str,),
        ).fetchall()
    if not rows:
        if chat_id:
            send_telegram_text(chat_id, f"📅 Aaj ({today_lbl}) ki koi picks list abhi save nahi hui hai.")
        return

    hits = sum(1 for r in rows if r[7] == "TARGET_HIT")
    sls = sum(1 for r in rows if r[7] == "SL_HIT")
    lines = []
    for sym, htype, entry, tgt, last_p, pct, hi_pct, st in rows:
        tag = "ST" if htype == "Short-Term" else "LT"
        tgt_pct = ((tgt - entry) / entry * 100.0) if entry else 0.0
        extra = f" | 🚀 Day High: <b>+{max(hi_pct, pct):.1f}%</b> (Tgt +{tgt_pct:.1f}%)" if st == "TARGET_HIT" else f" | High: +{max(hi_pct, pct):.1f}%"
        lines.append(f"• <b>{html.escape(sym)}</b> ({tag}): ₹{entry:,.1f} → ₹{last_p:,.1f} (<b>{pct:+.1f}%</b>){extra}\n   {status_badge(st)}")

    msg = (
        f"🌆 <b>TODAY'S PICKS REPORT — {today_lbl}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Summary: <b>{len(rows)} Picks</b> | 💥 Target Hit: <b>{hits}</b> | 🛑 SL Hit: <b>{sls}</b>\n\n"
        + "\n".join(lines)[:3300]
        + ""  # Option Chain tip report disabled per user request
        + "\n\n⚠️ <i>Yeh live performance tracking hai, SEBI advice nahi.</i>"
    )
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


def send_yesterday_picks_report(conn: sqlite3.Connection, chat_id: str) -> None:
    """ONLY Previous Trading Day's Picks — shows Entry -> Now %, Peak % + Date, Hit Date."""
    refresh_open_picks_performance(conn)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    with DB_LOCK:
        prev_row = conn.execute(
            "SELECT DISTINCT pick_date FROM stock_picks_history WHERE pick_date < ? ORDER BY pick_date DESC LIMIT 1",
            (today_str,),
        ).fetchone()
    if not prev_row:
        send_telegram_text(chat_id, "⏮️ Abhi pichle trading day ka koi saved record nahi hai.")
        return
    pdate = prev_row[0]
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT symbol, horizon_type, entry_price, last_price, pct_change,
                   COALESCE(peak_pct, pct_change), COALESCE(peak_date, pick_date),
                   status, COALESCE(hit_date, ''), COALESCE(days_to_hit, -1)
            FROM stock_picks_history WHERE pick_date = ? ORDER BY peak_pct DESC
            """,
            (pdate,),
        ).fetchall()

    lines = []
    for sym, htype, entry, last_p, pct, pk_pct, pk_dt, st, hit_dt, d_hit in rows:
        tag = "ST" if htype == "Short-Term" else "LT"
        when_txt = f" on {fmt_short_date(hit_dt)} ({'Same Day' if d_hit == 0 else f'{d_hit}d'})" if hit_dt else f" (Peak +{pk_pct:.1f}% on {fmt_short_date(pk_dt)})"
        lines.append(
            f"• <b>{html.escape(sym)}</b> ({tag}): ₹{entry:,.1f} → ₹{last_p:,.1f} (<b>{pct:+.1f}%</b>)\n"
            f"   {status_badge(st)}{when_txt}"
        )
    msg = (
        f"⏮️ <b>PREVIOUS LIST REPORT ({fmt_short_date(pdate)})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines)[:3600]
    )
    send_telegram_text(chat_id, msg)


def send_weekly_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    """Last 7 Days Report — GROUPED DAY-BY-DAY so you clearly see kab kaunsa stock diya aur kab kitna bada!"""
    refresh_open_picks_performance(conn)
    cutoff = int(time.time()) - (7 * 86400)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT pick_date, symbol, horizon_type, entry_price, last_price, pct_change,
                   COALESCE(peak_pct, pct_change), COALESCE(peak_date, pick_date),
                   status, COALESCE(hit_date, ''), COALESCE(days_to_hit, -1)
            FROM stock_picks_history WHERE created_at >= ?
            ORDER BY pick_date DESC, pct_change DESC
            """,
            (cutoff,),
        ).fetchall()
    if not rows:
        if chat_id:
            send_telegram_text(chat_id, "📆 Pichle 7 dino me koi saved picks nahi mile.")
        return

    t_hits = sum(1 for r in rows if r[8] == "TARGET_HIT")
    sl_hits = sum(1 for r in rows if r[8] == "SL_HIT")
    in_profit = sum(1 for r in rows if r[8] not in ("TARGET_HIT", "SL_HIT") and r[5] > 0)
    closed = t_hits + sl_hits
    wr_txt = f"{(t_hits / closed * 100):.0f}%" if closed > 0 else "N/A"

    grouped: dict[str, list] = {}
    for r in rows:
        grouped.setdefault(r[0], []).append(r)

    sections = []
    for pdate, items in list(grouped.items())[:7]:
        sec_lines = [f"📅 <b>{fmt_short_date(pdate)} Picks:</b>"]
        for _, sym, htype, entry, last_p, pct, pk_pct, pk_dt, st, hit_dt, d_hit in items[:6]:
            if st == "TARGET_HIT":
                note = f"💥 Hit {fmt_short_date(hit_dt)} ({'0d' if d_hit <= 0 else f'{d_hit}d'})"
            elif st == "SL_HIT":
                note = f"🛑 SL {fmt_short_date(hit_dt)}"
            else:
                note = f"Peak +{pk_pct:.1f}% ({fmt_short_date(pk_dt)})"
            sec_lines.append(f"  • <b>{html.escape(sym)}</b>: ₹{entry:,.0f}→₹{last_p:,.0f} (<b>{pct:+.1f}%</b>) • {note}")
        sections.append("\n".join(sec_lines))

    msg = (
        f"📆 <b>WEEKLY PERFORMANCE — DAY-BY-DAY (Last 7D)</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• Total: <b>{len(rows)}</b> | 💥 Target Hit: <b>{t_hits}</b> | 🛑 SL Hit: <b>{sl_hits}</b> | Win Rate: <b>{wr_txt}</b>\n"
        f"• 🟢 Open in Profit: <b>{in_profit}</b>\n\n"
        + "\n\n".join(sections)[:3400]
    )
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


def send_monthly_report(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    """Month-to-Date Clean Timeline Recap — exact Pick Date, Entry -> Exit/Now, Peak Date & Hit Date."""
    refresh_open_picks_performance(conn)
    now_ist = datetime.now(IST)
    month_prefix = now_ist.strftime("%Y-%m")
    month_lbl = now_ist.strftime("%B %Y")
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT pick_date, symbol, horizon_type, entry_price, last_price, pct_change,
                   COALESCE(peak_pct, pct_change), COALESCE(peak_date, pick_date),
                   status, COALESCE(hit_date, ''), COALESCE(days_to_hit, -1)
            FROM stock_picks_history WHERE pick_date LIKE ?
            ORDER BY pick_date ASC, pct_change DESC
            """,
            (f"{month_prefix}%",),
        ).fetchall()
    if not rows:
        if chat_id:
            send_telegram_text(chat_id, f"🗓️ {month_lbl} me abhi tak koi picks record nahi hue hain.")
        return

    t_hits = [r for r in rows if r[8] == "TARGET_HIT"]
    sl_hits = [r for r in rows if r[8] == "SL_HIT"]
    open_pos = [r for r in rows if r[8] not in ("TARGET_HIT", "SL_HIT") and r[5] > 0]
    closed = len(t_hits) + len(sl_hits)
    win_rate = f"{(len(t_hits) / closed * 100):.0f}%" if closed else "N/A"
    avg_win = (sum(r[5] for r in t_hits) / len(t_hits)) if t_hits else 0.0
    best = max(rows, key=lambda r: max(r[5], r[6]))

    winner_lines = []
    for r in sorted(t_hits, key=lambda x: x[0], reverse=True)[:10]:
        pdate, sym, _, entry, last_p, pct, pk_pct, _, _, hit_dt, d_hit = r
        dur = "Same Day" if d_hit <= 0 else f"{d_hit}d"
        winner_lines.append(
            f"• <b>{fmt_short_date(pdate)}</b> | <b>{html.escape(sym)}</b>: ₹{entry:,.0f}→₹{last_p:,.0f} (<b>{pct:+.1f}%</b>) • 💥 Hit {fmt_short_date(hit_dt)} ({dur})"
        )

    sl_lines = []
    for r in sorted(sl_hits, key=lambda x: x[0], reverse=True)[:6]:
        pdate, sym, _, entry, last_p, pct, _, _, _, hit_dt, _ = r
        sl_lines.append(
            f"• <b>{fmt_short_date(pdate)}</b> | <b>{html.escape(sym)}</b>: ₹{entry:,.0f}→₹{last_p:,.0f} (<b>{pct:+.1f}%</b>) • 🛑 SL {fmt_short_date(hit_dt)}"
        )

    open_lines = []
    for r in sorted(open_pos, key=lambda x: x[5], reverse=True)[:6]:
        pdate, sym, _, entry, last_p, pct, pk_pct, pk_dt, _, _, _ = r
        open_lines.append(
            f"• <b>{fmt_short_date(pdate)}</b> | <b>{html.escape(sym)}</b>: ₹{entry:,.0f}→₹{last_p:,.0f} (<b>{pct:+.1f}%</b>, Peak +{pk_pct:.1f}% on {fmt_short_date(pk_dt)})"
        )

    parts = [
        f"🗓️ <b>MONTHLY PERFORMANCE RECAP — {month_lbl}</b>",
        "━━━━━━━━━━━━━━━━━━",
        f"• Total Picks: <b>{len(rows)}</b> | Closed: <b>{closed}</b> | Win Rate: <b>{win_rate}</b>",
        f"• 💥 Target Hit: <b>{len(t_hits)}</b> (Avg <b>+{avg_win:.1f}%</b>) | 🛑 SL Hit: <b>{len(sl_hits)}</b> | 🟢 Open Profit: <b>{len(open_pos)}</b>",
        f"• 🏆 Best Mover: <b>{html.escape(best[1])}</b> (Picked {fmt_short_date(best[0])}, Peak <b>+{max(best[5], best[6]):.1f}%</b> on {fmt_short_date(best[7])})",
    ]
    if winner_lines:
        parts.append("\n<b>💥 Target Hit Timeline:</b>\n" + "\n".join(winner_lines))
    if open_lines:
        parts.append("\n<b>🟢 Top Open Movers:</b>\n" + "\n".join(open_lines))
    if sl_lines:
        parts.append("\n<b>🛑 Stop-Loss Hit Timeline:</b>\n" + "\n".join(sl_lines))

    msg = "\n".join(parts)[:3800]
    if chat_id:
        send_telegram_text(chat_id, msg)
    elif subs:
        broadcast_to_subscribers(conn, subs, msg)


# ---------------------------------------------------------------------------
# Clean Market Newspaper (Zero "Digest" Wording!)
# ---------------------------------------------------------------------------

def _get_clean_newspaper_rows(conn: sqlite3.Connection, chat_id: str | None, mode: str) -> list[tuple]:
    cutoff = int(time.time()) - 86400
    with DB_LOCK:
        if mode == "pos":
            rows = conn.execute(
                "SELECT company_name, ticker, score, summary_hinglish, published_ist, link FROM digest_queue WHERE created_at >= ? AND score >= 25 ORDER BY score DESC, created_at DESC",
                (cutoff,),
            ).fetchall()
        elif mode == "neg":
            rows = conn.execute(
                "SELECT company_name, ticker, score, summary_hinglish, published_ist, link FROM digest_queue WHERE created_at >= ? AND score <= -25 ORDER BY score ASC, created_at DESC",
                (cutoff,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT company_name, ticker, score, summary_hinglish, published_ist, link FROM digest_queue WHERE created_at >= ? ORDER BY ABS(score) DESC, created_at DESC",
                (cutoff,),
            ).fetchall()

    if mode == "wl" and chat_id:
        pref = get_subscriber_pref(conn, chat_id)
        rows = [r for r in rows if matches_watchlist(pref["watchlist"], r[0], r[1], r[3])]

    cleaned: list[tuple] = []
    seen_keys: set[str] = set()
    for r in rows:
        cname, sym = (r[0] or "").strip(), (r[1] or "").strip()
        if not cname or cname.lower() in ("not mentioned", "unknown", "n/a", "none", "macro"):
            continue
        dedup_k = re.sub(r"[^a-z0-9]", "", (sym if sym.lower() not in ("not mentioned", "n/a", "none", "") else cname).lower())[:14]
        if dedup_k and dedup_k in seen_keys:
            continue
        if dedup_k:
            seen_keys.add(dedup_k)
        cleaned.append(r)
    return cleaned


def send_newspaper_card(conn: sqlite3.Connection, chat_id: str | None = None, subs: list[dict] | None = None) -> None:
    total = len(_get_clean_newspaper_rows(conn, chat_id, "all"))
    pos = len(_get_clean_newspaper_rows(conn, chat_id, "pos"))
    neg = len(_get_clean_newspaper_rows(conn, chat_id, "neg"))
    today_lbl = datetime.now(IST).strftime("%d %b %Y")
    msg = (
        f"📰 <b>DEEPX MARKET NEWSPAPER ({today_lbl})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"Pichle 24 ghante me <b>{total}</b> unique verified market news hain:\n"
        f"🟢 Bullish: <b>{pos}</b> | 🔴 Bearish / Risk: <b>{neg}</b>\n\n"
        f"Kaunsa edition padhna hai? <i>(Har edition me Next/Prev page button milega!)</i>"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": f"📰 All News ({total})", "callback_data": "news:all:1"},
                {"text": f"🟢 Bullish Only ({pos})", "callback_data": "news:pos:1"},
            ],
            [
                {"text": f"🔴 Bearish / Red Flags ({neg})", "callback_data": "news:neg:1"},
                {"text": "⭐ Watchlist News", "callback_data": "news:wl:1"},
            ],
        ]
    }
    if chat_id:
        send_telegram_text(chat_id, msg, reply_markup=kb)
    elif subs:
        target_subs = [s for s in subs if s.get("digest_enabled", 1) and not s.get("only_top_picks")]
        broadcast_to_subscribers(conn, target_subs, msg, reply_markup=kb)


def _build_newspaper_pages(rows: list[tuple], title: str, max_chars: int = 3650) -> list[tuple[str, int, int]]:
    """Dynamically packs as many COMPLETE news items as fit per Telegram message (no fixed cap, no mid-word/tag cuts)."""
    total_items = len(rows)
    if total_items == 0:
        return []
    raw_pages: list[tuple[list[str], int, int]] = []
    cur_items: list[str] = []
    cur_len = 0
    page_start = 1
    reserve_header = len(title) + 140

    for idx, (cname, sym, sc, summ, _pub, lnk) in enumerate(rows, 1):
        cn_clean = (cname or "").strip()
        sym_clean = (sym or "").strip()
        s_txt = re.sub(r"\s+", " ", (summ or "").strip())
        # Keep FULL complete summary — never cut mid-sentence!
        dot = "🟢" if sc >= 0 else "🔴"
        ln = f' <a href="{html.escape(lnk, quote=True)}">[Link]</a>' if lnk else ""
        sym_lbl = f"<code>{html.escape(sym_clean)}</code> | " if sym_clean and sym_clean.lower() not in ("not mentioned", "n/a", "none") else ""
        item_html = f"{dot} <b>{html.escape(cn_clean)}</b> ({sym_lbl}<b>{sc:+d}</b>)\n   {html.escape(s_txt)}{ln}"

        add_len = len(item_html) + (2 if cur_items else 0)
        if cur_items and (reserve_header + cur_len + add_len > max_chars):
            raw_pages.append((cur_items, page_start, idx - 1))
            cur_items = [item_html]
            cur_len = len(item_html)
            page_start = idx
        else:
            cur_items.append(item_html)
            cur_len += add_len

    if cur_items:
        raw_pages.append((cur_items, page_start, total_items))

    total_pages = len(raw_pages)
    final_pages: list[tuple[str, int, int]] = []
    for p_num, (items_list, p_start, p_end) in enumerate(raw_pages, 1):
        header = (
            f"<b>{title}</b>\n"
            f"📄 <b>Page {p_num}/{total_pages}</b> • Showing <b>{p_start}–{p_end}</b> of <b>{total_items}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n\n"
        )
        final_pages.append((header + "\n\n".join(items_list), p_start, p_end))
    return final_pages


def send_filtered_newspaper(conn: sqlite3.Connection, chat_id: str, mode: str, page: int = 1, message_id: int | None = None) -> None:
    titles = {
        "pos": "🟢 BULLISH STOCK NEWSPAPER (24h)",
        "neg": "🔴 BEARISH & RED FLAGS NEWSPAPER (24h)",
        "wl": "⭐ WATCHLIST STOCK NEWSPAPER (24h)",
        "all": "📰 TODAY'S MARKET NEWSPAPER (24h)",
    }
    title = titles.get(mode, titles["all"])
    rows = _get_clean_newspaper_rows(conn, chat_id, mode)
    if not rows:
        kb_back = {"inline_keyboard": [[{"text": "📰 Back to Editions", "callback_data": "menu:newspaper"}]]}
        edit_telegram_text(chat_id, message_id, f"<b>{title}</b>\n\nPichle 24 ghante me is filter par koi verified news nahi mili.", reply_markup=kb_back)
        return

    pages = _build_newspaper_pages(rows, title)
    total_pages = len(pages)
    page = max(1, min(total_pages, int(page)))
    text_out, _p_start, _p_end = pages[page - 1]

    nav_row: list[dict] = []
    if page > 1:
        nav_row.append({"text": "⬅️ Prev", "callback_data": f"news:{mode}:{page - 1}"})
    nav_row.append({"text": f"📄 {page}/{total_pages}", "callback_data": "noop"})
    if page < total_pages:
        nav_row.append({"text": "Next ➡️", "callback_data": f"news:{mode}:{page + 1}"})

    kb = {
        "inline_keyboard": [
            nav_row,
            [{"text": "📰 Back to Editions", "callback_data": "menu:newspaper"}],
        ]
    }
    edit_telegram_text(chat_id, message_id, text_out, reply_markup=kb)


# ---------------------------------------------------------------------------
# Clean Menus: Main Dashboard, 6 Smart Scanners & Settings
# ---------------------------------------------------------------------------

def send_main_dashboard(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    wl_count = len(parse_watchlist_entries(pref["watchlist"]))
    mode_txt = "Only Top Picks Mode" if pref.get("only_top_picks") else (f"75+ Smart & Watchlist" if pref["instant_mode"] == "smart" else "All News (25+)")
    msg = (
        f"📊 <b>DeepX Stock News v2.0</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <b>Live 5-Sec Exchange Radar Active</b>\n"
        f"• <b>Alert Mode:</b> {mode_txt} | <b>Cap:</b> {pref['instant_cap'].upper()}\n"
        f"• <b>Watchlist:</b> {wl_count} stocks | <b>8:30 PM Newspaper:</b> {'ON' if pref['digest_enabled'] else 'OFF'}\n\n"
        f"💬 <b>Seedhe Type Karein:</b>\n"
        f"• Koi bhi stock naam (<i>\"TCS\"</i>, <i>\"Tata Power buy karu?\"</i>, <i>\"TCS vs Infosys\"</i>)\n"
        f"• Watchlist / Alert (<i>\"HDFC add karo\"</i>, <i>\"Alert TCS 4200\"</i>)"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "🔔 All Alerts ON (75+ Impact & Watchlist)", "callback_data": "pref:mode_default65"}],
            [{"text": "🎯 F&O Budget Setup (Ask Budget)", "callback_data": "scan:fno_budget_ask"}],
            [
                {"text": "🎯 Today's Top Picks", "callback_data": "menu:top_picks"},
                {"text": "📊 Performance Hub", "callback_data": "menu:perf_hub"},
            ],
            [
                {"text": f"⭐ My Watchlist ({wl_count})", "callback_data": "menu:watchlist"},
                {"text": "📰 Market Newspaper", "callback_data": "menu:newspaper"},
            ],
            [
                {"text": "🔍 Smart Scanners (6 Live)", "callback_data": "menu:scanners"},
                {"text": "⚙️ Settings", "callback_data": "menu:settings"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=kb)



# ---------------------------------------------------------------------------
# F&O Catalyst + Budget Engine & Scored Institutional Bulk/Block Deals
# ---------------------------------------------------------------------------

FNO_LOT_SIZES = {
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

FNO_SCAN_UNIVERSE = [
    "NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX",
    "SBIN", "BEL", "RELIANCE", "ZYDUSLIFE", "SUNPHARMA", "TATAMOTORS",
    "ICICIBANK", "AXISBANK", "INFY", "TATASTEEL", "HAL", "PFC", "BPCL",
    "NTPC", "CIPLA", "BHEL", "DLF", "HINDALCO", "COALINDIA", "LT",
]

INSTITUTIONAL_KEYWORDS = (
    "bofa", "bank of america", "goldman", "morgan stanley", "jpmorgan", "jp morgan",
    "citigroup", "citibank", "vanguard", "blackrock", "fidelity", "societe generale",
    "ubs ", "hsbc", "nomura", "clsa", "macquarie", "bnp paribas", "barclays",
    "mutual fund", "hdfc mf", "sbi mf", "icici pru", "nippon", "axis mutual",
    "kotak mahindra", "quant mutual", "dsp ", "mirae", "aditya birla", "motilal",
    "amc", "life insurance", "lic", "sovereign", "abu dhabi", "gic ", "temasek",
    "norwegian", "norges", "copthall", "marshall wace", "smallcap world",
)


def parse_budget_inr(text: str) -> float | None:
    """Parses budgets in any Indian style: '5k', '50 k', '50000', '50 thousand', '1.5 lakh', '₹20,000'."""
    if not text:
        return None
    low = text.lower().replace(",", "").replace("₹", " ").replace("rs.", " ").replace("rs ", " ").replace("inr", " ")
    # Priority 1: explicit lakh/lac
    m_lac = re.search(r"(\d+(?:\.\d+)?)\s*(?:lakh|lakhs|lac|lacs)\b", low)
    if m_lac:
        return float(m_lac.group(1)) * 100000.0
    # Priority 2: explicit k / thousand
    m_k = re.search(r"(\d+(?:\.\d+)?)\s*(?:k|thousand|hazar|hazaar)\b", low)
    if m_k:
        return float(m_k.group(1)) * 1000.0
    # Priority 3: plain number >= 1000
    m_n = re.search(r"\b(\d{4,8}(?:\.\d+)?)\b", low)
    if m_n:
        return float(m_n.group(1))
    return None


_LIVE_LOT_CACHE: dict[str, tuple[int, float]] = {}


def fetch_nse_live_lot_size(sym: str) -> int:
    """Fetches current live F&O lot size from NSE (cached 24h); falls back to FNO_LOT_SIZES."""
    s = sym.strip().upper()
    cached = _LIVE_LOT_CACHE.get(s)
    if cached and (time.time() - cached[1]) < 86400:
        return cached[0]
    try:
        headers = {
            **HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            "Referer": f"https://www.nseindia.com/get-quotes/derivatives?symbol={quote_plus(s)}",
        }
        r = _NSE_SESSION.get(f"https://www.nseindia.com/api/quote-derivative?symbol={quote_plus(s)}", headers=headers, timeout=6)
        if r.status_code in (401, 403):
            _NSE_SESSION.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=5)
            r = _NSE_SESSION.get(f"https://www.nseindia.com/api/quote-derivative?symbol={quote_plus(s)}", headers=headers, timeout=6)
        if r.status_code == 200:
            stocks = (r.json().get("stocks") or [])
            for st in stocks:
                lot_v = int((st.get("metadata") or {}).get("marketLot") or (st.get("marketDeptOrderBook", {}).get("tradeInfo", {}).get("marketLot")) or 0)
                if lot_v > 0:
                    if len(_LIVE_LOT_CACHE) > 80:
                        _LIVE_LOT_CACHE.clear()
                    _LIVE_LOT_CACHE[s] = (lot_v, time.time())
                    return lot_v
    except Exception:
        pass
    return FNO_LOT_SIZES.get(s, 500)


def fetch_nse_live_equity_quote(symbol_base: str) -> dict | None:
    """Fetches true real-time LTP & % change directly from NSE (zero 15-min Yahoo delay)."""
    sym = re.sub(r"\.(NS|BO)$", "", (symbol_base or "").upper().strip())
    if not sym or sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX"):
        return None
    try:
        headers = {**HTTP_HEADERS, "Accept": "application/json, text/plain, */*", "Referer": "https://www.nseindia.com/"}
        url = f"https://www.nseindia.com/api/quote-equity?symbol={quote_plus(sym)}"
        r = _NSE_SESSION.get(url, headers=headers, timeout=6)
        if r.status_code in (401, 403):
            _nse_warm_cookies(force=True)
            r = _NSE_SESSION.get(url, headers=headers, timeout=7)
        if r.status_code != 200:
            return None
        pi = (r.json() or {}).get("priceInfo") or {}
        ltp = float(pi.get("lastPrice") or 0.0)
        if ltp <= 0:
            return None
        prev_c = float(pi.get("previousClose") or ltp)
        pct = float(pi.get("pChange") if pi.get("pChange") is not None else ((ltp - prev_c) / prev_c * 100.0 if prev_c > 0 else 0.0))
        ihl = pi.get("intraDayHighLow") or {}
        return {
            "price": ltp,
            "pct": round(pct, 2),
            "day_high": float(ihl.get("max") or ltp),
            "day_low": float(ihl.get("min") or ltp),
            "open": float(pi.get("open") or ltp),
            "source": "NSE_LIVE",
        }
    except Exception:
        return None


def _norm_cdf(x: float) -> float:
    import math
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _bs_option_price(spot: float, strike: float, days_to_exp: float, iv_pct: float, opt_type: str, r: float = 0.068) -> float:
    """Standard Black-Scholes fair-value option premium using live India VIX when NSE Option Chain is blocked on cloud IPs."""
    import math
    T = max(1.0 / 365.0, float(days_to_exp) / 365.0)
    sigma = max(0.10, min(1.20, float(iv_pct) / 100.0))
    if spot <= 0 or strike <= 0:
        return 0.0
    d1 = (math.log(spot / strike) + (r + 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    if opt_type == "CE":
        return max(0.5, spot * _norm_cdf(d1) - strike * math.exp(-r * T) * _norm_cdf(d2))
    return max(0.5, strike * math.exp(-r * T) * _norm_cdf(-d2) - spot * _norm_cdf(-d1))


def _fno_live_compare_link(symbol: str, expiry: str, strike: float, opt_type: str) -> str:
    sym = (symbol or "NIFTY").strip().upper()
    opt = (opt_type or "CE").strip().upper()
    st_i = int(round(float(strike or 0)))
    try:
        dt_e = datetime.strptime(expiry, "%d-%b-%Y")
        exp_iifl = dt_e.strftime("%d-%m-%Y").lower()
    except Exception:
        exp_iifl = ""
    if sym == "NIFTY" and exp_iifl:
        url = f"https://www.indiainfoline.com/markets/derivatives/option-chain/nifty/{exp_iifl}-{opt.lower()}-{st_i}"
    elif sym == "SENSEX":
        url = "https://www.bseindia.com/markets/Derivatives/DeriReports/optionchain.aspx"
    else:
        url = f"https://www.nseindia.com/option-chain?symbol={quote_plus(sym)}"
    return f'<a href="{url}">🔗 Live Compare ({sym} {st_i} {opt})</a>'


def _record_fno_mistake(conn: sqlite3.Connection | None, sym: str, reason: str) -> None:
    if conn is None:
        return
    try:
        with DB_LOCK:
            raw = get_state(conn, "ai_fno_mistake_log", "[]") or "[]"
            arr = json.loads(raw) if raw.startswith("[") else []
            arr.append({"ts": datetime.now(IST).strftime("%d-%b %H:%M IST"), "sym": sym, "reason": reason[:200]})
            set_state(conn, "ai_fno_mistake_log", json.dumps(arr[-25:]))
    except Exception:
        pass


def ai_verify_fno_before_send(
    client: genai.Client | None,
    conn: sqlite3.Connection | None,
    symbol: str,
    expiry: str,
    strike: float,
    opt_type: str,
    spot: float,
    ltp: float,
    lot: int,
    is_estimated: bool,
) -> dict:
    """Self-verifying Pre-Send AI Brain: checks live expiry, lot size & freshness via Gemini Google Search."""
    now_ist = datetime.now(IST).strftime("%d-%b-%Y %H:%M:%S IST")
    result = {"approved": not is_estimated, "issue": "", "verified_at": now_ist, "spot_note": ""}
    if is_estimated:
        result["issue"] = "NSE Option Chain 403/unavailable — Black-Scholes estimate only (blocked from public subscribers)."
        _record_fno_mistake(conn, symbol, result["issue"])
        return result
    if client is None:
        return result
    try:
        active_client = _get_active_gemini_client(client)
        prompt = (
            f"You are a strict Indian F&O Fact-Checker ({now_ist}). Verify this proposed alert BEFORE sending to subscribers:\n"
            f"- Symbol: {symbol} | Contract: {int(round(strike))} {opt_type} | Expiry: {expiry}\n"
            f"- Lot Size: {lot} | Spot: Rs {spot:.1f} | Option Premium: Rs {ltp:.1f}\n"
            f"Check via Google Search:\n"
            f"1) Is {expiry} a REAL valid expiry date for {symbol} on NSE/BSE right now? (Note: NSE moved to Tuesday expiry, BSE SENSEX to Thursday).\n"
            f"2) Is {lot} the CURRENT official SEBI/NSE lot size for {symbol}?\n"
            f"3) Is Rs {spot:.1f} close to today's live price?\n"
            f'Reply ONLY with strict JSON: {{"approved": true/false, "issue": "short Hinglish reason if false else empty", "spot_note": "short live check"}}'
        )
        cfg = types.GenerateContentConfig(
            tools=[types.Tool(google_search=types.GoogleSearch())],
            temperature=0.0,
        )
        resp = None
        for m in (GEMINI_MODEL, FALLBACK_MODEL):
            try:
                resp = active_client.models.generate_content(model=m, contents=prompt, config=cfg)
                if resp and getattr(resp, "text", ""):
                    break
            except Exception:
                continue
        txt = (getattr(resp, "text", "") or "").strip() if resp else ""
        m_j = re.search(r"\{.*\}", txt, re.S)
        if m_j:
            parsed = json.loads(m_j.group(0))
            ok = bool(parsed.get("approved", True))
            issue = str(parsed.get("issue") or "").strip()
            result["approved"] = ok
            result["issue"] = issue
            result["spot_note"] = str(parsed.get("spot_note") or "").strip()[:120]
            if not ok:
                _record_fno_mistake(conn, symbol, issue or "Failed live AI fact-check")
    except Exception as exc:
        logger.debug("AI F&O verifier skipped: %s", exc)
    return result



def _next_monthly_expiry_str(now_dt: datetime, symbol: str = "NIFTY") -> tuple[str, int]:
    # Effective Sep 2025: NSE (NIFTY/BANKNIFTY/Stocks) expires Tuesday (1); BSE (SENSEX/BANKEX) expires Thursday (3)
    sym_u = (symbol or "NIFTY").strip().upper()
    target_wd = 3 if sym_u in ("SENSEX", "BANKEX") else 1
    d = now_dt.date() + timedelta(days=4)
    while d.weekday() != target_wd:
        d += timedelta(days=1)
    days_left = max(4, (d - now_dt.date()).days)
    return d.strftime("%d-%b-%Y"), days_left


def build_estimated_option_chain_fallback(symbol: str, vix_val: float, max_budget: float, allow_far_otm: bool = False) -> dict | None:
    """Clean fallback using REAL live Spot + REAL live India VIX + real Lot Size when NSE Option Chain API returns 403."""
    sym = symbol.strip().upper()
    y_sym = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "FINNIFTY": "NIFTY_FIN_SERVICE.NS", "MIDCPNIFTY": "^NSEMDCP50", "SENSEX": "^BSESN"}.get(sym, sym)
    q_spot = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(y_sym)
    if not q_spot or float(q_spot.get("price") or 0) <= 0:
        return None
    spot = float(q_spot["price"])
    lot = int(fetch_nse_live_lot_size(sym) or FNO_LOT_SIZES.get(sym) or 0)
    if lot <= 0:
        return None
    # Realistic strike step based on underlying price
    if sym in ("BANKNIFTY", "SENSEX"):
        step = 100.0
    elif sym == "NIFTY":
        step = 50.0
    elif spot >= 3000:
        step = 100.0
    elif spot >= 1500:
        step = 50.0
    elif spot >= 500:
        step = 20.0
    elif spot >= 200:
        step = 10.0
    else:
        step = 5.0
    atm = round(spot / step) * step
    expiry_lbl, days_left = _next_monthly_expiry_str(datetime.now(IST), sym)
    # Slightly higher IV for single stocks vs Index VIX
    iv = float(vix_val or 13.5) * (1.0 if sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else 1.75)
    budget_cap = float(max_budget) if max_budget and max_budget > 0 else 15000.0
    ce_cands, pe_cands = [], []
    max_steps = 11 if allow_far_otm else 7
    for k in range(0, max_steps):
        sp_ce = atm + (k * step)
        ce_p = round(_bs_option_price(spot, sp_ce, days_left, iv, "CE"), 2)
        if ce_p >= 2.0 and (ce_p * lot) <= budget_cap:
            ce_cands.append({"strike": sp_ce, "ltp": ce_p, "cost": round(ce_p * lot, 0), "oi": 0, "dist": abs(sp_ce - spot)})
        sp_pe = max(step, atm - (k * step))
        pe_p = round(_bs_option_price(spot, sp_pe, days_left, iv, "PE"), 2)
        if pe_p >= 2.0 and (pe_p * lot) <= budget_cap:
            pe_cands.append({"strike": sp_pe, "ltp": pe_p, "cost": round(pe_p * lot, 0), "oi": 0, "dist": abs(sp_pe - spot)})
    ce_cands.sort(key=lambda x: x["dist"])
    pe_cands.sort(key=lambda x: x["dist"])
    if not ce_cands and not pe_cands:
        return None
    return {
        "symbol": sym, "spot": spot, "expiry": expiry_lbl, "lot": lot, "pcr": 1.0,
        "res_strike": round(atm + (3 * step), 1), "sup_strike": round(max(step, atm - (3 * step)), 1),
        "atm_ce_chg": 0, "atm_pe_chg": 0,
        "best_ce": ce_cands[0] if ce_cands else None,
        "best_pe": pe_cands[0] if pe_cands else None,
        "is_estimated": True,
    }


def fetch_nse_option_chain(symbol: str = "NIFTY", max_budget: float | None = None, allow_far_otm: bool = False) -> dict | None:
    sym = symbol.strip().upper()
    if sym == "SENSEX":
        # NSE API does not serve BSE SENSEX option chain; return None cleanly so Yahoo/spot fallback handles it
        return None
    is_idx = sym in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY")
    url = (
        f"https://www.nseindia.com/api/option-chain-indices?symbol={quote_plus(sym)}"
        if is_idx
        else f"https://www.nseindia.com/api/option-chain-equities?symbol={quote_plus(sym)}"
    )
    try:
        headers = {
            **HTTP_HEADERS,
            "Accept": "application/json, text/plain, */*",
            "Referer": "https://www.nseindia.com/option-chain",
        }
        r = _NSE_SESSION.get(url, headers=headers, timeout=8)
        if r.status_code in (401, 403):
            _NSE_SESSION.get("https://www.nseindia.com/option-chain", headers=HTTP_HEADERS, timeout=6)
            r = _NSE_SESSION.get(url, headers=headers, timeout=8)
        if r.status_code != 200:
            logger.warning("NSE Option Chain FAILED [%s] HTTP %s (len=%d)", sym, r.status_code, len(r.content or b""))
            return None
        data = r.json()
        rec = data.get("records") or {}
        expiry_dates = rec.get("expiryDates") or []
        if not expiry_dates:
            logger.warning("NSE Option Chain EMPTY [%s] HTTP 200 keys=%s", sym, list(data.keys())[:6])
            return None
        near_exp = expiry_dates[0]
        spot = float(rec.get("underlyingValue") or 0.0)
        rows = [x for x in (rec.get("data") or []) if x.get("expiryDate") == near_exp]
        if not rows or spot <= 0:
            return None

        tot_ce_oi = tot_pe_oi = 0
        atm_ce_chg = atm_pe_chg = 0
        max_ce_oi = max_pe_oi = 0
        res_strike = sup_strike = 0.0
        ce_candidates: list[dict] = []
        pe_candidates: list[dict] = []
        lot = fetch_nse_live_lot_size(sym)
        budget_cap = float(max_budget) if max_budget and max_budget > 0 else 1000000.0

        for row in rows:
            sp = float(row.get("strikePrice") or 0.0)
            ce = row.get("CE") or {}
            pe = row.get("PE") or {}
            ce_oi = int(ce.get("openInterest") or 0)
            pe_oi = int(pe.get("openInterest") or 0)
            tot_ce_oi += ce_oi
            tot_pe_oi += pe_oi
            if ce_oi > max_ce_oi:
                max_ce_oi = ce_oi
                res_strike = sp
            if pe_oi > max_pe_oi:
                max_pe_oi = pe_oi
                sup_strike = sp
            if abs(sp - spot) / spot <= 0.035:
                atm_ce_chg += int(ce.get("changeinOpenInterest") or 0)
                atm_pe_chg += int(pe.get("changeinOpenInterest") or 0)

            ce_ltp = float(ce.get("lastPrice") or 0.0)
            pe_ltp = float(pe.get("lastPrice") or 0.0)
            min_prem = 2.0 if lot >= 1000 else 6.0
            ce_cost = ce_ltp * lot
            pe_cost = pe_ltp * lot
            otm_up = 1.12 if allow_far_otm else 1.07
            otm_dn = 0.88 if allow_far_otm else 0.93
            if min_prem <= ce_ltp and ce_cost <= budget_cap and sp >= spot * 0.985 and sp <= spot * otm_up:
                ce_candidates.append({"strike": sp, "ltp": ce_ltp, "cost": ce_cost, "oi": ce_oi, "dist": abs(sp - spot)})
            if min_prem <= pe_ltp and pe_cost <= budget_cap and sp <= spot * 1.015 and sp >= spot * otm_dn:
                pe_candidates.append({"strike": sp, "ltp": pe_ltp, "cost": pe_cost, "oi": pe_oi, "dist": abs(sp - spot)})

        ce_candidates.sort(key=lambda x: x["dist"])
        pe_candidates.sort(key=lambda x: x["dist"])
        pcr = round(tot_pe_oi / max(1, tot_ce_oi), 2)
        return {
            "symbol": sym,
            "expiry": near_exp,
            "spot": spot,
            "lot": lot,
            "pcr": pcr,
            "res_strike": res_strike,
            "sup_strike": sup_strike,
            "atm_ce_chg": atm_ce_chg,
            "atm_pe_chg": atm_pe_chg,
            "best_ce": ce_candidates[0] if ce_candidates else None,
            "best_pe": pe_candidates[0] if pe_candidates else None,
        }
    except Exception:
        return None


def _compute_dynamic_option_levels(
    spot: float,
    strike: float,
    opt_type: str,
    ltp: float,
    sup_strike: float,
    res_strike: float,
    tech: dict | None = None,
    impact_score: int = 0,
) -> dict:
    """
    Calculates dynamic Option SL, T1, T2 & chart-pattern label from real
    Support/Resistance OI walls, ATR(14), EMA20/50, RSI(14), Volume & moneyness Delta.
    No hardcoded 25%/50% targets!
    """
    is_ce = opt_type.upper() == "CE"
    spot = max(1.0, float(spot))
    ltp = max(1.0, float(ltp))
    atr = float((tech or {}).get("atr14") or (spot * 0.014))
    ema20 = float((tech or {}).get("ema20") or spot)
    ema50 = float((tech or {}).get("ema50") or ema20)
    rsi = float((tech or {}).get("rsi14") or 52.0)
    vol_r = float((tech or {}).get("vol_ratio") or 1.2)
    is_vcp = bool((tech or {}).get("is_vcp"))

    # Approximate Option Delta from moneyness
    dist_pct = ((strike - spot) / spot) if is_ce else ((spot - strike) / spot)
    if dist_pct <= -0.01:
        delta = 0.62
    elif dist_pct <= 0.01:
        delta = 0.50
    elif dist_pct <= 0.025:
        delta = 0.40
    else:
        delta = 0.30

    # Distance to real OI Support/Resistance wall
    if is_ce:
        oi_room = max(atr * 1.1, (res_strike - spot) if res_strike > spot else atr * 2.2)
        spot_risk = min(atr * 0.9, max(spot * 0.005, (spot - sup_strike) * 0.45 if sup_strike < spot else atr * 0.7))
    else:
        oi_room = max(atr * 1.1, (spot - sup_strike) if (sup_strike > 0 and sup_strike < spot) else atr * 2.2)
        spot_risk = min(atr * 0.9, max(spot * 0.005, (res_strike - spot) * 0.45 if res_strike > spot else atr * 0.7))

    # Boost room if strong catalyst (85+) or volume breakout
    cat_mult = 1.35 if abs(impact_score) >= 90 else (1.20 if abs(impact_score) >= 85 else (1.12 if vol_r >= 1.8 else 1.0))
    t1_spot_move = min(oi_room * 0.60, atr * 1.45 * cat_mult)
    t2_spot_move = min(oi_room * 1.00, atr * 2.60 * cat_mult)

    # Translate Spot move into Option premium move via Delta (bounded sensibly)
    sl_move = max(ltp * 0.12, min(ltp * 0.28, spot_risk * delta))
    t1_move = max(ltp * 0.12, min(ltp * 0.58, t1_spot_move * delta))
    t2_move = max(t1_move + ltp * 0.12, min(ltp * 1.25, t2_spot_move * delta))

    sl_p = round(max(0.5, ltp - sl_move), 1)
    t1_p = round(ltp + t1_move, 1)
    t2_p = round(ltp + t2_move, 1)
    sl_pct = round(((sl_p - ltp) / ltp) * 100.0)
    t1_pct = round(((t1_p - ltp) / ltp) * 100.0)
    t2_pct = round(((t2_p - ltp) / ltp) * 100.0)
    spot_sl = round(spot - spot_risk if is_ce else spot + spot_risk, 1)

    # Chart / Candle pattern diagnosis
    if is_vcp and vol_r >= 1.4:
        pattern = f"VCP Base Breakout + Vol {vol_r:.1f}x"
    elif is_ce and spot >= ema20 and ema20 >= ema50 and 50 <= rsi <= 68:
        pattern = f"EMA20 Trend Support Bounce (RSI {rsi:.0f})"
    elif (not is_ce) and spot <= ema20 and ema20 <= ema50 and 32 <= rsi <= 50:
        pattern = f"EMA20 Supply Rejection Breakdown (RSI {rsi:.0f})"
    elif vol_r >= 1.8:
        pattern = f"Institutional Volume Expansion ({vol_r:.1f}x)"
    elif abs(impact_score) >= 85:
        pattern = f"High-Impact Catalyst Momentum ({impact_score:+d})"
    else:
        pattern = f"OI S/R Structure Setup (RSI {rsi:.0f})"

    return {
        "sl_p": sl_p, "t1_p": t1_p, "t2_p": t2_p,
        "sl_pct": sl_pct, "t1_pct": t1_pct, "t2_pct": t2_pct,
        "spot_sl": spot_sl, "pattern": pattern, "delta": delta,
    }


def build_catalyst_fno_box(ticker: str, impact_score: int, category: str = "") -> str:
    """
    When a Large/Mid Cap F&O company gets an 85+ (or <= -85) instant alert,
    fetch its live option chain and append a clean CE/PE trade setup box.
    """
    sym = re.sub(r"[^A-Z0-9&-]", "", (ticker or "").upper())
    if not sym or abs(impact_score) < 80:
        return ""
    # Default daily 5 catalyst follow-ups strictly target ₹10k-₹15k total per lot
    oc = fetch_nse_option_chain(sym, max_budget=15000.0, allow_far_otm=True)
    if not oc:
        qv = fetch_yahoo_quote_details("^INDIAVIX")
        oc = build_estimated_option_chain_fallback(sym, float(qv["price"]) if qv else 13.5, 15000.0, allow_far_otm=True)
    if not oc:
        return ""
    is_bull = impact_score >= 80
    pick = oc["best_ce"] if is_bull else oc["best_pe"]
    if not pick:
        return ""

    opt_type = "CE 🟢" if is_bull else "PE 🔴"
    ltp = pick["ltp"]
    lot = oc["lot"]
    lot_cost = pick["cost"]
    spot = oc["spot"]
    tech_c = compute_technical_profile(sym) if sym not in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else None
    lvls = _compute_dynamic_option_levels(spot, pick["strike"], "CE" if is_bull else "PE", ltp, oc["sup_strike"], oc["res_strike"], tech=tech_c, impact_score=impact_score)
    sl_opt = lvls["sl_p"]
    spot_sl = lvls["spot_sl"]
    pcr_aligned = (is_bull and oc["pcr"] >= 0.90) or ((not is_bull) and oc["pcr"] <= 1.05)
    high_conf = abs(impact_score) >= 90 and pcr_aligned

    if high_conf:
        t_line = f"🎯 <b>Target (High Conviction):</b> ₹{lvls['t2_p']:,.1f} (+{lvls['t2_pct']}%)"
    else:
        t_line = f"🎯 <b>Target 1:</b> ₹{lvls['t1_p']:,.1f} (+{lvls['t1_pct']}%) | <b>Target 2:</b> ₹{lvls['t2_p']:,.1f} (+{lvls['t2_pct']}%)"

    is_est_c = bool(oc.get("is_estimated"))
    src_lbl_c = "Est. BS" if is_est_c else "Live"
    pcr_lbl_c = "N/A (Est. Mode)" if is_est_c else str(oc["pcr"])
    cmp_link_c = _fno_live_compare_link(sym, oc["expiry"], float(pick["strike"]), opt_type)
    return (
        f"\n\n⚡ <b>F&O CATALYST SETUP ({sym} • Exp {oc['expiry']})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🔥 <b>BUY {sym} {pick['strike']:,.0f} {opt_type}</b> | <b>Spot:</b> ₹{spot:,.1f} | <b>PCR:</b> {pcr_lbl_c}\n"
        f"💰 <b>{'Est. Premium' if is_est_c else 'Premium'}:</b> ₹{ltp:,.1f} | <b>1 Lot ({lot} Qty • {src_lbl_c}):</b> ₹{lot_cost:,.0f} (Target ₹10K–15K ✅)\n"
        f"🛑 <b>Strict Option SL:</b> ₹{sl_opt:,.1f} ({lvls['sl_pct']}%) • <b>Spot SL:</b> ₹{spot_sl:,.1f}\n"
        f"{t_line}\n"
        f"📈 <b>Setup:</b> {lvls['pattern']} | <b>⏳</b> Intraday – 2 Days\n"
        f"{'🟢 <b>Kyu Bullish lagta hai:</b>' if opt_type == 'CE' else '🔴 <b>Kyu Bearish lagta hai:</b>'} High-impact news catalyst + {lvls['pattern']} momentum ({sym} Spot ₹{spot:,.1f})\n"
        f"{cmp_link_c}\n"
        f"{'📡 <i>Mode: Chart + Live VIX Est. Premium (NSE 403 fallback — broker app me exact LTP verify karein!)</i>' + chr(10) if is_est_c else ''}⚠️ <i>SEBI Warning: Setup analysis hai, financial advice nahi.</i>"
    )


def _evaluate_fno_budget_symbol(sym: str, vix_val: float, budget_inr: float) -> dict | None:
    y_sym = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "SENSEX": "^BSESN"}.get(sym, sym)
    q_spot = fetch_yahoo_quote_details(y_sym)
    tech = compute_technical_profile(sym) if sym not in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else None
    oc = fetch_nse_option_chain(sym, max_budget=budget_inr)
    if not oc:
        # Automatic fallback when NSE Option Chain API returns 403 on cloud hosting IP
        oc = build_estimated_option_chain_fallback(sym, vix_val, budget_inr)
    if not oc:
        return None

    spot = oc["spot"]
    pcr = oc["pcr"]
    res_s = oc["res_strike"]
    sup_s = oc["sup_strike"]
    pe_vs_ce = oc["atm_pe_chg"] - oc["atm_ce_chg"]
    spot_pct = float(q_spot["pct"]) if q_spot else 0.0
    ema20 = float(tech["ema20"]) if tech else spot
    vol_r = float(tech["vol_ratio"]) if tech else 1.25

    # Pro Confidence Score (0-100): blends OI, Writing Delta, EMA20, Momentum & S/R Room (no brittle 5-way AND trap)
    bull_pts = 0.0
    bull_tags = []
    if pcr >= 1.02:
        bull_pts += 26.0
        bull_tags.append(f"PCR {pcr}")
    elif pcr >= 0.90:
        bull_pts += 12.0
    if pe_vs_ce > 0:
        bull_pts += 22.0
        bull_tags.append(f"Put Writing +{oc['atm_pe_chg']:,}")
    if spot >= ema20 * 0.995:
        bull_pts += 20.0
        bull_tags.append("Spot > EMA20")
    if spot_pct >= 0.15:
        bull_pts += 16.0
        bull_tags.append(f"Momentum {spot_pct:+.1f}%")
    if spot < res_s:
        bull_pts += 10.0
    if vol_r >= 1.15:
        bull_pts += 10.0
        bull_tags.append(f"Vol {vol_r:.1f}x")

    bear_pts = 0.0
    bear_tags = []
    if pcr <= 0.88:
        bear_pts += 26.0
        bear_tags.append(f"PCR {pcr}")
    elif pcr <= 0.98:
        bear_pts += 12.0
    if pe_vs_ce < 0:
        bear_pts += 22.0
        bear_tags.append(f"Call Writing +{oc['atm_ce_chg']:,}")
    if spot <= ema20 * 1.005:
        bear_pts += 20.0
        bear_tags.append("Spot < EMA20")
    if spot_pct <= -0.15:
        bear_pts += 16.0
        bear_tags.append(f"Momentum {spot_pct:+.1f}%")
    if spot > sup_s:
        bear_pts += 10.0
    if vol_r >= 1.15:
        bear_pts += 10.0
        bear_tags.append(f"Vol {vol_r:.1f}x")

    signal = None
    pick = None
    score = 0.0
    reason = ""
    if bull_pts >= 42.0 and bull_pts >= bear_pts and oc["best_ce"]:
        signal = "BUY_CE"
        pick = oc["best_ce"]
        score = min(100.0, bull_pts)
        reason = f"Confidence {score:.0f}/100 • " + " + ".join(bull_tags[:3] or ["Bullish Bias"])
    elif bear_pts >= 42.0 and bear_pts > bull_pts and oc["best_pe"]:
        signal = "BUY_PE"
        pick = oc["best_pe"]
        score = min(100.0, bear_pts)
        reason = f"Confidence {score:.0f}/100 • " + " + ".join(bear_tags[:3] or ["Bearish Bias"])

    if not signal or not pick:
        return None
    return {
        "symbol": sym, "oc": oc, "spot": spot, "spot_pct": spot_pct, "vix": vix_val,
        "signal": signal, "pick": pick, "score": score, "reason": reason,
    }


def build_fno_budget_setup(budget_inr: float, conn: sqlite3.Connection | None = None, symbol: str = "AUTO") -> str:
    budget_inr = max(1000.0, float(budget_inr))
    q_vix = fetch_yahoo_quote_details("^INDIAVIX")
    vix_val = float(q_vix["price"]) if q_vix else 13.5
    sym_req = symbol.strip().upper()

    candidates_to_scan = [sym_req] if sym_req != "AUTO" else list(FNO_SCAN_UNIVERSE)
    # Prioritize F&O companies with strong recent news catalysts
    if sym_req == "AUTO" and conn is not None:
        try:
            with DB_LOCK:
                rows = conn.execute(
                    "SELECT DISTINCT ticker FROM digest_queue WHERE created_at >= ? AND ABS(score) >= 60 ORDER BY ABS(score) DESC LIMIT 10",
                    (int(time.time()) - 86400,),
                ).fetchall()
            for (tk,) in rows:
                t_up = re.sub(r"[^A-Z0-9&-]", "", (tk or "").upper())
                if t_up and t_up not in candidates_to_scan and t_up not in ("NA", "NONE", "MACRO"):
                    candidates_to_scan.insert(0, t_up)
        except Exception:
            pass

    with ThreadPoolExecutor(max_workers=5) as ex:
        results = list(ex.map(lambda s: _evaluate_fno_budget_symbol(s, vix_val, budget_inr), candidates_to_scan[:14]))
    valid = [r for r in results if r]
    if not valid:
        return (
            f"🎯 <b>F&O BUDGET SETUP (Budget: ₹{budget_inr:,.0f})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📊 <b>India VIX:</b> {vix_val:.2f}\n"
            f"⏸️ <b>Abhi koi A+ F&O setup ₹{budget_inr:,.0f} budget ke andar fit nahi hua.</b>\n"
            f"💡 Ya toh market abhi choppy/mixed OI me hai ya is budget me liquid ATM/near-OTM lot available nahi hai. Thodi der baad dubara check karein.\n\n"
            f"⚠️ <i>SEBI Warning: Research analysis hai, financial advice nahi.</i>"
        )

    valid.sort(key=lambda x: x["score"], reverse=True)
    best = valid[0]
    sym = best["symbol"]
    oc = best["oc"]
    pick = best["pick"]
    signal = best["signal"]
    opt_type = "CE 🟢" if signal == "BUY_CE" else "PE 🔴"
    ltp = pick["ltp"]
    lot_cost = pick["cost"]
    lots = max(1, int(budget_inr // max(1.0, lot_cost)))
    total_qty = lots * oc["lot"]
    total_margin = lots * lot_cost
    tech_b = compute_technical_profile(sym) if sym not in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else None
    lvls_b = _compute_dynamic_option_levels(best["spot"], pick["strike"], "CE" if signal == "BUY_CE" else "PE", ltp, oc["sup_strike"], oc["res_strike"], tech=tech_b)
    sl_opt = lvls_b["sl_p"]
    max_risk = (ltp - sl_opt) * total_qty
    spot_sl = lvls_b["spot_sl"]

    high_conf = best["score"] >= 62.0
    if high_conf:
        t_line = f"🎯 <b>Target (High Confidence):</b> ₹{lvls_b['t2_p']:,.1f} (+{lvls_b['t2_pct']}%)"
    else:
        t_line = f"🎯 <b>Target 1:</b> ₹{lvls_b['t1_p']:,.1f} (+{lvls_b['t1_pct']}%) | <b>Target 2:</b> ₹{lvls_b['t2_p']:,.1f} (+{lvls_b['t2_pct']}%)"

    return (
        f"🎯 <b>F&O BEST SETUP (Budget: ₹{budget_inr:,.0f})</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🔥 <b>BUY {sym} {pick['strike']:,.0f} {opt_type}</b> (Exp {oc['expiry']})\n"
        f"📊 <b>Spot:</b> ₹{best['spot']:,.1f} ({best['spot_pct']:+.2f}%) | <b>VIX:</b> {vix_val:.2f} | <b>PCR:</b> {oc['pcr']}\n"
        f"🧱 <b>Support:</b> {oc['sup_strike']:,.0f} | <b>Resistance:</b> {oc['res_strike']:,.0f}\n\n"
        f"💰 <b>Entry Premium:</b> ₹{ltp:,.1f} | <b>1 Lot ({oc['lot']} Qty):</b> ₹{lot_cost:,.0f}\n"
        f"📦 <b>Recommended Lots:</b> <b>{lots} Lot(s)</b> ({total_qty:,} Qty) • <b>Total Used:</b> ₹{total_margin:,.0f}\n"
        f"🛑 <b>Strict Option SL:</b> ₹{sl_opt:,.1f} (Max Risk: ₹{max_risk:,.0f}) • <b>Spot SL:</b> ₹{spot_sl:,.1f}\n"
        f"{t_line}\n"
        f"⏳ <b>Timeframe:</b> Intraday – 2 Days | <i>+15–20% par SL Cost par trail karein.</i>\n"
        f"📈 <b>Pattern:</b> {lvls_b['pattern']}\n📝 <b>Logic:</b> {best['reason']}\n\n"
        f"⚠️ <i>SEBI Warning: Options buying high-risk hai; broker app me exact lot margin verify karke strict SL follow karein.</i>"
    )


def send_fno_budget_prompt(conn: sqlite3.Connection, chat_id: str) -> None:
    set_state(conn, f"awaiting_fno_budget:{chat_id}", "1")
    msg = (
        "🎯 <b>F&O BUDGET SETUP</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Aapka F&O budget kitna hai?\n\n"
        "Seedhe likh kar bhejo — jaise: <code>5k</code>, <code>15000</code>, <code>50 thousand</code>, ya <code>1 lakh</code>\n"
        "<i>Main sabhi Indices (NIFTY, BANKNIFTY, SENSEX, FINNIFTY) aur F&O Companies scan karke best setup + lots + SL + Target nikal dunga!</i>"
    )
    send_telegram_text(chat_id, msg)


def _score_bulk_deal(deal: dict) -> tuple[int, float, str]:
    """Returns (impact_score, value_cr, deal_time_str)."""
    qty_raw = str(deal.get("qty") or deal.get("quantity") or "0").replace(",", "")
    prc_raw = str(deal.get("watp") or deal.get("tradePrice") or "0").replace(",", "")
    try:
        qty_f = float(qty_raw)
        prc_f = float(prc_raw)
    except Exception:
        qty_f = prc_f = 0.0
    val_cr = (qty_f * prc_f) / 1e7
    client_l = str(deal.get("clientName") or "").lower()
    is_inst = any(k in client_l for k in INSTITUTIONAL_KEYWORDS)
    bs = str(deal.get("buySell") or "").upper()
    sign = 1 if "BUY" in bs else -1

    base = 35
    if val_cr >= 200:
        base = 88
    elif val_cr >= 100:
        base = 82
    elif val_cr >= 50:
        base = 76
    elif val_cr >= 25:
        base = 68
    elif val_cr >= 10:
        base = 55

    if is_inst:
        base = min(94, base + 12)

    dt_str = str(deal.get("date") or deal.get("dt") or deal.get("tradeDate") or "").strip()
    if not dt_str:
        dt_str = datetime.now(IST).strftime("%d %b, %I:%M %p IST")
    return sign * base, val_cr, dt_str


def fetch_nse_bulk_deals_raw() -> list[dict]:
    try:
        headers = {**HTTP_HEADERS, "Referer": "https://www.nseindia.com/report-detail/display-bulk-and-block-deals"}
        r = _NSE_SESSION.get("https://www.nseindia.com/api/snapshot-capital-market-largedeal", headers=headers, timeout=8)
        if r.status_code in (401, 403):
            _NSE_SESSION.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=6)
            r = _NSE_SESSION.get("https://www.nseindia.com/api/snapshot-capital-market-largedeal", headers=headers, timeout=8)
        if r.status_code != 200:
            return []
        data = r.json()
        return list((data.get("BULK_DEALS_DATA") or []) + (data.get("BLOCK_DEALS_DATA") or []))
    except Exception:
        return []


def fetch_nse_bulk_deals_text() -> str:
    deals = fetch_nse_bulk_deals_raw()
    if not deals:
        return "🏦 Aaj abhi tak koi badi NSE Bulk/Block Deal report nahi hui (ya NSE API busy hai)."
    scored = []
    for d in deals:
        sc, val_cr, dt_str = _score_bulk_deal(d)
        scored.append((abs(sc), val_cr, sc, dt_str, d))
    scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
    lines = []
    for _, val_cr, sc, dt_str, d in scored[:10]:
        sym = d.get("symbol") or "N/A"
        client_n = (d.get("clientName") or "Institution")[:34]
        bs = (d.get("buySell") or "").upper()
        qty = d.get("qty") or ""
        prc = d.get("watp") or ""
        dot = "🟢 BUY" if "BUY" in bs else "🔴 SELL"
        val_txt = f"₹{val_cr:,.1f} Cr" if val_cr >= 0.1 else ""
        lines.append(
            f"• {dot} <b>{html.escape(sym)}</b> @ ₹{prc} (Qty: {qty}) {f'| <b>{val_txt}</b>' if val_txt else ''} | Score: <b>{sc:+d}</b>\n"
            f"   🏛️ <i>{html.escape(client_n)}</i> • 🕒 {html.escape(dt_str)}"
        )
    return "\n".join(lines)


def _is_deal_today_ist(dt_str: str, today_dt: datetime | None = None) -> bool:
    """Returns True ONLY if the NSE bulk/block deal date matches today (IST)."""
    ref = today_dt or datetime.now(IST)
    s = (dt_str or "").strip()
    if not s:
        return False
    # Handle common NSE formats like '17-Dec-2026', '17-DEC-2026', '17/12/2026', '2026-12-17'
    for fmt in ("%d-%b-%Y", "%d %b %Y", "%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d"):
        try:
            d = datetime.strptime(s[:11].strip(), fmt)
            return (d.year, d.month, d.day) == (ref.year, ref.month, ref.day)
        except Exception:
            pass
    # Fallback: check if formatted date substring appears
    return ref.strftime("%d-%b-%Y").lower() in s.lower() or ref.strftime("%d %b").lower() in s.lower()


def check_and_alert_high_impact_bulk_deals(conn: sqlite3.Connection, subs: list[dict], today_override: datetime | None = None) -> int:
    """
    Zero-spam institutional Bulk/Block deal engine:
    1. Strict Today-only date filter (never alerts yesterday's NSE cache).
    2. HFT/Jobbing auto-blocker (drops same-party BUY+SELL intraday flips).
    3. 1 Stock = 1 Grouped Summary Card (merges multiple funds/promoters cleanly).
    4. First-run silent seed + ₹50 Cr+ (or ₹25 Cr+ top institution) threshold.
    """
    if not subs:
        return 0
    deals = fetch_nse_bulk_deals_raw()
    if not deals:
        return 0

    now_ist = today_override or datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    now_ts = int(time.time())

    # Step 1: Parse & keep only TODAY's deals
    party_totals: dict[tuple[str, str], dict] = {}
    today_deals: list[dict] = []
    for d in deals:
        sym = str(d.get("symbol") or "").strip().upper()
        client_n = str(d.get("clientName") or "Institution").strip()
        bs = str(d.get("buySell") or "").upper()
        qty = str(d.get("qty") or "")
        prc = str(d.get("watp") or "")
        sc, val_cr, dt_str = _score_bulk_deal(d)
        if not sym or val_cr < 1.0:
            continue
        if not _is_deal_today_ist(dt_str, now_ist):
            continue
        is_buy = "BUY" in bs
        is_inst = any(k in client_n.lower() for k in INSTITUTIONAL_KEYWORDS)
        rec = {
            "sym": sym, "client": client_n, "is_buy": is_buy, "bs": "BUY" if is_buy else "SELL",
            "qty": qty, "prc": prc, "val_cr": val_cr, "score": sc, "dt_str": dt_str, "is_inst": is_inst,
            "deal_key": hashlib.sha256(f"{sym}|{bs}|{client_n}|{qty}|{prc}|{dt_str}".encode()).hexdigest()[:24],
        }
        today_deals.append(rec)
        pk = (sym, client_n.upper())
        pt = party_totals.setdefault(pk, {"buy": 0.0, "sell": 0.0})
        if is_buy:
            pt["buy"] += val_cr
        else:
            pt["sell"] += val_cr

    if not today_deals:
        return 0

    # Step 2: Filter out HFT/Jobbing intraday flips (same party both BUY & SELL, net diff < 25%)
    hft_parties = {
        pk for pk, pt in party_totals.items()
        if pt["buy"] > 0 and pt["sell"] > 0 and (abs(pt["buy"] - pt["sell"]) / max(pt["buy"], pt["sell"])) < 0.25
    }

    # Step 3: Filter unseen deals & group by stock
    grouped: dict[str, dict] = {}
    new_keys: list[tuple] = []
    for rec in today_deals:
        if (rec["sym"], rec["client"].upper()) in hft_parties:
            continue
        with DB_LOCK:
            exists = conn.execute("SELECT 1 FROM bulk_deal_alerts WHERE deal_key = ?", (rec["deal_key"],)).fetchone()
        if exists:
            continue
        new_keys.append((rec["deal_key"], rec["dt_str"], rec["sym"], rec["bs"], rec["val_cr"], rec["score"], rec["client"][:60], now_ts))
        g = grouped.setdefault(rec["sym"], {
            "buys": [], "sells": [], "buy_cr": 0.0, "sell_cr": 0.0,
            "dt_str": rec["dt_str"], "has_inst_buy": False, "has_inst_sell": False, "max_abs_sc": 0, "avg_prc": rec["prc"],
        })
        if rec["is_buy"]:
            g["buys"].append(rec)
            g["buy_cr"] += rec["val_cr"]
            if rec["is_inst"]:
                g["has_inst_buy"] = True
        else:
            g["sells"].append(rec)
            g["sell_cr"] += rec["val_cr"]
            if rec["is_inst"]:
                g["has_inst_sell"] = True
        g["max_abs_sc"] = max(g["max_abs_sc"], abs(rec["score"]))

    if not new_keys:
        return 0

    # Mark all new deal keys seen atomically so none repeat
    with DB_LOCK:
        for row in new_keys:
            conn.execute(
                "INSERT OR IGNORE INTO bulk_deal_alerts (deal_key, trade_date, symbol, buy_sell, value_cr, score, client_name, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        conn.commit()

    # Step 4: First-run silent seed for today (avoids restart flood)
    seed_key = f"bulk_deals_seeded:{today_str}"
    if get_state(conn, seed_key, "0") != "1":
        set_state(conn, seed_key, "1")
        return 0

    sent = 0
    eligible = [s for s in subs if not s.get("only_top_picks")]
    if not eligible:
        return 0

    for sym, g in grouped.items():
        tot_cr = g["buy_cr"] + g["sell_cr"]
        qualifies = (tot_cr >= 50.0) or ((g["has_inst_buy"] or g["has_inst_sell"]) and tot_cr >= 25.0)
        if not qualifies:
            continue

        # Build concise 1-card summary per stock
        buy_parties = ", ".join(dict.fromkeys(r["client"].title()[:28] for r in sorted(g["buys"], key=lambda x: x["val_cr"], reverse=True)[:3]))
        sell_parties = ", ".join(dict.fromkeys(r["client"].title()[:28] for r in sorted(g["sells"], key=lambda x: x["val_cr"], reverse=True)[:3]))

        if g["buy_cr"] > 0 and g["sell_cr"] > 0:
            header_tag = "🟢 INSTITUTIONAL ACCUMULATION" if g["has_inst_buy"] and g["buy_cr"] >= g["sell_cr"] * 0.7 else "⚖️ BIG BLOCK TRANSFER"
            net_score = int(min(95, g["max_abs_sc"])) if g["buy_cr"] >= g["sell_cr"] * 0.7 else -int(min(90, g["max_abs_sc"]))
        elif g["buy_cr"] > 0:
            header_tag = "🟢 INSTITUTIONAL BUY"
            net_score = int(min(95, g["max_abs_sc"]))
        else:
            header_tag = "🔴 INSTITUTIONAL SELL"
            net_score = -int(min(95, g["max_abs_sc"]))

        lines = [
            f"🏦 <b>BULK / BLOCK DEAL SUMMARY — {html.escape(sym)}</b>",
            "━━━━━━━━━━━━━━━━━━",
            f"{header_tag} | Score: <b>{net_score:+d}/100</b>",
            f"🕒 <b>Date:</b> {html.escape(g['dt_str'])} | 💰 <b>Price:</b> ~₹{html.escape(str(g['avg_prc']))}",
        ]
        if g["buy_cr"] > 0:
            lines.append(f"🟢 <b>BUY: ₹{g['buy_cr']:,.1f} Cr</b> ({len(g['buys'])} deals) — <i>{html.escape(buy_parties)}</i>")
        if g["sell_cr"] > 0:
            lines.append(f"🔴 <b>SELL: ₹{g['sell_cr']:,.1f} Cr</b> ({len(g['sells'])} deals) — <i>{html.escape(sell_parties)}</i>")
        lines.append("\n⚠️ <i>SEBI Warning: Institutional deal summary hai, financial advice nahi.</i>")

        if broadcast_to_subscribers(conn, eligible, "\n".join(lines)) > 0:
            sent += 1
    return sent

def send_scanners_menu(chat_id: str) -> None:
    msg = (
        "🔍 <b>SMART INSTITUTIONAL SCANNERS</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        "Sirf 6 live-data tools — koi noise ya purane articles nahi:"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": "🔥 Contrarian & Base-Breakout", "callback_data": "scan:alpha"},
                {"text": "📈 Live Market, VIX & FII/DII", "callback_data": "scan:market"},
            ],
            [
                {"text": "🚨 Red Flags (24h)", "callback_data": "scan:red_flags"},
                {"text": "💰 Orders & Promoter Buys", "callback_data": "scan:bull_catalysts"},
            ],
            [
                {"text": "🎯 F&O Budget Setup", "callback_data": "scan:fno_budget_ask"},
                {"text": "🏦 Bulk / Block Deals", "callback_data": "scan:bulk"},
            ],
            [
                {"text": "📅 Results & Corp Actions", "callback_data": "scan:events"},
                {"text": "🧠 AI Self-Learning Brain", "callback_data": "scan:brain"},
            ],
            [{"text": "🏠 Main Menu", "callback_data": "menu:home"}],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=kb)


def send_settings_menu(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    dig_lbl = "🔕 Newspaper OFF" if pref["digest_enabled"] else "🔔 Newspaper ON"
    wl_lbl = "🌐 All Stocks Mode" if pref["watchlist_only"] else "⭐ Watchlist-Only Mode"
    msg = (
        f"⚙️ <b>SETTINGS</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Threshold:</b> {pref['min_instant_score']}+ | <b>Cap:</b> {pref['instant_cap'].upper()}\n"
        f"• <b>Watchlist Only:</b> {'YES' if pref['watchlist_only'] else 'NO'} | <b>Newspaper:</b> {'ON' if pref['digest_enabled'] else 'OFF'}"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": "🛡️ Default Smart (75+)", "callback_data": "pref:mode_default65"},
                {"text": "⚡ All News (25+)", "callback_data": "pref:mode_all"},
            ],
            [
                {"text": "🏢 Large Cap", "callback_data": "pref:cap_large"},
                {"text": "📊 Mid Cap", "callback_data": "pref:cap_mid"},
                {"text": "🌐 All Caps", "callback_data": "pref:cap_all"},
            ],
            [
                {"text": wl_lbl, "callback_data": "pref:toggle_wl_only"},
                {"text": dig_lbl, "callback_data": "pref:toggle_news"},
            ],
            [
                {"text": "📊 Impact Score Guide", "callback_data": "menu:score_guide"},
                {"text": "🏠 Main Menu", "callback_data": "menu:home"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=kb)


def run_scanner_action(conn: sqlite3.Connection, chat_id: str, action: str) -> None:
    if action == "brain":
        send_ai_brain_dashboard(conn, chat_id)
        return
    if action == "fno_budget_ask":
        send_fno_budget_prompt(conn, chat_id)
        return
    if action == "fno":
        send_fno_budget_prompt(conn, chat_id)
        return
    if action == "bulk":
        bd = fetch_nse_bulk_deals_text()
        send_telegram_text(chat_id, f"🏦 <b>NSE INSTITUTIONAL BULK / BLOCK DEALS</b>\n━━━━━━━━━━━━━━━━━━\n{bd}")
        return
    if action == "backtest5y":
        send_telegram_text(chat_id, "🔬 5-Year NSE Historical Backtest chal raha hai (~10 sec)...")
        run_5yr_historical_backtest(conn, chat_id=chat_id)
        return
    if action == "market":
        lines = []
        for lbl, sym in GLOBAL_TICKERS[:8]:
            q = fetch_yahoo_quote_details(sym)
            if q:
                dot = "🟢" if q["pct"] >= 0 else "🔴"
                lines.append(f"{dot} <b>{lbl}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        fii = fetch_nse_fii_dii()
        send_telegram_text(chat_id, f"📈 <b>LIVE MARKET, VIX & FII/DII</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines) + f"\n\n🏦 <b>FII / DII Cash:</b>\n{fii}")
        return
    if action == "alpha":
        send_telegram_text(chat_id, "🔥 Live Contrarian & Base-Breakout (VCP) scan chal raha hai (~5 sec)...")
        def _scan_one(item):
            cname, sym, mcap = item
            tech = compute_technical_profile(sym)
            if not tech or tech["ret_5d"] >= 13.0 or tech["rsi14"] >= 75.0:
                return None
            if not (tech["is_vcp"] or tech["is_contrarian"]):
                return None
            fund = fetch_stock_fundamentals(sym)
            fs, _ = score_fundamental_quality(fund)
            tag = "Base Breakout (VCP)" if tech["is_vcp"] else f"Contrarian Fear Dip ({tech['drawdown_52w']:.0f}% off 52W)"
            tgt, sl = compute_target_sl(tech["cmp"], tech, "Short-Term")
            return f"• <b>{html.escape(cname)}</b> (<code>{sym}</code> • {mcap})\n   💰 ₹{tech['cmp']:,.1f} | 🎯 ₹{tgt:,.1f} | 🛑 ₹{sl:,.1f} | RSI {tech['rsi14']} | Quality {fs}/100\n   🏷️ <i>{tag}</i>"
        hits = []
        with ThreadPoolExecutor(max_workers=4) as ex:
            for r in ex.map(_scan_one, CONTRARIAN_UNIVERSE[:14]):
                if r:
                    hits.append(r)
        if not hits:
            send_telegram_text(chat_id, "🔥 Abhi koi fresh non-FOMO VCP ya Contrarian dip qualify nahi hua.")
        else:
            send_telegram_text(chat_id, "🔥 <b>CONTRARIAN & BASE-BREAKOUT RADAR</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(hits[:8]) + "\n\n⚠️ <i>SEBI Warning: AI technical/fundamental scan hai, financial advice nahi.</i>")
        return

    cutoff = int(time.time()) - 86400
    if action == "red_flags":
        with DB_LOCK:
            rows = conn.execute("SELECT company_name, ticker, score, summary_hinglish, link FROM digest_queue WHERE created_at >= ? AND score <= -45 ORDER BY score ASC LIMIT 10", (cutoff,)).fetchall()
        title = "🚨 GOVERNANCE RED FLAGS & RISKS (24h)"
    elif action == "bull_catalysts":
        with DB_LOCK:
            rows = conn.execute("SELECT company_name, ticker, score, summary_hinglish, link FROM digest_queue WHERE created_at >= ? AND score >= 50 AND category IN ('Order / Contract', 'Promoter / FII-DII', 'Results / Turnaround') ORDER BY score DESC LIMIT 10", (cutoff,)).fetchall()
        title = "💰 BIG ORDERS, RESULTS & PROMOTER BUYS (24h)"
    elif action == "events":
        with DB_LOCK:
            ev = conn.execute("SELECT company_name, event_type, event_date, score, summary_hinglish FROM upcoming_events ORDER BY created_at DESC LIMIT 10").fetchall()
        if not ev:
            send_telegram_text(chat_id, "📅 Abhi koi upcoming corporate action / board meeting queued nahi hai.")
            return
        lines = [f"• <b>{html.escape(c)}</b> — {html.escape(et)} ({html.escape(ed)}) [{sc:+d}]\n   {html.escape(sm[:110])}" for c, et, ed, sc, sm in ev]
        send_telegram_text(chat_id, "📅 <b>UPCOMING RESULTS & CORP ACTIONS</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(lines)[:3700])
        return
    else:
        return

    if not rows:
        send_telegram_text(chat_id, f"<b>{title}</b>\n\nPichle 24 ghante me koi matching live filing nahi mili.")
        return
    lines = [f"{'🟢' if sc >= 0 else '🔴'} <b>{html.escape(c)}</b> (<code>{html.escape(s)}</code> | <b>{sc:+d}</b>)\n   {html.escape(sm[:150])}" for c, s, sc, sm, _ in rows]
    send_telegram_text(chat_id, f"<b>{title}</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(lines)[:3700])


# ---------------------------------------------------------------------------
# Universal Stock / Company Research, Battle & Custom Price Alerts
# ---------------------------------------------------------------------------

def _extract_stock_candidate(text: str) -> str:
    noise = (
        r"\b(abhi|buy|sell|hold|karu|karun|kare|kya|ya|wait|long|term|short|swing|"
        r"target|sl|stop|loss|price|cmp|news|kaisa|kaisi|hai|he|ho|bro|batao|bata|"
        r"should|i|for|me|in|the|is|this|good|to|share|stock|stocks|ke|ka|ki|pe|par|"
        r"lene|lena|bech|bechna|chahiye|analysis|review|view|outlook|today|tomorrow|kal|aaj)\b"
    )
    cleaned = re.sub(noise, " ", (text or ""), flags=re.I)
    cleaned = re.sub(r"[?!.,:/]+", " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def send_deep_stock_report(client: genai.Client | None, chat_id: str, query_text: str, raw_question: str = "") -> None:
    candidate = _extract_stock_candidate(query_text) or query_text
    resolved = resolve_indian_stock_via_yahoo(candidate)
    if not resolved:
        # General Indian market Q&A OR Unlisted/AMC/Pre-IPO company briefing
        ai_txt = ""
        if client and time.time() >= _GEMINI_COOLDOWN_UNTIL:
            prompt = (
                f"User asked: {raw_question or query_text}\n"
                "You are an 8-year experienced Indian stock market analyst.\n"
                "Answer clearly in crisp Hinglish (under 200 words):\n"
                "- If it's an unlisted/AMC/pre-IPO company, cover listing status, business, listed peers & takeaway.\n"
                "- If it's a general stock market/trading/strategy/macro question, give practical, actionable Indian market guidance.\n"
                "Never say 'ticker nahi mila' or 'I don't know'."
            )
            for m in (GEMINI_MODEL, FALLBACK_MODEL):
                try:
                    resp = client.models.generate_content(model=m, contents=prompt)
                    if resp.text:
                        ai_txt = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", html.escape(resp.text.strip()))
                        break
                except Exception as exc:
                    if "429" in str(exc) or "RESOURCE_EXHAUSTED" in str(exc):
                        break
        send_telegram_text(
            chat_id,
            f"🧠 <b>DEEPX ANALYST: {html.escape((raw_question or query_text)[:55])}</b>\n━━━━━━━━━━━━━━━━━━\n\n"
            f"{ai_txt or 'Abhi AI quota cooldown par hai — thodi der me dobara puchhein ya seedha stock ticker likhein (e.g. TCS).'}"
            f"\n\n⚠️ <i>SEBI Warning: Yeh research/education purpose ke liye hai, SEBI-registered advice nahi.</i>",
        )
        return

    off_name, sym = resolved
    q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
    tech = compute_technical_profile(sym)
    fund = fetch_stock_fundamentals(sym)
    fs, _ = score_fundamental_quality(fund)
    cmp_p = (q or {}).get("price") or (tech or {}).get("cmp") or 0.0
    tgt, sl = compute_target_sl(cmp_p, tech, "Short-Term") if cmp_p > 0 else (0.0, 0.0)

    ai_verdict = ""
    if client and cmp_p > 0 and time.time() >= _GEMINI_COOLDOWN_UNTIL:
        prompt = (
            f"User Question: {raw_question or query_text}\n"
            f"Stock: {off_name} ({sym}) | CMP: ₹{cmp_p:.2f} | RSI14: {(tech or {}).get('rsi14')} | "
            f"52W Drawdown: {(tech or {}).get('drawdown_52w')}% | Support: ₹{(tech or {}).get('support')} | Resistance: ₹{(tech or {}).get('resistance')} | "
            f"PE: {fund.get('pe')} | ROE: {fund.get('roe')} | Promoter: {fund.get('promoter_pct')}\n"
            "As an 8-year Indian market veteran, answer the user's exact question in 3 crisp Hinglish bullets:\n"
            "1. Clear Verdict (BUY / WAIT FOR DIP / AVOID) with exact entry zone\n"
            "2. Fundamental + Technical reason\n"
            "3. Key risk & Stop-Loss discipline."
        )
        for m in (GEMINI_MODEL, FALLBACK_MODEL):
            try:
                resp = client.models.generate_content(model=m, contents=prompt)
                if resp.text:
                    ai_verdict = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", html.escape(resp.text.strip()))[:1100]
                    break
            except Exception as exc:
                if "429" in str(exc) or "RESOURCE_EXHAUSTED" in str(exc):
                    break

    if not ai_verdict and tech:
        rsi = tech.get("rsi14", 50)
        verdict = "WAIT FOR DIP (Overbought)" if rsi >= 70 else ("ACCUMULATE / BUY NEAR SUPPORT" if rsi <= 48 else "BUY ON DIPS / HOLD")
        ai_verdict = (
            f"• <b>Verdict:</b> {verdict} (Support ₹{tech['support']:,.1f}, Resistance ₹{tech['resistance']:,.1f})\n"
            f"• <b>Setup:</b> RSI {rsi} | 52W High se {tech['drawdown_52w']:.1f}% | Fundamental Quality {fs}/100\n"
            f"• <b>Risk Rule:</b> Strict Stop-Loss ₹{sl:,.1f} ke niche close par exit karein."
        )

    dot = "🟢" if (q or {}).get("pct", 0) >= 0 else "🔴"
    msg = (
        f"{dot} <b>{html.escape(off_name)}</b> (<code>{sym}</code>)\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"💰 <b>CMP:</b> ₹{cmp_p:,.2f} ({(q or {}).get('pct', 0):+.2f}%)\n"
        f"🎯 <b>Swing Target:</b> ₹{tgt:,.2f} | 🛑 <b>SL:</b> ₹{sl:,.2f}\n"
        f"📊 <b>Fundamentals ({fs}/100):</b> PE {fund.get('pe') or '-'} • ROE {fund.get('roe') or '-'} • Prom {fund.get('promoter_pct') or '-'}\n"
        f"📈 <b>Technicals:</b> RSI {(tech or {}).get('rsi14', '-')} • Sup ₹{(tech or {}).get('support', '-')} • Res ₹{(tech or {}).get('resistance', '-')}\n\n"
        f"🧠 <b>8-Year Analyst Verdict:</b>\n{ai_verdict or 'Technical & fundamental data upar diya gaya hai.'}\n\n"
        f"⚠️ <i>SEBI Warning: Yeh AI research hai, SEBI-registered advice nahi.</i>"
    )
    send_telegram_text(chat_id, msg)
    send_stock_chart_image(chat_id, sym, off_name, tech)


def send_stock_vs_stock(chat_id: str, s1_q: str, s2_q: str) -> None:
    r1 = resolve_indian_stock_via_yahoo(s1_q)
    r2 = resolve_indian_stock_via_yahoo(s2_q)
    if not r1 or not r2:
        send_telegram_text(chat_id, "⚔️ Dono valid Indian stock names likhein — e.g., <code>TCS vs Infosys</code>")
        return
    blocks = []
    for name, sym in (r1, r2):
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO") or {}
        f = fetch_stock_fundamentals(sym)
        t = compute_technical_profile(sym) or {}
        fs, _ = score_fundamental_quality(f)
        blocks.append(
            f"🔹 <b>{html.escape(name)} ({sym})</b>\n"
            f"   CMP: ₹{q.get('price', 0):,.1f} ({q.get('pct', 0):+.1f}%) | Quality: <b>{fs}/100</b>\n"
            f"   PE: {f.get('pe') or '-'} | ROE: {f.get('roe') or '-'} | Prom: {f.get('promoter_pct') or '-'} | RSI: {t.get('rsi14', '-')}"
        )
    send_telegram_text(chat_id, "⚔️ <b>STOCK vs STOCK COMPARISON</b>\n━━━━━━━━━━━━━━━━━━\n\n" + "\n\n".join(blocks))


def check_custom_price_alerts(conn: sqlite3.Connection) -> None:
    with DB_LOCK:
        rows = conn.execute("SELECT id, chat_id, symbol, target_price, direction FROM price_alerts WHERE triggered = 0 LIMIT 25").fetchall()
    for aid, cid, sym, tgt, direction in rows:
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        if not q:
            continue
        hit = (direction == "above" and q["price"] >= tgt) or (direction == "below" and q["price"] <= tgt)
        if hit:
            with DB_LOCK:
                conn.execute("UPDATE price_alerts SET triggered = 1 WHERE id = ?", (aid,))
                conn.commit()
            send_telegram_text(cid, f"🔔 <b>PRICE ALERT HIT: {html.escape(sym)}</b>\n💰 Live Price: <b>₹{q['price']:,.2f}</b> (Target ₹{tgt:,.2f} {direction})")


# ---------------------------------------------------------------------------
# Natural Language Chat Processor & Telegram Polling
# ---------------------------------------------------------------------------

def process_natural_message(client: genai.Client | None, conn: sqlite3.Connection, chat_id: str, text: str) -> None:
    txt = (text or "").strip()
    low = txt.lower()

    # 0. Budget-based F&O Setup (after tapping button OR asking in natural language)
    awaiting_b = get_state(conn, f"awaiting_fno_budget:{chat_id}", "0") == "1"
    fno_intent = any(k in low for k in ("fno", "f&o", "future", "option", "call", "put", "budget", "setup"))
    if awaiting_b or fno_intent:
        b = parse_budget_inr(txt)
        if b:
            set_state(conn, f"awaiting_fno_budget:{chat_id}", "0")
            send_telegram_text(chat_id, f"🔍 ₹{b:,.0f} budget me sabhi Indices (NIFTY, BANKNIFTY, SENSEX, FINNIFTY) & F&O companies scan ho rahi hain (~5 sec)...")
            send_telegram_text(chat_id, build_fno_budget_setup(b, conn=conn))
            return
        if awaiting_b and not any(k in low for k in ("cancel", "stop", "exit", "no")):
            send_telegram_text(chat_id, "⚠️ Please sahi budget likhein — jaise: <code>5k</code>, <code>15000</code>, <code>50 thousand</code>, ya <code>1 lakh</code>.")
            return
        set_state(conn, f"awaiting_fno_budget:{chat_id}", "0")

    # 1. Custom Natural-Language Alert Threshold ("muje sirf 85+ impact vala news bhejna", "score 80+ set karo")
    m_sc = re.search(r"(?:sirf|only|score|impact|threshold|above|over)?\s*(\d{2,3})\s*\+?(?:\s*(?:impact|score|news|alert|alerts|vala|wala|se upar))?", low)
    if m_sc and any(k in low for k in ("impact", "score", "news", "alert", "bhejna", "bhejo", "send", "set")):
        val = max(25, min(95, int(m_sc.group(1))))
        mode = "all" if val <= 35 else "smart"
        update_subscriber_prefs(conn, chat_id, instant_mode=mode, min_instant_score=val, only_top_picks=0)
        send_telegram_text(
            chat_id,
            f"✅ <b>Custom Alert Filter Set: {val}+ Impact!</b>\nAb aapko market ke sirf <b>{val}+</b> (aur Watchlist ke 50+) instant alerts milenge.",
        )
        return

    # 2. Natural-Language Cap / Watchlist-Only Filter
    if any(k in low for k in ("sirf large cap", "only large cap")):
        update_subscriber_prefs(conn, chat_id, instant_cap="large", only_top_picks=0)
        send_telegram_text(chat_id, "✅ Filter set: <b>Sirf Large Cap</b> stocks ke instant alerts milenge.")
        return
    if any(k in low for k in ("sirf mid cap", "only mid cap")):
        update_subscriber_prefs(conn, chat_id, instant_cap="mid", only_top_picks=0)
        send_telegram_text(chat_id, "✅ Filter set: <b>Sirf Mid Cap</b> stocks ke instant alerts milenge.")
        return
    if any(k in low for k in ("sirf small cap", "only small cap")):
        update_subscriber_prefs(conn, chat_id, instant_cap="small", only_top_picks=0)
        send_telegram_text(chat_id, "✅ Filter set: <b>Sirf Small Cap</b> stocks ke instant alerts milenge.")
        return
    if any(k in low for k in ("sirf watchlist", "only watchlist")):
        update_subscriber_prefs(conn, chat_id, watchlist_only=1, only_top_picks=0)
        send_telegram_text(chat_id, "✅ <b>Watchlist-Only Mode ON!</b> Ab sirf aapki Watchlist stocks ke 50+ alerts milenge.")
        return

    # 3. Stock vs Stock
    m_vs = re.match(r"^([a-zA-Z0-9 &.-]{2,25})\s+vs\.?\s+([a-zA-Z0-9 &.-]{2,25})$", txt, re.I)
    if m_vs:
        send_stock_vs_stock(chat_id, m_vs.group(1), m_vs.group(2))
        return

    # 4. Custom Price Alert ("Alert TCS 4200")
    m_al = re.match(r"^alert\s+([a-zA-Z0-9&.-]+)\s+(\d+(?:\.\d+)?)$", txt, re.I)
    if m_al:
        res = resolve_indian_stock_via_yahoo(m_al.group(1))
        sym = res[1] if res else m_al.group(1).upper()
        tgt = float(m_al.group(2))
        q = fetch_yahoo_quote_details(f"{sym}.NS") or fetch_yahoo_quote_details(f"{sym}.BO")
        direction = "below" if (q and q["price"] > tgt) else "above"
        with DB_LOCK:
            conn.execute("INSERT INTO price_alerts (chat_id, symbol, target_price, direction, triggered, created_at) VALUES (?, ?, ?, ?, 0, ?)", (chat_id, sym, tgt, direction, int(time.time())))
            conn.commit()
        send_telegram_text(chat_id, f"🔔 Alert set! <b>{sym}</b> jab <b>₹{tgt:,.2f}</b> ({direction}) touch karega tab turant notification aayega.")
        return

    # 5. Only Daily Top Picks Mode
    if "sirf" in low and ("top" in low or "pick" in low or "daily list" in low):
        update_subscriber_prefs(conn, chat_id, only_top_picks=1)
        send_telegram_text(chat_id, "✅ <b>Only Top Picks Mode ON!</b> Ab aapko sirf subah 9:35 AM Top Picks aur 4:00 PM Report milegi (instant alerts paused). Wapas normal karne ke liye /menu se All Alerts ON dabayein.")
        return

    # 6. Watchlist Add / Remove (supports single OR multi-stock separated by , ; or newline)
    if any(k in low for k in ("watchlist me add", "add karo", "add to watchlist", "watchlist add")):
        cleaned_all = re.sub(r"\b(ko|watchlist|me|mein|add|karo|kar|do|to|my|please)\b", "", txt, flags=re.I).strip()
        raw_parts = [p.strip() for p in re.split(r"[,;\n]+", cleaned_all) if p.strip()]
        pref = get_subscriber_pref(conn, chat_id)
        entries = parse_watchlist_entries(pref["watchlist"])
        added: list[tuple[str, str]] = []
        failed: list[str] = []
        for rp in raw_parts:
            res = resolve_indian_stock_via_yahoo(rp)
            if not res:
                failed.append(rp)
                continue
            if not any(s == res[1] for _, s in entries):
                entries.append(res)
            added.append(res)
        if not added:
            send_telegram_text(chat_id, "⚠️ Stock name clear nahi mila — e.g., <code>HDFC Bank add karo</code>")
            return
        update_subscriber_prefs(conn, chat_id, watchlist=",".join(f"{n}|{s}" for n, s in entries))
        added_txt = "\n".join(f"• <b>{html.escape(n)}</b> (<code>{s}</code>)" for n, s in added)
        miss_txt = f"\n\n⚠️ Not matched: {html.escape(', '.join(failed))}" if failed else ""
        send_telegram_text(chat_id, f"⭐ <b>Watchlist Updated ({len(entries)} stocks total)</b>\n{added_txt}{miss_txt}")
        return

    if any(k in low for k in ("watchlist se hata", "remove karo", "hatao", "delete from watchlist")):
        cleaned = re.sub(r"\b(ko|watchlist|se|hatao|hata|do|remove|karo|delete|from|my)\b", "", txt, flags=re.I).strip().lower()
        pref = get_subscriber_pref(conn, chat_id)
        entries = [e for e in parse_watchlist_entries(pref["watchlist"]) if cleaned not in e[0].lower() and cleaned != e[1].lower()]
        update_subscriber_prefs(conn, chat_id, watchlist=",".join(f"{n}|{s}" for n, s in entries))
        send_telegram_text(chat_id, f"🗑️ Watchlist update ho gayi!\n\n{format_watchlist_display(','.join(f'{n}|{s}' for n, s in entries))}")
        return

    # 7. Market Outlook / Nifty / Sensex / Top Picks / Performance shortcuts
    if any(k in low for k in ("nifty", "sensex", "kal market", "market kaisa")):
        run_scanner_action(conn, chat_id, "market")
        return
    if any(k in low for k in ("top picks", "top 10", "top 12", "aaj ke picks")):
        send_daily_top_picks(conn, chat_id)
        return
    if any(k in low for k in ("monthly", "weekly", "performance", "report")):
        send_performance_hub(chat_id)
        return

    # 8. Universal Stock Buy/Wait Analysis OR General Market Q&A
    send_deep_stock_report(client, chat_id, txt, raw_question=txt)


def register_bot_commands() -> None:
    cmds = [
        {"command": "menu", "description": "Main Menu (Clean Dashboard)"},
        {"command": "picks", "description": "Today's Top Picks"},
        {"command": "perf", "description": "Performance Hub (Daily/Weekly/Monthly)"},
        {"command": "news", "description": "Market Newspaper (24h)"},
        {"command": "brain", "description": "Self-Learning AI Brain"},
        {"command": "settings", "description": "Alert Settings"},
        {"command": "stop", "description": "Stop All Alerts"},
    ]
    try:
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setMyCommands", json={"commands": cmds}, timeout=8)
    except Exception:
        pass


def sync_telegram_updates(client: genai.Client | None, conn: sqlite3.Connection) -> None:
    if not TELEGRAM_BOT_TOKEN:
        return
    offset = int(get_state(conn, "tg_offset", "0") or "0")
    try:
        r = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 15, "allowed_updates": json.dumps(["message", "callback_query"])},
            timeout=20,
        )
        if r.status_code != 200:
            return
        updates = r.json().get("result", [])
    except Exception:
        return

    for upd in updates:
        uid = int(upd.get("update_id", 0))
        if uid >= offset:
            offset = uid + 1
            set_state(conn, "tg_offset", str(offset))

        cb = upd.get("callback_query")
        if cb:
            cb_id = cb.get("id", "")
            data = cb.get("data", "")
            chat_id = str(cb.get("message", {}).get("chat", {}).get("id", ""))
            answer_callback_query(cb_id)
            if not chat_id or is_blocked_user(conn, chat_id):
                continue

            if data == "menu:home":
                send_main_dashboard(conn, chat_id)
            elif data == "menu:top_picks":
                send_daily_top_picks(conn, chat_id)
            elif data == "menu:perf_hub":
                send_performance_hub(chat_id)
            elif data == "menu:newspaper":
                send_newspaper_card(conn, chat_id=chat_id)
            elif data == "menu:scanners":
                send_scanners_menu(chat_id)
            elif data == "menu:settings":
                send_settings_menu(conn, chat_id)
            elif data == "menu:watchlist":
                pref = get_subscriber_pref(conn, chat_id)
                send_telegram_text(chat_id, f"⭐ <b>MY WATCHLIST</b>\n━━━━━━━━━━━━━━━━━━\n{format_watchlist_display(pref['watchlist'])}\n\n➕ Add karne ke liye likhein: <code>TCS add karo</code>\n🗑️ Hatane ke liye likhein: <code>TCS hatao</code>")
            elif data == "menu:score_guide":
                send_telegram_text(
                    chat_id,
                    "📊 <b>IMPACT SCORE GUIDE (-100 to +100)</b>\n━━━━━━━━━━━━━━━━━━\n"
                    "• <b>+75 to +100:</b> 1–2 Days Immediate Bullish\n"
                    "• <b>+50 to +74:</b> Within 1 Month Bullish\n"
                    "• <b>+25 to +49:</b> 1–2 Months Medium Bullish (MoUs capped at +25)\n"
                    "• <b>-75 to -100:</b> Governance Red Flag / Heavy Bearish\n"
                    "• Default Instant Alerts: <b>75+</b> | Watchlist Stocks: <b>50+</b> (All News <b>25+</b> mode Settings me hai)",
                )
            elif data == "perf:today":
                send_daily_4pm_report(conn, chat_id=chat_id)
            elif data == "perf:yesterday":
                send_yesterday_picks_report(conn, chat_id)
            elif data == "perf:weekly":
                send_weekly_report(conn, chat_id=chat_id)
            elif data == "perf:monthly":
                send_monthly_report(conn, chat_id=chat_id)
            elif data == "perf:monthly_no":
                send_telegram_text(chat_id, "👍 Thik hai — jab dekhna ho tab <b>📊 Performance Hub</b> se dekh sakte hain.")
            elif data == "noop":
                continue
            elif data.startswith("news:"):
                parts_n = data.split(":")
                n_mode = parts_n[1] if len(parts_n) >= 2 else "all"
                try:
                    n_page = int(parts_n[2]) if len(parts_n) >= 3 else 1
                except ValueError:
                    n_page = 1
                cb_msg_id = cb.get("message", {}).get("message_id")
                send_filtered_newspaper(conn, chat_id, n_mode, page=n_page, message_id=cb_msg_id if len(parts_n) >= 3 else None)
            elif data.startswith("scan:"):
                run_scanner_action(conn, chat_id, data.split(":", 1)[1])
            elif data == "pref:mode_default65":
                update_subscriber_prefs(conn, chat_id, instant_mode="smart", min_instant_score=DEFAULT_FLASH_SCORE, instant_cap="all", watchlist_only=0, only_top_picks=0)
                send_telegram_text(chat_id, "✅ <b>All Smart Alerts ON!</b> (Strict 75+ Impact & Watchlist)")
            elif data == "pref:mode_all":
                update_subscriber_prefs(conn, chat_id, instant_mode="all", min_instant_score=NEWSPAPER_MIN_ABS_SCORE, only_top_picks=0)
                send_telegram_text(chat_id, "⚡ <b>All News Mode ON!</b> (25+ Impact Score turant aayega)")
            elif data.startswith("pref:cap_"):
                cap = data.split("_", 1)[1]
                update_subscriber_prefs(conn, chat_id, instant_cap=cap)
                send_settings_menu(conn, chat_id)
            elif data == "pref:toggle_wl_only":
                pref = get_subscriber_pref(conn, chat_id)
                update_subscriber_prefs(conn, chat_id, watchlist_only=0 if pref["watchlist_only"] else 1)
                send_settings_menu(conn, chat_id)
            elif data == "pref:toggle_news":
                pref = get_subscriber_pref(conn, chat_id)
                update_subscriber_prefs(conn, chat_id, digest_enabled=0 if pref["digest_enabled"] else 1)
                send_settings_menu(conn, chat_id)
            continue

        msg = upd.get("message")
        if not msg:
            continue
        chat_id = str(msg.get("chat", {}).get("id", ""))
        text = (msg.get("text") or "").strip()
        if not chat_id or not text:
            continue
        user = msg.get("from", {})
        if text.startswith("/stop"):
            remove_subscriber(conn, chat_id)
            send_telegram_text(chat_id, "🔕 Sabhi alerts band kar diye gaye hain. Dobara chalu karne ke liye /start dabayein.")
            continue
        if is_blocked_user(conn, chat_id):
            continue
        add_subscriber(conn, chat_id, user.get("username", ""), user.get("first_name", ""))

        if text.startswith(("/start", "/menu")):
            send_main_dashboard(conn, chat_id)
        elif text.startswith("/picks"):
            send_daily_top_picks(conn, chat_id)
        elif text.startswith("/perf"):
            send_performance_hub(chat_id)
        elif text.startswith("/news"):
            send_newspaper_card(conn, chat_id=chat_id)
        elif text.startswith("/brain"):
            send_ai_brain_dashboard(conn, chat_id)
        elif text.startswith("/purgepick") and chat_id in ADMIN_CHAT_IDS:
            parts_p = text.split()
            if len(parts_p) >= 2:
                psym = re.sub(r"[^A-Z0-9]", "", parts_p[1].upper())
                today_p = datetime.now(IST).strftime("%Y-%m-%d")
                with DB_LOCK:
                    c1 = conn.execute("DELETE FROM stock_picks_history WHERE symbol = ? AND pick_date = ?", (psym, today_p)).rowcount
                    c2 = conn.execute("DELETE FROM brain_winning_lessons WHERE symbol = ? AND trade_date = ?", (psym, today_p)).rowcount
                    c3 = conn.execute("DELETE FROM brain_postmortem_lessons WHERE symbol = ? AND trade_date = ?", (psym, today_p)).rowcount
                    conn.commit()
                send_telegram_text(chat_id, f"🧹 Cleaned <b>{psym}</b> ({today_p}): picks={c1}, win_lessons={c2}, pm_lessons={c3}")
            else:
                send_telegram_text(chat_id, "Usage: <code>/purgepick UNIMECH</code>")
        elif text.startswith("/sectors"):
            send_telegram_text(chat_id, "📡 14 Sectors scan ho rahe hain (~5 sec)...")
            threading.Thread(target=run_sector_wave_radar_scan, args=(client, conn, subs, chat_id), daemon=True).start()
        elif text.startswith("/fnoreport"):
            send_telegram_text(chat_id, run_daily_fno_learning_engine(conn, send_admin_summary=False, return_admin=(chat_id in ADMIN_CHAT_IDS)))
        elif text.startswith("/fno"):
            b = parse_budget_inr(text)
            if b:
                send_telegram_text(chat_id, f"🔍 ₹{b:,.0f} budget me sabhi Indices & F&O stocks scan ho rahe hain (~5 sec)...")
                send_telegram_text(chat_id, build_fno_budget_setup(b, conn=conn))
            else:
                send_fno_budget_prompt(conn, chat_id)
        elif text.startswith("/bulk"):
            bd = fetch_nse_bulk_deals_text()
            send_telegram_text(chat_id, f"🏦 <b>NSE INSTITUTIONAL BULK / BLOCK DEALS</b>\n━━━━━━━━━━━━━━━━━━\n{bd}")
        elif text.startswith("/settings"):
            send_settings_menu(conn, chat_id)
        else:
            process_natural_message(client, conn, chat_id, text)


# ---------------------------------------------------------------------------
# Scheduled Briefings & Dual-Speed News Cycles
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# 14-Sector Wave Spike Radar + Auto News Research & Target Engine (Zero Spam)
# ---------------------------------------------------------------------------

SECTOR_RADAR_BASKETS: dict[str, dict] = {
    "EV Bus & Clean Mobility": {
        "icon": "🚌", "keywords": ("ev", "e-bus", "electric bus", "pm e-drive", "fame", "mobility", "jbm", "olectra"),
        "stocks": ["JBMA", "OLECTRA", "ASHOKLEY", "TATAMOTORS"],
    },
    "Railways & Kavach": {
        "icon": "🚆", "keywords": ("rail", "railway", "kavach", "vande bharat", "rvnl", "ircon", "wagon", "titagarh"),
        "stocks": ["RVNL", "IRCON", "TITAGARH", "HBLPOWER", "RAILTEL"],
    },
    "Defence & Aerospace": {
        "icon": "🛡️", "keywords": ("defence", "defense", "dac", "mod", "hal", "bel", "mazdock", "missile", "fighter"),
        "stocks": ["HAL", "BEL", "MAZDOCK", "BDL", "COCHINSHIP"],
    },
    "Solar & Renewables": {
        "icon": "☀️", "keywords": ("solar", "renewable", "surya ghar", "waaree", "wind", "green energy", "suzlon", "mnre"),
        "stocks": ["WAAREEENER", "PREMIERENE", "BORORENEW", "TATAPOWER", "SUZLON"],
    },
    "PSU Banks": {
        "icon": "🏦", "keywords": ("psu bank", "rbi", "repo", "crr", "credit growth", "sbi", "pnb", "canara"),
        "stocks": ["SBIN", "BANKBARODA", "PNB", "CANBK"],
    },
    "Private Banks & NBFC": {
        "icon": "💳", "keywords": ("hdfc", "icici", "nbfc", "rbi", "interest rate", "lending", "fintech"),
        "stocks": ["HDFCBANK", "ICICIBANK", "AXISBANK", "BAJFINANCE"],
    },
    "IT & AI Services": {
        "icon": "💻", "keywords": ("it", "software", "fed", "nasdaq", "ai", "deal win", "tcs", "infosys"),
        "stocks": ["TCS", "INFY", "HCLTECH", "WIPRO", "PERSISTENT"],
    },
    "Pharma & Healthcare": {
        "icon": "💊", "keywords": ("usfda", "pharma", "drug", "fda", "tariff", "approval", "eir", "sun pharma"),
        "stocks": ["SUNPHARMA", "CIPLA", "DRREDDY", "LUPIN", "DIVISLAB"],
    },
    "Power & Transmission": {
        "icon": "⚡", "keywords": ("power", "grid", "transmission", "transformer", "ntpc", "cea", "peak demand"),
        "stocks": ["NTPC", "POWERGRID", "TORNTPOWER", "TATAPOWER", "CGPOWER"],
    },
    "Fertilizers & Agri": {
        "icon": "🌾", "keywords": ("fertilizer", "fertiliser", "urea", "subsidy", "monsoon", "agri", "dap", "msp"),
        "stocks": ["FACT", "RCF", "CHAMBLFERT", "GNFC"],
    },
    "Metals & Mining": {
        "icon": "⛏️", "keywords": ("steel", "aluminium", "copper", "china stimulus", "tariff", "metal", "safeguard duty"),
        "stocks": ["TATASTEEL", "HINDALCO", "JSWSTEEL", "VEDL", "NATIONALUM"],
    },
    "Pipes & Water Infra": {
        "icon": "🚰", "keywords": ("pipe", "pvc", "jal jeevan", "water", "astral", "supreme", "finolex"),
        "stocks": ["ASTRAL", "SUPREMEIND", "PRINCEPIPE", "FINPIPE"],
    },
    "Realty & Housing": {
        "icon": "🏢", "keywords": ("realty", "real estate", "housing", "rbi", "home loan", "pre-sales", "dlf"),
        "stocks": ["DLF", "GODREJPROP", "OBEROIRLTY", "PRESTIGE"],
    },
    "Shipping & Ports": {
        "icon": "🚢", "keywords": ("port", "shipping", "freight", "baltic", "red sea", "vessel", "cargo"),
        "stocks": ["ADANIPORTS", "SCI", "GESHIP", "JSWINFRA"],
    },
}

_SECTOR_PREV_PCT: dict[str, float] = {}


def _expected_move_pct_band(abs_score: int) -> tuple[float, float]:
    if abs_score >= 85:
        return (6.0, 10.0)
    if abs_score >= 70:
        return (4.0, 7.0)
    if abs_score >= 50:
        return (2.5, 5.0)
    return (1.5, 3.0)


_GENERIC_SECTOR_WORDS = {
    "it", "bank", "banks", "power", "gas", "oil", "software", "tech", "india",
    "ltd", "limited", "energy", "auto", "pharma", "health", "care", "infra",
    "metal", "metals", "defence", "defense", "rail", "real", "estate", "solar",
}


def _match_sector_local_news(
    conn: sqlite3.Connection,
    sector_name: str,
    direction: str,
    cfg: dict,
) -> list[str]:
    """Matches ONLY fresh (last 8h, strong |score| >= 60) direction-aligned local news for the sector."""
    stock_syms = {s.lower() for s in cfg.get("stocks", [])}
    policy_kws = [
        k.strip().lower()
        for k in cfg.get("keywords", [])
        if k.strip() and k.strip().lower() not in _GENERIC_SECTOR_WORDS and len(k.strip()) >= 4
    ]
    hits: list[str] = []
    try:
        cutoff = int(time.time()) - (8 * 3600)
        with DB_LOCK:
            rows = conn.execute(
                "SELECT company_name, summary_hinglish, score FROM digest_queue WHERE created_at >= ? ORDER BY id DESC LIMIT 80",
                (cutoff,),
            ).fetchall()
        for cn, summ, sc in rows:
            sc_i = int(sc or 0)
            if direction == "BULLISH" and sc_i < 60:
                continue
            if direction == "BEARISH" and sc_i > -60:
                continue
            blob = f"{(cn or '').lower()} {(summ or '').lower()}"
            sym_hit = any(re.search(rf"\b{re.escape(sym)}\b", blob) for sym in stock_syms)
            kw_hit = any(re.search(rf"\b{re.escape(k)}\b", blob) for k in policy_kws)
            if sym_hit or kw_hit:
                hits.append(f"[{sc_i:+d}] {cn}: {(summ or '')[:140]}")
                if len(hits) >= 4:
                    break
    except Exception:
        pass
    return hits


def _research_sector_wave_with_ai(
    client: genai.Client | None,
    conn: sqlite3.Connection,
    sector_name: str,
    direction: str,
    quotes: list[dict],
) -> dict:
    """Strictly requires REAL TODAY news catalyst + live stock move. Never returns fake generic reasons."""
    cfg = SECTOR_RADAR_BASKETS[sector_name]
    local_hits = _match_sector_local_news(conn, sector_name, direction, cfg)
    has_local = bool(local_hits)

    default_score = 72 if direction == "BULLISH" else -72
    out = {
        "has_verified_catalyst": has_local,
        "impact_score": default_score,
        "summary_hinglish": local_hits[0][:180] if has_local else "",
        "top_stocks": [q["sym"] for q in quotes[:3]],
        "ratings": {},
        "source_note": "Fresh local news + live tape" if has_local else "No fresh news found",
    }

    if client is None:
        return out

    try:
        now_ist = datetime.now(IST).strftime("%d %b %Y %H:%M IST")
        today_only = datetime.now(IST).strftime("%d %b %Y")
        tape_txt = ", ".join(f"{q['sym']} Rs {q['price']:.1f} ({q['pct']:+.2f}%)" for q in quotes)
        local_txt = "\n".join(local_hits) or "No matching local headlines yet."
        prompt = (
            f"You are an 8-year Indian stock market sector analyst ({now_ist}).\n"
            f"Sector '{sector_name}' is showing a live {direction} price move.\n"
            f"Live Basket Prices: {tape_txt}\n"
            f"Recent Bot News Matches (last 8h):\n{local_txt}\n\n"
            f"Use Google Search to check if there is a REAL, BREAKING news catalyst from TODAY ({today_only}) specifically causing this {sector_name} move (policy, tender, tariff, USFDA, RBI, SEBI, major earnings/order).\n"
            f"Ignore yesterday's news, generic market drift, or unrelated smallcap news.\n"
            f"Return STRICT JSON ONLY:\n"
            f'{{"has_verified_catalyst": true or false, '
            f'"impact_score": -100 to 100 (int, 0 if no real catalyst, positive if bullish else negative), '
            f'"summary_hinglish": "2 crisp Hinglish lines explaining exact TODAY news trigger & impact (empty string if false)", '
            f'"top_stocks": ["SYM1", "SYM2", "SYM3"], '
            f'"ratings": {{"SYM1": "HIGH - short reason", "SYM2": "HIGH - short reason"}}}}'
        )
        active_client = _get_active_gemini_client(client)
        g_cfg = types.GenerateContentConfig(
            tools=[types.Tool(google_search=types.GoogleSearch())],
            temperature=0.1,
        )
        resp = None
        for m in (GEMINI_MODEL, FALLBACK_MODEL):
            try:
                resp = active_client.models.generate_content(model=m, contents=prompt, config=g_cfg)
                if resp and getattr(resp, "text", ""):
                    break
            except Exception:
                continue
        txt = (getattr(resp, "text", "") or "").strip() if resp else ""
        m_j = re.search(r"\{.*\}", txt, re.S)
        if m_j:
            parsed = json.loads(m_j.group(0))
            verified = bool(parsed.get("has_verified_catalyst"))
            sc_i = int(parsed.get("impact_score") or 0)
            if verified and abs(sc_i) >= 65 and str(parsed.get("summary_hinglish") or "").strip():
                out["has_verified_catalyst"] = True
                out["impact_score"] = max(-100, min(100, sc_i))
                out["summary_hinglish"] = str(parsed["summary_hinglish"]).strip()[:280]
                if isinstance(parsed.get("top_stocks"), list) and parsed["top_stocks"]:
                    out["top_stocks"] = [str(s).upper().strip() for s in parsed["top_stocks"][:4]]
                if isinstance(parsed.get("ratings"), dict):
                    out["ratings"] = {str(k).upper().strip(): str(v)[:80] for k, v in parsed["ratings"].items()}
                out["source_note"] = "TODAY Verified News + Live Tape"
            elif not has_local:
                out["has_verified_catalyst"] = False
                out["summary_hinglish"] = ""
    except Exception as exc:
        logger.debug("Sector AI research fallback: %s", exc)
    return out


def format_sector_wave_card(sector_name: str, direction: str, quotes: list[dict], ai_info: dict) -> str:
    icon = SECTOR_RADAR_BASKETS[sector_name]["icon"]
    is_bull = direction == "BULLISH"
    hdr_icon = "🟢" if is_bull else "🔴"
    sc = int(ai_info.get("impact_score") or (70 if is_bull else -70))
    lo_pct, hi_pct = _expected_move_pct_band(abs(sc))
    # Only include stocks actually moving WITH the wave direction (never show +target on a -4% stock!)
    aligned_quotes = [q for q in quotes if (q["pct"] >= 0.5 if is_bull else q["pct"] <= -0.5)]
    if not aligned_quotes:
        aligned_quotes = quotes[:2]
    q_map = {q["sym"]: q for q in aligned_quotes}
    ordered_syms = []
    for s in (ai_info.get("top_stocks") or []):
        if s in q_map and s not in ordered_syms:
            ordered_syms.append(s)
    for q in aligned_quotes:
        if q["sym"] not in ordered_syms:
            ordered_syms.append(q["sym"])
    ordered_syms = ordered_syms[:4]

    ratings = ai_info.get("ratings") or {}
    s_lines = []
    for rank, s in enumerate(ordered_syms, 1):
        q = q_map[s]
        pr = float(q["price"])
        tgt_lo = pr * (1.0 + lo_pct / 100.0) if is_bull else pr * (1.0 - hi_pct / 100.0)
        tgt_hi = pr * (1.0 + hi_pct / 100.0) if is_bull else pr * (1.0 - lo_pct / 100.0)
        r_txt = ratings.get(s, "HIGH Impact Peer" if rank <= 2 else "Sympathy Peer")
        s_lines.append(
            f"{rank}. <b>{s}</b> — ₹{pr:,.1f} (<b>{q['pct']:+.2f}%</b>) | {html.escape(r_txt)}\n"
            f"   🎯 Est. Move Target: <b>₹{tgt_lo:,.1f}–₹{tgt_hi:,.1f}</b> ({'+' if is_bull else '-'}{lo_pct:.1f}% to {'+' if is_bull else '-'}{hi_pct:.1f}%)"
        )

    return (
        f"{hdr_icon} {icon} <b>SECTOR WAVE ALERT: {sector_name.upper()} — {direction}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"⚡ <b>Sector Impact Score:</b> <b>{sc:+d}/100</b> | <i>{html.escape(ai_info.get('source_note', 'TODAY Verified News'))}</i>\n"
        f"📰 <b>News Reason:</b> {html.escape(ai_info.get('summary_hinglish', ''))}\n\n"
        f"🏆 <b>Top Most Impacted Stocks (Rated):</b>\n"
        + "\n".join(s_lines)
        + f"\n\n⚠️ <i>SEBI Warning: Verified news + live sector move estimate hai, financial advice nahi. Chased spikes me strict SL follow karein.</i>"
    )


def run_sector_wave_radar_scan(
    client: genai.Client | None,
    conn: sqlite3.Connection,
    subs: list[dict],
    force_report_chat_id: str | None = None,
) -> list[str]:
    """Scans all 14 sectors every 5 min. Sends alert ONLY when BOTH are true:
    1. Live stock hil-chal (>=2 stocks >= ±2.5% + leader >= ±3.5%, OR sudden 5-min jump >= ±1.5% on 2+ stocks)
    2. REAL TODAY verified news catalyst (fresh 8h local match |score|>=60 OR Gemini Search verified |score|>=65).
    Zero price-only spam. Max 1 card per 30 min, max 3/day.
    """
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    sent_k = f"sector_wave_sent:{today_str}"
    global_ts_k = f"sector_wave_global_last_ts:{today_str}"
    daily_cnt_k = f"sector_wave_daily_cnt:{today_str}"
    now_ts = int(time.time())

    with DB_LOCK:
        already = set((get_state(conn, sent_k, "") or "").split(","))
        already.discard("")
        last_global_ts = int(get_state(conn, global_ts_k, "0") or 0)
        daily_cnt = int(get_state(conn, daily_cnt_k, "0") or 0)

    if not force_report_chat_id:
        if daily_cnt >= 3 or (last_global_ts and (now_ts - last_global_ts) < 1800):
            return []

    triggered_cards: list[str] = []
    sector_snapshots: list[tuple[float, str]] = []
    candidates: list[dict] = []

    for sec_name, cfg in SECTOR_RADAR_BASKETS.items():
        quotes: list[dict] = []
        for sym in cfg["stocks"]:
            q = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(sym if ("." in sym or sym.startswith("^")) else f"{sym}.NS")
            if not q or float(q.get("price") or 0) <= 0:
                continue
            pct = float(q.get("pct") or 0.0)
            prev = _SECTOR_PREV_PCT.get(sym)
            jump5 = (pct - prev) if prev is not None else 0.0
            _SECTOR_PREV_PCT[sym] = pct
            quotes.append({"sym": sym, "price": float(q["price"]), "pct": pct, "jump5": jump5})
        if len(quotes) < 2:
            continue

        avg_pct = sum(q["pct"] for q in quotes) / len(quotes)
        sector_snapshots.append((avg_pct, f"{cfg['icon']} <b>{sec_name}:</b> {avg_pct:+.2f}% ({quotes[0]['sym']} {quotes[0]['pct']:+.1f}%, {quotes[1]['sym']} {quotes[1]['pct']:+.1f}%)"))

        bull_2 = [q for q in quotes if q["pct"] >= 2.5]
        bull_lead = [q for q in quotes if q["pct"] >= 3.5]
        bull_jump = [q for q in quotes if q["jump5"] >= 1.5 and q["pct"] >= 1.8]
        bear_2 = [q for q in quotes if q["pct"] <= -2.5]
        bear_lead = [q for q in quotes if q["pct"] <= -3.5]
        bear_jump = [q for q in quotes if q["jump5"] <= -1.5 and q["pct"] <= -1.8]

        direction = ""
        if (len(bull_2) >= 2 and bull_lead) or len(bull_jump) >= 2:
            direction = "BULLISH"
        elif (len(bear_2) >= 2 and bear_lead) or len(bear_jump) >= 2:
            direction = "BEARISH"
        if not direction:
            continue

        dedup_tag = f"{sec_name}:{direction}"
        if dedup_tag in already:
            continue

        quotes.sort(key=lambda x: x["pct"], reverse=(direction == "BULLISH"))
        local_hits = _match_sector_local_news(conn, sec_name, direction, cfg)
        candidates.append({
            "sec_name": sec_name,
            "direction": direction,
            "quotes": quotes,
            "avg_pct": avg_pct,
            "dedup_tag": dedup_tag,
            "has_local": bool(local_hits),
        })

    # Prioritize sectors that already have fresh local news, then strongest live move
    candidates.sort(key=lambda x: (1 if x["has_local"] else 0, abs(x["avg_pct"])), reverse=True)

    # Check up to top 2 candidates for REAL TODAY news catalyst; suppress everything without verified news!
    for cand in candidates[:2]:
        ai_info = _research_sector_wave_with_ai(client, conn, cand["sec_name"], cand["direction"], cand["quotes"])
        if not ai_info.get("has_verified_catalyst") or not ai_info.get("summary_hinglish"):
            # NO verified TODAY news -> SKIP silently! (Zero blind price-only spam!)
            continue
        card = format_sector_wave_card(cand["sec_name"], cand["direction"], cand["quotes"], ai_info)
        triggered_cards.append(card)
        already.add(cand["dedup_tag"])
        with DB_LOCK:
            set_state(conn, sent_k, ",".join(sorted(already)))
            if not force_report_chat_id:
                set_state(conn, global_ts_k, str(now_ts))
                set_state(conn, daily_cnt_k, str(daily_cnt + 1))
        if subs and not force_report_chat_id:
            broadcast_to_subscribers(conn, subs, card)
        break  # Strictly max 1 card per scan cycle

    if force_report_chat_id:
        sector_snapshots.sort(key=lambda x: abs(x[0]), reverse=True)
        txt = (
            "📡 <b>LIVE 14-SECTOR RADAR SNAPSHOT</b>\n"
            "━━━━━━━━━━━━━━━━━━\n"
            + ("\n".join(line for _, line in sector_snapshots[:10]) if sector_snapshots else "• Live quotes updating.")
            + ("\n\n" + triggered_cards[0] if triggered_cards else "\n\nℹ️ <i>Abhi koi news-backed sector wave nahi hai (sirf price drift par alert nahi jata — News + Hil-Chal dono zaroori hain).</i>")
        )
        send_telegram_text(force_report_chat_id, txt)
    return triggered_cards


# ---------------------------------------------------------------------------
# Big F&O News Siren Alert (75+), High-Conviction 80%+ Index Alert & DB Pruner
# ---------------------------------------------------------------------------

def build_fno_siren_alert(sym_raw: str, impact_score: int, category: str, summary_hinglish: str = "", spot_price: float = 0.0) -> str | None:
    """Fires ONLY for F&O-enabled stocks (Large/Mid/Small Cap) with abs(impact_score) >= 75.
    Zero fake Option Chain premiums — shows live Spot, CE/PE direction, expected stock move % & 1-tap Groww/NSE link.
    """
    sym = re.sub(r"\.(NS|BO)$", "", (sym_raw or "").upper().strip())
    if not sym or sym not in FNO_LOT_SIZES:
        return None
    if abs(int(impact_score)) < 75:
        return None
    is_bull = impact_score > 0
    abs_sc = abs(int(impact_score))
    if abs_sc >= 90:
        lo_m, hi_m = 6.0, 12.0
    elif abs_sc >= 82:
        lo_m, hi_m = 4.0, 8.0
    else:
        lo_m, hi_m = 2.5, 5.5
    spot = float(spot_price or 0.0)
    if spot <= 0:
        q = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(sym if ("." in sym or sym.startswith("^")) else f"{sym}.NS")
        spot = float((q or {}).get("price") or 0.0)
    dir_line = "🟢 <b>BULLISH → CE / Long Watch</b>" if is_bull else "🔴 <b>BEARISH → PE / Short Watch</b>"
    move_line = f"<b>{'+' if is_bull else '-'}{lo_m:.1f}% to {'+' if is_bull else '-'}{hi_m:.1f}%</b>"
    if spot > 0:
        t_lo = spot * (1.0 + lo_m / 100.0) if is_bull else spot * (1.0 - hi_m / 100.0)
        t_hi = spot * (1.0 + hi_m / 100.0) if is_bull else spot * (1.0 - lo_m / 100.0)
        spot_txt = f"₹{spot:,.2f} → Est. Target Zone: <b>₹{t_lo:,.1f}–₹{t_hi:,.1f}</b>"
    else:
        spot_txt = "Broker app me live spot check karein"
    oc_url = f"https://www.nseindia.com/option-chain?symbol={quote_plus(sym)}"
    short_sum = html.escape(" ".join((summary_hinglish or category or "High-impact breaking news").split())[:170])
    return (
        f"🚨🚨🚨 <b>BIG F&O NEWS SIREN ALERT ({sym})</b> 🚨🚨🚨\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{dir_line} | <b>Impact Score:</b> <b>{impact_score:+d}/100</b>\n"
        f"📍 <b>Spot & Est. Move:</b> {spot_txt}\n"
        f"📈 <b>Expected Stock Move:</b> {move_line} <i>(news impact se calculated)</i>\n"
        f"📰 <b>Catalyst:</b> {short_sum}\n"
        f"🔗 <a href=\"{oc_url}\">Live Option Chain ({sym}) — Broker app me strike choose karein</a>\n"
        f"⚠️ <i>SEBI Warning: High-impact news alert hai, Option tip ya financial advice nahi. Apne broker app me exact premium/SL verify karein.</i>"
    )


def run_high_conviction_index_radar(client: genai.Client | None, conn: sqlite3.Connection, subs: list[dict]) -> list[str]:
    """Fires HIGH-PRIORITY Index Alert (SENSEX / NIFTY / BANKNIFTY) ONLY when probability >= 80%."""
    if not subs:
        return []
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    sent_k = f"idx_hc_sent:{today_str}"
    with DB_LOCK:
        sent_set = set((get_state(conn, sent_k, "") or "").split(","))
        sent_set.discard("")

    q_sp = fetch_yahoo_quote_details("^GSPC") or {}
    q_nq = fetch_yahoo_quote_details("^IXIC") or {}
    q_vix = fetch_yahoo_quote_details("^INDIAVIX") or {}
    sp_pct = float(q_sp.get("pct") or 0.0)
    nq_pct = float(q_nq.get("pct") or 0.0)
    vix_val = float(q_vix.get("price") or 14.0)

    # Check recent high-impact banking / macro news in digest_queue (last 16h)
    bank_bull_hits, macro_bull_hits = 0, 0
    try:
        cut = int(time.time()) - (16 * 3600)
        with DB_LOCK:
            rows = conn.execute("SELECT company_name, summary_hinglish, score FROM digest_queue WHERE created_at >= ? AND score >= 55", (cut,)).fetchall()
        for cn, sm, sc in rows:
            blob = f"{cn} {sm}".lower()
            if any(k in blob for k in ("bank", "rbi", "hdfc", "icici", "sbi", "credit growth", "repo")):
                bank_bull_hits += 1
            if any(k in blob for k in ("fed", "tariff", "gst", "gdp", "fii", "stimulus", "rate cut", "cabinet")):
                macro_bull_hits += 1
    except Exception:
        pass

    alerts: list[str] = []
    targets = [
        ("SENSEX", "^BSESN", "🇮🇳"),
        ("NIFTY", "^NSEI", "📊"),
        ("BANKNIFTY", "^NSEBANK", "🏦"),
    ]
    for name, y_sym, icon in targets:
        if name in sent_set:
            continue
        q_idx = fetch_yahoo_quote_details(y_sym)
        if not q_idx or float(q_idx.get("price") or 0) <= 0:
            continue
        price = float(q_idx["price"])
        day_pct = float(q_idx.get("pct") or 0.0)
        tech = compute_technical_profile(y_sym) or {}
        rsi = float(tech.get("rsi14") or 50.0)

        prob = 40
        reasons: list[str] = []
        # 1) Strong US global cues
        if sp_pct >= 0.9 or nq_pct >= 1.1:
            prob += 20
            reasons.append(f"US markets strong (S&P {sp_pct:+.2f}%, Nasdaq {nq_pct:+.2f}%)")
        elif sp_pct >= 0.45 and nq_pct >= 0.5:
            prob += 10
            reasons.append(f"Global cues positive (S&P {sp_pct:+.2f}%)")
        # 2) Oversold bottom zone bounce
        if rsi <= 36.0:
            prob += 24
            reasons.append(f"Index oversold bottom zone (RSI {rsi:.1f})")
        elif rsi <= 42.0:
            prob += 12
            reasons.append(f"Near support / pullback zone (RSI {rsi:.1f})")
        # 3) Calm India VIX
        if vix_val <= 14.5:
            prob += 8
            reasons.append(f"India VIX calm ({vix_val:.1f})")
        elif vix_val >= 20.0:
            prob -= 10
        # 4) Positive banking/macro news
        if name == "BANKNIFTY" and bank_bull_hits >= 2:
            prob += 18
            reasons.append(f"{bank_bull_hits} strong banking/RBI positive headlines")
        elif macro_bull_hits >= 2:
            prob += 12
            reasons.append(f"{macro_bull_hits} strong macro/policy positive headlines")
        # 5) Already spiked? Don't chase!
        if day_pct >= 1.4:
            prob -= 15

        prob = max(0, min(95, prob))
        if prob < 80:
            continue

        card = (
            f"🚀 {icon} <b>HIGH-CONVICTION INDEX ALERT: {name} ({prob}% Bullish Setup)</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📍 <b>Live Level:</b> {price:,.1f} (<b>{day_pct:+.2f}%</b>) | <b>RSI:</b> {rsi:.1f} | <b>VIX:</b> {vix_val:.1f}\n"
            f"🧠 <b>Kyun 80%+ Tezi Lagti Hai:</b>\n"
            + "\n".join(f"• {html.escape(rs)}" for rs in reasons[:4])
            + "\n\n⚠️ <i>SEBI Warning: AI probability analysis hai, guaranteed profit nahi. Strict risk management follow karein.</i>"
        )
        alerts.append(card)
        sent_set.add(name)
        with DB_LOCK:
            set_state(conn, sent_k, ",".join(sorted(sent_set)))
        broadcast_to_subscribers(conn, subs, card)
    return alerts


def auto_prune_old_db_rows(conn: sqlite3.Connection) -> None:
    """Deletes >14-day old seen_items/digest_queue rows daily to keep storage & RAM super light forever."""
    try:
        cut_14d = int(time.time()) - (14 * 86400)
        with DB_LOCK:
            conn.execute("DELETE FROM seen_items WHERE seen_at < ?", (cut_14d,))
            conn.execute("DELETE FROM digest_queue WHERE created_at < ?", (cut_14d,))
            conn.commit()
        _trim_ram()
    except Exception as exc:
        logger.debug("DB prune skipped: %s", exc)


def generate_market_estimate(client: genai.Client, quotes_text: str) -> MarketOutlookResponse | None:
    prompt = f"Global & India live cues:\n{quotes_text}\nGive a crisp 2-line Hinglish Nifty/Sensex pre-market outlook (8-year veteran style) and top 2-3 sectors in focus."
    for m in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(
                model=m,
                contents=prompt,
                config=types.GenerateContentConfig(response_mime_type="application/json", response_schema=MarketOutlookResponse, temperature=0.2),
            )
            return MarketOutlookResponse.model_validate_json(resp.text)
        except Exception:
            pass
    return None


def maybe_send_scheduled_briefings(client: genai.Client, conn: sqlite3.Connection, subs: list[dict]) -> None:
    if not subs:
        return
    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    hhmm = now_ist.hour * 100 + now_ist.minute

    # 1. 8:25-8:45 AM IST Pre-Market Outlook (Market Open Days only)
    if 825 <= hhmm <= 845 and is_market_open_day(now_ist) and get_state(conn, "last_premarket_date") != today_str:
        q_lines = []
        for lbl, sym in GLOBAL_TICKERS:
            q = fetch_yahoo_quote_details(sym)
            if q:
                q_lines.append(f"{'🟢' if q['pct'] >= 0 else '🔴'} <b>{lbl}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        q_txt = "\n".join(q_lines) or "Live cues updating."
        outlook = generate_market_estimate(client, q_txt)
        ob = f"\n🧭 <b>Bias ({outlook.market_bias}):</b> {html.escape(outlook.nifty_estimate_hinglish)}\n🎯 <b>Focus:</b> {html.escape(outlook.sectors_in_focus)}" if outlook else ""
        broadcast_to_subscribers(conn, [s for s in subs if not s.get("only_top_picks")], f"🌅 <b>PRE-MARKET OUTLOOK ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n{q_txt}{ob}")
        set_state(conn, "last_premarket_date", today_str)

    # 1b. Window 1 — 9:08 AM IST Pre-Open Radar (Overnight 75+ news watchlist before opening bell)
    if 906 <= hhmm <= 914 and is_market_open_day(now_ist) and get_state(conn, "last_908am_radar_date") != today_str:
        send_908am_preopen_radar(conn, subs)
        set_state(conn, "last_908am_radar_date", today_str)

    # 2. 9:35 AM IST Auto Top Picks + Fixed Daily F&O Pick (15-min ORB settled + live NSE prices!) OR Holiday/Weekend Market Fact
    if 935 <= hhmm <= 947 and get_state(conn, "last_850am_picks_date") != today_str:
        if is_market_open_day(now_ist):
            lb = 60 if now_ist.weekday() == 0 else 36
            build_daily_top_picks(conn, lookback_hours=lb)
            for s in subs:
                send_daily_top_picks(conn, s["chat_id"], lookback_hours=lb)
        else:
            idx = int(get_state(conn, "fact_idx", "0") or "0") % len(MARKET_FACTS)
            set_state(conn, "fact_idx", str(idx + 1))
            broadcast_to_subscribers(
                conn, subs,
                f"🏖️ <b>Market Off — Happy Holiday! ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n💡 {MARKET_FACTS[idx]}\n\n⏰ <i>Market open hote hi subah 9:35 AM IST par fresh live Top Picks milenge!</i>",
            )
        set_state(conn, "last_850am_picks_date", today_str)

    # 2a. Live Market Retry for Fixed Daily F&O Pick (9:45 - 10:15 AM IST) if 9:35 AM scan had no live option chain
    if 945 <= hhmm <= 1015 and is_market_open_day(now_ist) and get_state(conn, "last_daily_fno_retry_date") != today_str:
        with DB_LOCK:
            has_fno_today = conn.execute("SELECT 1 FROM daily_fno_picks WHERE pick_date = ?", (today_str,)).fetchone()
        if not has_fno_today:
            last_fno_try = int(get_state(conn, "last_daily_fno_try_ts", "0") or "0")
            if int(time.time()) - last_fno_try >= 300:
                set_state(conn, "last_daily_fno_try_ts", str(int(time.time())))
                try:
                    fno_retry = None  # Disabled (using Big F&O News Siren Alert instead)
                    if fno_retry:
                        broadcast_to_subscribers(conn, subs, format_daily_fno_pick_card(fno_retry).strip())
                        set_state(conn, "last_daily_fno_retry_date", today_str)
                    elif hhmm >= 942:
                        set_state(conn, "last_daily_fno_retry_date", today_str)
                        send_admin_only_text("⚠️ <b>Daily F&O Pick Alert:</b> Aaj 9:42 AM tak NSE Option Chain se koi valid ₹10K–₹15K setup nahi mila (cloud IP 403 ya no qualifying contract).")
                except Exception as exc:
                    logger.warning("Daily F&O retry error: %s", exc)
        else:
            set_state(conn, "last_daily_fno_retry_date", today_str)

    # 2a-2. Intraday F&O Opportunity Desk (9:30 AM - 2:55 PM IST): scans liquid F&O universe every ~45 min so up to 5 real ₹10K-₹15K setups fire/day
    if 930 <= hhmm <= 1455 and is_market_open_day(now_ist):
        fno_count_k = f"fno_cat_count:{today_str}"
        fno_last_scan_k = f"fno_desk_last_ts:{today_str}"
        fno_used = int(get_state(conn, fno_count_k, "0") or "0")
        fno_last_ts = int(get_state(conn, fno_last_scan_k, "0") or "0")
        if False and fno_used < 5 and (int(time.time()) - fno_last_ts >= 2700):  # Disabled per user request
            set_state(conn, fno_last_scan_k, str(int(time.time())))
            def _run_intraday_fno_desk(_subs=list(subs), _today=today_str, _ck=fno_count_k):
                try:
                    sent_k = f"fno_sent_syms:{_today}"
                    already_sent = {x.strip().upper() for x in (get_state(conn, sent_k, "") or "").split(",") if x.strip()}
                    q_vix = fetch_yahoo_quote_details("^INDIAVIX")
                    vix_val = float(q_vix["price"]) if q_vix else 13.5
                    pool = [s for s in FNO_SCAN_UNIVERSE if s.upper() not in already_sent and s.upper() != "SENSEX"]
                    with ThreadPoolExecutor(max_workers=5) as ex:
                        res_list = list(ex.map(lambda s: _evaluate_fno_budget_symbol(s, vix_val, 15000.0), pool[:24]))
                    valid = [r for r in res_list if r]
                    if not valid:
                        warn_k = f"fno_desk_warned:{_today}"
                        if get_state(conn, warn_k, "0") != "1" and datetime.now(IST).hour >= 11:
                            set_state(conn, warn_k, "1")
                            send_admin_only_text("⚠️ <b>F&O Desk Diagnostic:</b> Abhi tak live NSE Option Chain se koi qualifying ₹10K–₹15K setup nahi mila (check /fno 15000 — agar error aaye to NSE cloud IP block hai).")
                        return
                    valid.sort(key=lambda x: x["score"], reverse=True)
                    best = valid[0]
                    oc = best["oc"]
                    pick = best["pick"]
                    sym = best["symbol"]
                    opt_type = "CE" if best["signal"] == "BUY_CE" else "PE"
                    ltp = float(pick["ltp"])
                    lot = int(oc["lot"])
                    lot_cost = float(pick["cost"])
                    tech_i = compute_technical_profile(sym) if sym not in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX") else None
                    lvls_i = _compute_dynamic_option_levels(float(best["spot"]), float(pick["strike"]), opt_type, ltp, float(oc["sup_strike"]), float(oc["res_strike"]), tech=tech_i)
                    with DB_LOCK:
                        u_now = int(get_state(conn, _ck, "0") or "0")
                        if u_now >= 5:
                            return
                        set_state(conn, _ck, str(u_now + 1))
                        already_sent.add(sym.upper())
                        set_state(conn, sent_k, ",".join(sorted(already_sent)))
                    icon = "🟢" if opt_type == "CE" else "🔴"
                    is_est_i = bool(oc.get("is_estimated"))
                    src_lbl_i = "Est. BS" if is_est_i else "Live"
                    pcr_lbl_i = "N/A (Est. Mode)" if is_est_i else str(oc["pcr"])
                    est_note_i = "📡 <i>Mode: Chart + Live VIX Est. Premium (NSE 403 fallback — broker app me exact LTP verify karein!)</i>\n" if is_est_i else ""
                    # Freshness + AI Fact-Check Brain BEFORE broadcasting to subscribers
                    y_sym_chk = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "FINNIFTY": "NIFTY_FIN_SERVICE.NS", "MIDCPNIFTY": "^NSEMDCP50", "SENSEX": "^BSESN"}.get(sym, sym)
                    q_now_i = fetch_nse_live_equity_quote(sym) or fetch_yahoo_quote_details(y_sym_chk)
                    spot_live_i = float((q_now_i or {}).get("price") or best["spot"])
                    ver_i = ai_verify_fno_before_send(
                        client, conn, sym, oc["expiry"], float(pick["strike"]), opt_type,
                        spot_live_i, ltp, lot, is_est_i,
                    )
                    cmp_link_i = _fno_live_compare_link(sym, oc["expiry"], float(pick["strike"]), opt_type)
                    if not ver_i["approved"]:
                        # Protect public subscribers from unverified/estimated alerts — send ADMIN diagnostic only
                        admin_msg = (
                            f"🛡️ <b>AI GATE BLOCKED (Admin Only — Subscribers Ko Nahi Bheja)</b>\n"
                            f"━━━━━━━━━━━━━━━━━━\n"
                            f"{icon} <b>{sym} {pick['strike']:,.0f} {opt_type}</b> (Exp {oc['expiry']})\n"
                            f"📍 <b>Spot:</b> ₹{spot_live_i:,.1f} | <b>{src_lbl_i}:</b> ₹{ltp:,.1f} | <b>Lot ({lot}):</b> ₹{lot_cost:,.0f}\n"
                            f"❌ <b>Reason:</b> {html.escape(ver_i['issue'] or 'Unverified live data')}\n"
                            f"🕒 <b>Checked:</b> {ver_i['verified_at']}\n"
                            f"{cmp_link_i}"
                        )
                        log_fno_call(
                            conn, "INTRADAY", sym, float(pick["strike"]), opt_type, oc["expiry"], int(lot),
                            spot_live_i, ltp, lvls_i["sl_p"], lvls_i["t1_p"], lvls_i["t2_p"],
                            pattern=lvls_i["pattern"], reason=best["reason"],
                            is_estimated=is_est_i, gate_status="ADMIN_DIAGNOSTIC",
                        )
                        for _acid in ADMIN_CHAT_IDS:
                            send_telegram_text(_acid, admin_msg)
                        return
                    msg = (
                        f"🎯 <b>INTRADAY F&O SETUP ({u_now + 1}/5 Today • Exp {oc['expiry']})</b>\n"
                        f"━━━━━━━━━━━━━━━━━━\n"
                        f"{icon} <b>BUY {sym} {pick['strike']:,.0f} {opt_type}</b> | <b>Spot:</b> ₹{spot_live_i:,.1f} | <b>PCR:</b> {pcr_lbl_i}\n"
                        f"💰 <b>Premium:</b> ₹{ltp:,.1f} | <b>1 Lot ({lot} Qty • Verified Live):</b> ₹{lot_cost:,.0f} (₹10K–₹15K ✅)\n"
                        f"🛑 <b>Strict Option SL:</b> ₹{lvls_i['sl_p']:,.1f} ({lvls_i['sl_pct']}%) • <b>Spot SL:</b> ₹{lvls_i['spot_sl']:,.1f}\n"
                        f"🎯 <b>Target 1:</b> ₹{lvls_i['t1_p']:,.1f} (+{lvls_i['t1_pct']}%) | <b>Target 2:</b> ₹{lvls_i['t2_p']:,.1f} (+{lvls_i['t2_pct']}%)\n"
                        f"📈 <b>Setup:</b> {lvls_i['pattern']}\n"
                        f"{'🟢 <b>Kyu Bullish lagta hai:</b>' if opt_type == 'CE' else '🔴 <b>Kyu Bearish lagta hai:</b>'} {html.escape(best['reason'])}\n"
                        f"🕒 <b>AI Verified:</b> {ver_i['verified_at']}\n"
                        f"{cmp_link_i}\n"
                        f"⚠️ <i>SEBI Warning: Live OI + chart setup hai, broker app me lot margin verify karke strict SL follow karein.</i>"
                    )
                    log_fno_call(
                        conn, "INTRADAY", sym, float(pick["strike"]), opt_type, oc["expiry"], int(lot),
                        spot_live_i, ltp, lvls_i["sl_p"], lvls_i["t1_p"], lvls_i["t2_p"],
                        pattern=lvls_i["pattern"], reason=best["reason"],
                        is_estimated=False, gate_status="LIVE_SENT",
                    )
                    broadcast_to_subscribers(conn, _subs, msg)
                except Exception as exc:
                    logger.warning("Intraday F&O Desk error: %s", exc)
            threading.Thread(target=_run_intraday_fno_desk, daemon=True).start()

    # Periodic RAM trim (every 5 min) so bot-hosting.net stays well under 256MB
    if int(time.time()) % 300 < 40:
        _trim_ram()

    # 2c. 14-Sector Wave Spike Radar (Every 5 min, 9:25 AM - 3:05 PM IST -> Zero single-stock spam!)
    if 925 <= hhmm <= 1505 and is_market_open_day(now_ist):
        sec_last_k = f"sector_wave_last_ts:{today_str}"
        sec_last_ts = int(get_state(conn, sec_last_k, "0") or "0")
        if int(time.time()) - sec_last_ts >= 300:
            set_state(conn, sec_last_k, str(int(time.time())))
            def _run_sec_radar(_subs=list(subs)):
                try:
                    run_sector_wave_radar_scan(client, conn, _subs)
                except Exception as exc:
                    logger.warning("Sector Wave Radar error: %s", exc)
            threading.Thread(target=_run_sec_radar, daemon=True).start()

    # 2d. High-Conviction 80%+ Index Radar (SENSEX / NIFTY / BANKNIFTY — max 1/index/day, every 15 min)
    if 920 <= hhmm <= 1430 and is_market_open_day(now_ist):
        idx_last_k = f"idx_hc_last_ts:{today_str}"
        if int(time.time()) - int(get_state(conn, idx_last_k, "0") or "0") >= 900:
            set_state(conn, idx_last_k, str(int(time.time())))
            threading.Thread(target=run_high_conviction_index_radar, args=(client, conn, list(subs)), daemon=True).start()

    # 2e. Auto 14-Day DB Cleanup (02:30 - 03:30 AM IST) -> Keeps storage & RAM super light!
    if 230 <= hhmm <= 330 and get_state(conn, "last_db_prune_date") != today_str:
        set_state(conn, "last_db_prune_date", today_str)
        threading.Thread(target=auto_prune_old_db_rows, args=(conn,), daemon=True).start()

    # 2b. Live Market Hours (9:15 AM - 3:35 PM IST) Open Picks Outcome Watcher -> Instant Admin Learning Card on Target/SL Hit
    if 915 <= hhmm <= 1535 and is_market_open_day(now_ist):
        last_watch_ts = int(get_state(conn, "last_live_pick_watch_ts", "0") or "0")
        if int(time.time()) - last_watch_ts >= 300:
            set_state(conn, "last_live_pick_watch_ts", str(int(time.time())))
            threading.Thread(
                target=refresh_open_picks_performance,
                args=(conn,),
                kwargs={"client": client, "notify_admin_on_exit": True},
                daemon=True,
            ).start()

    # 2c. Window 3 — 3:10 PM IST Late-Day / BTST Picks (fresh 12–3 PM non-exhausted setups only)
    if 1509 <= hhmm <= 1520 and is_market_open_day(now_ist) and get_state(conn, "last_310pm_btst_date") != today_str:
        send_310pm_btst_picks(conn, subs)
        set_state(conn, "last_310pm_btst_date", today_str)

    # 3. 4:00 PM IST Today's Picks Report + Self-Learning Brain Update
    if 1600 <= hhmm <= 1612 and is_market_open_day(now_ist) and get_state(conn, "last_4pm_report_date") != today_str:
        send_daily_4pm_report(conn, subs=subs)
        run_daily_self_learning_engine(client, conn)
        set_state(conn, "last_4pm_report_date", today_str)

    # 3b. 4:10 PM IST F&O Calls Day-End Report + Self-Learning AI Brain
    if False and 1610 <= hhmm <= 1625 and is_market_open_day(now_ist) and get_state(conn, "last_410pm_fno_learn_date") != today_str:  # Disabled per user request
        run_daily_fno_learning_engine(conn, send_admin_summary=True, subs=subs)
        set_state(conn, "last_410pm_fno_learn_date", today_str)

    # 4. Friday 4:15 PM IST Weekly Day-by-Day Report
    if now_ist.weekday() == 4 and 1613 <= hhmm <= 1625 and is_market_open_day(now_ist) and get_state(conn, "last_weekly_report_date") != today_str:
        send_weekly_report(conn, subs=subs)
        set_state(conn, "last_weekly_report_date", today_str)

    # 5. Last Thursday (Monthly Expiry) 4:20 PM IST Monthly Recap Yes/No Prompt
    if now_ist.weekday() == 3 and (now_ist + timedelta(days=7)).month != now_ist.month and 1618 <= hhmm <= 1645:
        mkey = now_ist.strftime("%Y-%m")
        if get_state(conn, "last_monthly_report_month") != mkey:
            kb_m = {"inline_keyboard": [[{"text": "✅ Yes, Monthly Recap Dikhao", "callback_data": "perf:monthly"}, {"text": "❌ No", "callback_data": "perf:monthly_no"}]]}
            broadcast_to_subscribers(conn, subs, f"🗓️ <b>MONTHLY EXPIRY RECAP ({now_ist.strftime('%B %Y')})</b>\n━━━━━━━━━━━━━━━━━━\nIs mahine ke sabhi picks ka date-by-date Boom / Target Hit & SL Hit recap dekhna chahte hain?", reply_markup=kb_m)
            set_state(conn, "last_monthly_report_month", mkey)

    # 6. 8:00 PM IST Post-Market FII/DII Wrap (same-day final NSE FII/DII data)
    if 2000 <= hhmm <= 2015 and is_market_open_day(now_ist) and get_state(conn, "last_postmarket_date") != today_str:
        lines = []
        for lbl, sym in GLOBAL_TICKERS:
            if lbl in ("Nifty 50", "Sensex", "India VIX", "Brent Crude ($)", "USD/INR"):
                q = fetch_yahoo_quote_details(sym)
                if q:
                    lines.append(f"{'🟢' if q['pct'] >= 0 else '🔴'} <b>{lbl}:</b> {q['price']:,.2f} ({q['pct']:+.2f}%)")
        broadcast_to_subscribers(conn, [s for s in subs if not s.get("only_top_picks")], f"🌆 <b>POST-MARKET FII/DII WRAP ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines) + f"\n\n🏦 <b>FII / DII Cash:</b>\n{fetch_nse_fii_dii()}")
        set_state(conn, "last_postmarket_date", today_str)

    # 6c. 6:30 PM IST Institutional Bulk / Block Deals Wrap
    if 1830 <= hhmm <= 1845 and is_market_open_day(now_ist) and get_state(conn, "last_630pm_bulk_date") != today_str:
        bd = fetch_nse_bulk_deals_text()
        if "⚠️" not in bd:
            broadcast_to_subscribers(conn, [s for s in subs if not s.get("only_top_picks")], f"🏦 <b>6:30 PM INSTITUTIONAL BULK DEALS ({now_ist.strftime('%d %b %Y')})</b>\n━━━━━━━━━━━━━━━━━━\n{bd}")
        set_state(conn, "last_630pm_bulk_date", today_str)

    # 7. 8:30 PM IST Market Newspaper Card
    if 2028 <= hhmm <= 2042 and get_state(conn, "last_nightly_digest_date") != today_str:
        send_newspaper_card(conn, subs=subs)
        set_state(conn, "last_nightly_digest_date", today_str)


def process_news_items(client: genai.Client, conn: sqlite3.Connection, raw_items: list[dict], subs: list[dict], dry_run: bool = False, only_fresh_seconds: int = 0, max_batches: int = 3) -> int:
    candidates: list[dict] = []
    now_ts = int(time.time())
    for it in raw_items:
        ihash = make_item_hash(it["source"], it["title"], it["link"])
        if is_seen(conn, ihash):
            continue
        it["item_hash"] = ihash
        pub_ep = int(it.get("published_epoch") or 0)
        if only_fresh_seconds > 0 and (pub_ep <= 0 or (now_ts - pub_ep) > only_fresh_seconds):
            mark_seen(conn, ihash, it["source"], it["title"], 0)
            continue
        if not should_analyze(it):
            mark_seen(conn, ihash, it["source"], it["title"], 0)
            continue
        candidates.append(it)

    if not candidates:
        return 0

    alerts_sent = 0
    now_ts = int(time.time())
    # Cap batches per cycle to protect free-tier daily quota; mark excess older items seen
    cap_items = max_batches * BATCH_SIZE
    for extra in candidates[cap_items:]:
        mark_seen(conn, extra["item_hash"], extra["source"], extra["title"], 0)
    candidates = candidates[:cap_items]

    for i in range(0, len(candidates), BATCH_SIZE):
        batch = candidates[i : i + BATCH_SIZE]
        analyses = analyze_batch(client, batch)
        for a in analyses:
            if a.item_index < 0 or a.item_index >= len(batch):
                continue
            item = batch[a.item_index]
            mark_seen(conn, item["item_hash"], item["source"], item["title"], a.impact_score)

            skey = normalize_stock_key(a.company_name, a.ticker_or_code)
            with _DEDUP_LOCK:
                is_dup = is_duplicate_stock_event(conn, skey, a.category, item["title"], company_name=a.company_name, summary=item.get("summary", ""))
                if is_dup:
                    continue

                if abs(a.impact_score) >= NEWSPAPER_MIN_ABS_SCORE:
                    with DB_LOCK:
                        conn.execute(
                            "INSERT INTO digest_queue (company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            (a.company_name, a.ticker_or_code, a.market_cap, a.category, a.impact_score, a.event_type, a.summary_hinglish, item["link"], a.headline_title, format_published_ist(item), now_ts),
                        )
                        if a.is_upcoming_event and a.event_date:
                            ekey = f"{skey}|{a.event_type}|{a.event_date}"
                            conn.execute(
                                "INSERT OR REPLACE INTO upcoming_events (event_key, company_name, event_type, event_date, score, summary_hinglish, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                                (ekey, a.company_name, a.event_type, a.event_date, a.impact_score, a.summary_hinglish, now_ts),
                            )
                        conn.commit()

                # Strict 5-Minute Freshness Gate + Stale Underlying Trade Date Check
                pub_ep = int(item.get("published_epoch") or 0)
                if pub_ep <= 0 or (now_ts - pub_ep) > INSTANT_MAX_AGE_SECONDS:
                    continue
                if is_stale_event_in_text(f"{item['title']} {item.get('summary', '')} {item.get('_pdf_excerpt', '')} {a.summary_hinglish}"):
                    continue

                eligible = [s for s in subs if should_send_instant_to_user(s, a, item)]
                if eligible and not dry_run:
                    # Claim lock BEFORE broadcast so no parallel thread can send same event
                    record_sent_stock_event(conn, skey, a.category, item["title"], company_name=a.company_name, summary=item.get("summary", ""))
                    alert_text = format_flash_alert(item, a)
                    if broadcast_to_subscribers(conn, eligible, alert_text) > 0:
                        alerts_sent += 1
                        # Non-blocking follow-up: send F&O Catalyst Setup separately AFTER instant alert (zero delay, max 5/day)
                        if abs(a.impact_score) >= 75 and re.sub(r"\.(NS|BO)$", "", (a.ticker_or_code or "").upper().strip()) in FNO_LOT_SIZES:
                            _t_code = a.ticker_or_code
                            _t_score = int(a.impact_score)
                            _t_cat = a.category
                            _t_subs = list(eligible)
                            def _send_fno_followup(t_code=_t_code, t_score=_t_score, t_cat=_t_cat, t_subs=_t_subs, t_sum=a.summary_hinglish):
                                try:
                                    sk_day = f"fno_siren_syms:{datetime.now(IST).strftime('%Y-%m-%d')}"
                                    prev_s = set((get_state(conn, sk_day, "") or "").split(","))
                                    prev_s.discard("")
                                    tk_clean = re.sub(r"\.(NS|BO)$", "", (t_code or "").upper().strip())
                                    if tk_clean in prev_s:
                                        return
                                    siren_msg = build_fno_siren_alert(tk_clean, t_score, t_cat, t_sum)
                                    if not siren_msg:
                                        return
                                    with DB_LOCK:
                                        prev_s.add(tk_clean)
                                        set_state(conn, sk_day, ",".join(sorted(prev_s)))
                                    broadcast_to_subscribers(conn, t_subs, siren_msg)
                                except Exception as exc:
                                    logger.warning("F&O Siren error: %s", exc)
                            threading.Thread(target=_send_fno_followup, daemon=True).start()
    return alerts_sent


def run_fast_exchange_radar(client: genai.Client, conn: sqlite3.Connection, dry_run: bool = False) -> None:
    """5-second ultra-low-latency parallel NSE/BSE Direct JSON + Official RSS radar."""
    fast_feeds = [f for f in FEEDS if "NSE" in f["name"] or "BSE" in f["name"]]
    while True:
        try:
            subs = get_all_subscriber_prefs(conn)
            raw_items: list[dict] = []
            with ThreadPoolExecutor(max_workers=6) as ex:
                futs = [
                    ex.submit(fetch_bse_direct_json_announcements),
                    ex.submit(fetch_nse_direct_json_announcements),
                ] + [ex.submit(fetch_feed_entries, f, 12) for f in fast_feeds]
                for fut in as_completed(futs):
                    try:
                        raw_items.extend(fut.result() or [])
                    except Exception:
                        pass
            if raw_items and subs:
                sent = process_news_items(client, conn, raw_items, subs, dry_run=dry_run, only_fresh_seconds=INSTANT_MAX_AGE_SECONDS + 120, max_batches=2)
                if sent:
                    logger.info("[5s Radar] Flash alerts sent: %d", sent)
            check_custom_price_alerts(conn)
        except Exception as exc:
            logger.warning("[5s Radar] Error: %s", exc)
        time.sleep(max(4, FAST_EXCHANGE_POLL_SECONDS))


def run_media_cycle(client: genai.Client, conn: sqlite3.Connection, dry_run: bool = False) -> None:
    subs = get_all_subscriber_prefs(conn)
    maybe_send_scheduled_briefings(client, conn, subs)
    media_feeds = [f for f in FEEDS if "NSE" not in f["name"] and "BSE" not in f["name"]]
    raw_items: list[dict] = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        for res in ex.map(lambda f: fetch_feed_entries(f, 15), media_feeds):
            raw_items.extend(res)
    sent = process_news_items(client, conn, raw_items, subs, dry_run=dry_run, max_batches=2)
    if not dry_run:
        try:
            sent += check_and_alert_high_impact_bulk_deals(conn, subs)
        except Exception:
            pass
    logger.info("[Media Cycle] Active subs: %d | Flash alerts sent: %d", len(subs), sent)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY is missing!")
    client = genai.Client(api_key=GEMINI_API_KEY)
    conn = init_db()
    register_bot_commands()

    if args.once:
        run_media_cycle(client, conn, dry_run=args.dry_run)
        return

    # Thread 1: Instant Telegram Listener
    def _tg_loop() -> None:
        while True:
            try:
                sync_telegram_updates(client, conn)
            except Exception as exc:
                logger.warning("TG loop error: %s", exc)
                time.sleep(3)

    threading.Thread(target=_tg_loop, daemon=True).start()

    # Thread 1b: 1-Time 5-Year Historical Backtest Calibration in background
    if not get_state(conn, "backtest_5y_done"):
        threading.Thread(target=run_5yr_historical_backtest, args=(conn, None), daemon=True).start()

    # Thread 2: 5-Second Ultra-Fast NSE/BSE Radar
    threading.Thread(target=run_fast_exchange_radar, args=(client, conn, args.dry_run), daemon=True).start()

    logger.info("DeepX Stock News v2.0 started | Fast Radar: %ds | Media Cycle: %ds (instant breaking news)", FAST_EXCHANGE_POLL_SECONDS, MEDIA_POLL_SECONDS)
    while True:
        try:
            run_media_cycle(client, conn, dry_run=args.dry_run)
        except Exception as exc:
            logger.exception("Media cycle error: %s", exc)
        time.sleep(max(15, MEDIA_POLL_SECONDS))


if __name__ == "__main__":
    main()
