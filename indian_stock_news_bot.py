"""
Indian Stock Market Institutional-Grade Public News, Commodity, Policy & Event Bot
==================================================================================
Master Features:
1. All NSE & BSE Companies: Announcements, Results, Corp Actions, Board Meetings,
   Insider/Promoter Trading.
2. Govt & Global Policy Radar: PIB Govt of India + RBI Press Releases + Sectoral impact.
3. Raw Material & Commodity Margin Shock Radar: Brent Crude, Copper, Natural Gas,
   Sugar, Cotton, Gold, USD/INR, US 10Y Yield, Dollar Index & India VIX.
4. Sharp Price-Mover Triggers: Index Inclusion/Exclusion (Nifty/MSCI), ASM/ESM/F&O Ban,
   Anchor Lock-in Expiry, Credit Ratings, USFDA EIR/OAI, Commercial Production, Turnaround.
5. Sector-Wide Consolidation: Sector/Policy news sends ONE combined alert with
   "Sector Impact" title, "Impact on Companies" list, and "AI Summary" (no spam).
6. Clear Title Line + Green/Red Dot + 1-Line Summary:
   - Green dot (🟢) = Positive impact | Red dot (🔴) = Negative impact
7. Per-User Custom Instant Preferences (/settings) + 1-Tap Confirmable Reset:
   - Regular Default: Score 65+ Instant + 8:30 PM Single-Message Digest
   - All Instant (Score 25+), Cap Filter (Large/Mid/Small), Custom Score (e.g. 55+)
   - Reset button asks confirmation before resetting back to Default (65+).
8. 8:30 AM IST Pre-Market, 4:30 PM IST FII/DII Wrap & 8:30 PM IST Interactive Digest.

Requirements:
    pip install google-genai feedparser requests pydantic
"""

from __future__ import annotations

import argparse
import calendar
from email.utils import parsedate_to_datetime
import hashlib
import html
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Literal

import feedparser
import requests
from google import genai
from google.genai import types
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
ADMIN_CHAT_IDS = [
    cid.strip()
    for cid in os.getenv("TELEGRAM_CHAT_ID", "").split(",")
    if cid.strip()
]

GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
FALLBACK_MODEL = os.getenv("FALLBACK_MODEL", "gemini-3.8-flash")

POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "300"))
DEFAULT_FLASH_SCORE = int(os.getenv("FLASH_ALERT_ABS_SCORE", "65"))
DIGEST_MIN_ABS_SCORE = int(os.getenv("DIGEST_MIN_ABS_SCORE", "25"))
COMMODITY_SHOCK_PCT = float(os.getenv("COMMODITY_SHOCK_PCT", "3.0"))
FILTER_ROUTINE_NOISE = os.getenv("FILTER_ROUTINE_NOISE", "true").lower() == "true"
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "8"))
COMPANY_COOLDOWN_HOURS = int(os.getenv("COMPANY_COOLDOWN_HOURS", "48"))
SECTOR_COOLDOWN_HOURS = int(os.getenv("SECTOR_COOLDOWN_HOURS", "6"))
DB_PATH = os.getenv("BOT_DB_PATH", "seen_news.db")

IST = timezone(timedelta(hours=5, minutes=30))

# Official Exchange, Insider, Govt & RBI Feeds
FEEDS: list[dict[str, str]] = [
    {
        "name": "NSE Announcements",
        "url": "https://nsearchives.nseindia.com/content/RSS/Online_announcements.xml",
        "kind": "news",
    },
    {
        "name": "NSE Financial Results",
        "url": "https://nsearchives.nseindia.com/content/RSS/Financial_Results.xml",
        "kind": "news",
    },
    {
        "name": "BSE Corporate Announcements",
        "url": "https://www.bseindia.com/data/xml/announcements.xml",
        "kind": "news",
    },
    {
        "name": "BSE Corporate Actions",
        "url": "https://www.bseindia.com/data/XML/CorpActionFeed.aspx",
        "kind": "event",
    },
    {
        "name": "BSE Financial Results",
        "url": "https://www.bseindia.com/Data/XML/FinancialResultsFeed.aspx",
        "kind": "news",
    },
    {
        "name": "BSE Upcoming Board Meetings",
        "url": "https://beta.bseindia.com/Data/XML/BoardMeetingsFeed.xml",
        "kind": "event",
    },
    {
        "name": "BSE Insider & Promoter Deals",
        "url": "https://www.bseindia.com/data/XML/InsiderTradingFeed.aspx",
        "kind": "insider",
    },
    {
        "name": "Govt of India (PIB) Policy",
        "url": "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=1",
        "kind": "policy",
    },
    {
        "name": "RBI Press Releases",
        "url": "https://rbi.org.in/pressreleases_rss.xml",
        "kind": "policy",
    },
    # Fast Indian Business & Market Media Feeds (403-free)
    {
        "name": "Moneycontrol Stocks (Live)",
        "url": "https://news.google.com/rss/search?q=site:moneycontrol.com+stocks+OR+markets+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "Zee Business (Live)",
        "url": "https://news.google.com/rss/search?q=site:zeebiz.com+stock+OR+market+OR+company+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "CNBC-TV18 Markets (Live)",
        "url": "https://news.google.com/rss/search?q=site:cnbctv18.com+market+OR+stock+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "news",
    },
    {
        "name": "Business Standard Markets",
        "url": "https://www.business-standard.com/rss/markets-106.rss",
        "kind": "news",
    },
    {
        "name": "Economic Times Stocks",
        "url": "https://economictimes.indiatimes.com/markets/stocks/rssfeeds/2146842.cms",
        "kind": "news",
    },
    {
        "name": "Livemint Markets",
        "url": "https://www.livemint.com/rss/markets",
        "kind": "news",
    },
    # Fast International Market & Macro Feeds (403-free)
    {
        "name": "Global Markets & Fed (CNBC/Reuters)",
        "url": "https://news.google.com/rss/search?q=(Fed+OR+tariff+OR+OPEC+OR+crude+OR+USFDA+OR+MSCI)+stock+market+when:1d&hl=en-IN&gl=IN&ceid=IN:en",
        "kind": "policy",
    },
    {
        "name": "CNBC Awaaz / Hindi Market",
        "url": "https://news.google.com/rss/search?q=site:hindi.moneycontrol.com+OR+site:zeebiz.com/hindi+share+market+when:1d&hl=hi&gl=IN&ceid=IN:hi",
        "kind": "news",
    },
]

ROUTINE_NOISE_KEYWORDS = (
    "loss of share certificate",
    "duplicate share certificate",
    "newspaper publication",
    "newspaper advertisement",
    "closure of trading window",
    "trading window",
    "certificate under regulation 74(5)",
    "reconciliation of share capital",
    "statement of investor complaints",
    "corporate governance report",
    "intimation of schedule of analyst",
    "transcript of earnings call",
    "audio recording",
    "postal ballot notice",
    "scrutinizer",
)

HIGH_IMPACT_KEYWORDS = (
    "order",
    "contract",
    "award",
    "acquisition",
    "merger",
    "demerger",
    "buyback",
    "bonus",
    "split",
    "dividend",
    "financial results",
    "quarterly results",
    "fund raising",
    "qip",
    "rights issue",
    "preferential",
    "joint venture",
    "mou",
    "capex",
    "commercial production",
    "commissioning",
    "expansion",
    "usfda",
    "form 483",
    "eir",
    "import alert",
    "sebi",
    "rbi",
    "penalty",
    "raid",
    "default",
    "insolvency",
    "nclt",
    "rating",
    "crisil",
    "icra",
    "care",
    "upgrade",
    "downgrade",
    "resignation",
    "auditor",
    "cfo",
    "pledge",
    "promoter",
    "fii",
    "dii",
    "bulk deal",
    "block deal",
    "stake",
    "lock-in",
    "msci",
    "ftse",
    "nifty",
    "asm",
    "esm",
    "f&o ban",
    "board meeting",
    "guidance",
    "patent",
    "launch",
    "turnaround",
    "debt free",
    "debt-free",
    "tariff",
    "anti-dumping",
    "duty",
    "pli",
    "subsidy",
    "export",
    "import",
    "gst",
)

POLICY_RELEVANCE_KEYWORDS = (
    "pli",
    "tariff",
    "customs",
    "anti-dumping",
    "import",
    "export",
    "duty",
    "tax",
    "gst",
    "rbi",
    "sebi",
    "repo",
    "bank",
    "nbfc",
    "defence",
    "railway",
    "power",
    "renewable",
    "solar",
    "ev",
    "semiconductor",
    "telecom",
    "pharma",
    "steel",
    "sugar",
    "fertilizer",
    "infra",
    "highway",
    "oil",
    "gas",
    "fdi",
    "cabinet",
    "policy",
    "regulation",
    "guidelines",
    "fed",
    "rate cut",
    "rate hike",
    "inflation",
    "opec",
    "crude",
    "china",
    "trump",
    "usfda",
    "recession",
    "yield",
)

COMMODITY_WATCH = [
    {
        "symbol": "BZ=F",
        "name": "Brent Crude Oil",
        "up_companies": "ONGC, Oil India (Positive) | Asian Paints, Berger, IndiGo, MRF, BPCL, HPCL (Negative)",
        "down_companies": "Asian Paints, Berger, Pidilite, IndiGo, Apollo Tyres, MRF (Positive) | ONGC, Oil India (Negative)",
    },
    {
        "symbol": "HG=F",
        "name": "Copper",
        "up_companies": "Hindalco, Vedanta, Hindustan Copper (Positive) | Polycab, KEI Industries, Havells (Negative)",
        "down_companies": "Polycab, KEI Industries, Havells, Bajaj Electricals (Positive) | Hindalco, Hindustan Copper (Negative)",
    },
    {
        "symbol": "NG=F",
        "name": "Natural Gas",
        "up_companies": "ONGC, GAIL (Positive) | IGL, MGL, Gujarat Gas, Kajaria Ceramics, Chambal Fert (Negative)",
        "down_companies": "IGL, MGL, Gujarat Gas, Kajaria Ceramics, Deepak Fertilisers (Positive)",
    },
    {
        "symbol": "SB=F",
        "name": "Global Sugar",
        "up_companies": "Balrampur Chini, Triveni Engg, Shree Renuka, Praj Ind (Positive)",
        "down_companies": "Varun Beverages, Dabur, Britannia (Positive) | Balrampur Chini, Triveni Engg (Negative)",
    },
    {
        "symbol": "CT=F",
        "name": "Cotton",
        "up_companies": "Page Industries, KPR Mill, Arvind, Vardhman Textiles (Margin Pressure)",
        "down_companies": "Vardhman Textiles, KPR Mill, Page Industries, Trident (Margin Boost)",
    },
]

GLOBAL_TICKERS = [
    ("Nifty 50", "^NSEI"),
    ("Sensex", "^BSESN"),
    ("India VIX", "^INDIAVIX"),
    ("S&P 500 (US)", "^GSPC"),
    ("Nasdaq (US)", "^IXIC"),
    ("Dow Jones (US)", "^DJI"),
    ("Nikkei 225", "^N225"),
    ("US 10Y Yield", "^TNX"),
    ("Dollar Index", "DX-Y.NYB"),
    ("Brent Crude ($)", "BZ=F"),
    ("Gold ($)", "GC=F"),
    ("USD/INR", "INR=X"),
]

HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, */*",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("indian_stock_news_bot")
DB_LOCK = threading.Lock()


# ---------------------------------------------------------------------------
# Structured AI Output Schema (-100 to +100 Scale)
# ---------------------------------------------------------------------------

class NewsAnalysis(BaseModel):
    item_index: int = Field(
        description="The exact integer index [0, 1, ...] of the input item."
    )
    headline_title: str = Field(
        description=(
            "Crisp category + exact metric title (4-8 words), e.g., "
            "'Promoter Holding + by 1.45%', 'Order Win ₹420 Cr', "
            "'Q2 Profit +42% YoY', 'Govt PLI Boost for Solar', "
            "'Governance Red Flag: CFO Exit', 'USFDA Import Alert'."
        )
    )
    company_name: str = Field(
        description="Listed Indian company name, or 'Sector Impact: <Sector>' if sector-wide."
    )
    ticker_or_code: str = Field(
        description="NSE symbol or BSE scrip code if identifiable, else 'SECTOR' or 'N/A'."
    )
    market_cap: Literal["Large Cap", "Mid Cap", "Small Cap", "Micro / SME", "Macro / Sector"] = Field(
        description="Estimated Indian market-cap tier (Large Cap >20k Cr, Mid Cap 5k-20k Cr, Small Cap <5k Cr, Micro / SME, or Macro / Sector)."
    )
    category: Literal[
        "Promoter / FII-DII",
        "Order / Contract",
        "Results / Turnaround",
        "Govt / Global Policy",
        "Governance Red Flag",
        "Rating / USFDA / Index",
        "Upcoming Event",
        "Corporate Action / Other",
    ] = Field(description="Primary catalyst category.")
    impact_score: int = Field(
        ge=-100,
        le=100,
        description=(
            "Integer score from -100 to +100 based on materiality, direction, and timeframe. "
            "Positive: +75..+100 (1-2 days), +50..+74 (within 1 month), "
            "+25..+49 (1-2 months), +1..+24 (long term). "
            "Negative: -1..-24 (long term), -25..-49 (1-2 months), "
            "-50..-74 (within 1 month), -75..-100 (1-2 days). 0 for neutral."
        ),
    )
    sentiment: Literal["Positive", "Negative", "Neutral"]
    is_red_flag: bool = Field(
        description="True ONLY for governance/forensic red flags: Auditor/CFO exit, promoter pledge spike/invocation, SEBI/ED/IT raid, NCLT/loan default, fraud."
    )
    is_upcoming_event: bool = Field(
        description="True if this is an upcoming scheduled big event (board meeting, results, dividend, buyback, split, bonus, fundraising, RBI MPC)."
    )
    is_sector_wide: bool = Field(
        description="True if this news/policy/rule affects a whole sector or multiple companies rather than just one company."
    )
    impacted_companies: str = Field(
        description="If is_sector_wide is True, list top 4-6 impacted listed Indian companies comma-separated (e.g., 'HAL, BEL, Mazagon Dock, Data Patterns'); else 'N/A'."
    )
    affected_sectors: str = Field(
        description="Sector name(s) if sector-wide (e.g., 'Defence & Aerospace', 'PSU Banks'), else 'Company-specific'."
    )
    is_sme_or_circuit_risk: bool = Field(
        description="True if this appears to be an illiquid micro-cap/SME stock or carries high circuit/volatility trap risk."
    )
    event_date: str = Field(
        description="Scheduled event date if mentioned (e.g., '15-Dec-2026'), else 'Not specified'."
    )
    event_type: str = Field(
        description="Short descriptive label (e.g., 'Promoter Open Market Buy', 'USFDA Import Alert', 'MSCI Inclusion', 'Order Win')."
    )
    summary_hinglish: str = Field(
        description="1 short, crisp Hinglish sentence summarizing exactly what happened and why it matters."
    )


class BatchAnalysisResponse(BaseModel):
    results: list[NewsAnalysis]


class MarketOutlookResponse(BaseModel):
    market_bias: Literal["Bullish", "Cautiously Bullish", "Sideways / Volatile", "Cautiously Bearish", "Bearish"]
    nifty_estimate_hinglish: str = Field(
        description="3-line Hinglish market estimate for today based on global markets, VIX, FII/DII cues, and Indian scheduled events."
    )
    sectors_in_focus: str = Field(
        description="Comma-separated top 3-4 Indian sectors in focus today with 1-word reason."
    )


class UserQueryIntent(BaseModel):
    intent_type: Literal["ask_news_query", "set_watchlist", "reset_to_normal", "set_preference"] = Field(
        description=(
            "'ask_news_query' if user is asking about today's news/deals/events (e.g. 'aaj kis company me promoter holding badhi he'). "
            "'set_watchlist' if user wants to ONLY receive alerts for specific stock(s) (e.g. 'muje hdfc bank ke hi updates bhejna'). "
            "'reset_to_normal' if user wants to restore normal all-market alerts (e.g. 'normal kar do', 'all stocks'). "
            "'set_preference' if user wants to change score threshold or cap filter."
        )
    )
    watchlist_stocks_csv: str = Field(
        description="If intent_type=='set_watchlist', comma-separated stock name AND NSE ticker variations (e.g. 'HDFC BANK, HDFCBANK'). Else empty."
    )
    matching_row_ids: list[int] = Field(
        description="If intent_type=='ask_news_query', list of integer IDs from the provided NEWS_LIST that match the user's question."
    )
    reply_note_hinglish: str = Field(
        description="Short 1-line Hinglish header/note for the user's query."
    )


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


# ---------------------------------------------------------------------------
# SQLite Store (Seen News, Cooldown, Digest Queue, Subscribers + Prefs)
# ---------------------------------------------------------------------------

def init_db(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS seen_items (
            item_hash TEXT PRIMARY KEY,
            source TEXT,
            title TEXT,
            score INTEGER,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS company_cooldown (
            company_key TEXT PRIMARY KEY,
            last_alert_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS digest_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            company_name TEXT,
            ticker TEXT,
            market_cap TEXT,
            category TEXT,
            score INTEGER,
            event_type TEXT,
            summary_hinglish TEXT,
            link TEXT,
            headline_title TEXT,
            created_at INTEGER
        )
        """
    )
    existing_digest_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(digest_queue)").fetchall()
    }
    if "market_cap" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN market_cap TEXT DEFAULT 'Mid Cap'")
    if "category" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN category TEXT DEFAULT 'Corporate Action / Other'")
    if "headline_title" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN headline_title TEXT DEFAULT ''")
    if "published_ist" not in existing_digest_cols:
        conn.execute("ALTER TABLE digest_queue ADD COLUMN published_ist TEXT DEFAULT ''")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS upcoming_events (
            event_key TEXT PRIMARY KEY,
            company_name TEXT,
            event_type TEXT,
            event_date TEXT,
            score INTEGER,
            summary_hinglish TEXT,
            created_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS subscribers (
            chat_id TEXT PRIMARY KEY,
            username TEXT,
            first_name TEXT,
            subscribed_at INTEGER,
            instant_mode TEXT DEFAULT 'smart',
            min_instant_score INTEGER DEFAULT 65,
            instant_cap TEXT DEFAULT 'all',
            watchlist TEXT DEFAULT '',
            watchlist_only INTEGER DEFAULT 0
        )
        """
    )
    existing_sub_cols = {
        row[1] for row in conn.execute("PRAGMA table_info(subscribers)").fetchall()
    }
    if "instant_mode" not in existing_sub_cols:
        conn.execute("ALTER TABLE subscribers ADD COLUMN instant_mode TEXT DEFAULT 'smart'")
    if "min_instant_score" not in existing_sub_cols:
        conn.execute("ALTER TABLE subscribers ADD COLUMN min_instant_score INTEGER DEFAULT 65")
    if "instant_cap" not in existing_sub_cols:
        conn.execute("ALTER TABLE subscribers ADD COLUMN instant_cap TEXT DEFAULT 'all'")
    if "watchlist" not in existing_sub_cols:
        conn.execute("ALTER TABLE subscribers ADD COLUMN watchlist TEXT DEFAULT ''")
    if "watchlist_only" not in existing_sub_cols:
        conn.execute("ALTER TABLE subscribers ADD COLUMN watchlist_only INTEGER DEFAULT 0")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS blocked_users (
            chat_id TEXT PRIMARY KEY,
            blocked_at INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bot_state (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """
    )
    now = int(time.time())
    for admin_id in ADMIN_CHAT_IDS:
        conn.execute(
            """
            INSERT OR IGNORE INTO subscribers (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap)
            VALUES (?, 'admin', 'Owner', ?, 'smart', ?, 'all')
            """,
            (admin_id, now, DEFAULT_FLASH_SCORE),
        )
    conn.commit()
    return conn


def get_state(conn: sqlite3.Connection, key: str) -> str | None:
    cur = conn.execute("SELECT value FROM bot_state WHERE key = ?", (key,))
    row = cur.fetchone()
    return row[0] if row else None


def set_state(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO bot_state (key, value) VALUES (?, ?)",
        (key, value),
    )
    conn.commit()


def is_blocked_user(conn: sqlite3.Connection, chat_id: str) -> bool:
    cur = conn.execute("SELECT 1 FROM blocked_users WHERE chat_id = ?", (chat_id,))
    return cur.fetchone() is not None


def block_and_remove_user(conn: sqlite3.Connection, target: str) -> str | None:
    """Removes and blocks a subscriber by chat_id or @username. Returns removed chat_id or None."""
    t = target.strip().lstrip("@").lower()
    cur = conn.execute("SELECT chat_id, username, first_name FROM subscribers")
    matched_id = None
    for cid, uname, fname in cur.fetchall():
        if cid == target.strip() or (uname and uname.lower() == t) or (fname and fname.lower() == t):
            matched_id = cid
            break
    if not matched_id and target.strip().lstrip("-").isdigit():
        matched_id = target.strip()
    if not matched_id:
        return None
    conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (matched_id,))
    conn.execute(
        "INSERT OR REPLACE INTO blocked_users (chat_id, blocked_at) VALUES (?, ?)",
        (matched_id, int(time.time())),
    )
    conn.commit()
    return matched_id


def add_subscriber(
    conn: sqlite3.Connection, chat_id: str, username: str, first_name: str
) -> bool:
    if is_blocked_user(conn, chat_id):
        return False
    cur = conn.execute(
        "SELECT 1 FROM subscribers WHERE chat_id = ?", (chat_id,)
    )
    is_new = cur.fetchone() is None
    if is_new:
        conn.execute(
            """
            INSERT INTO subscribers (chat_id, username, first_name, subscribed_at, instant_mode, min_instant_score, instant_cap)
            VALUES (?, ?, ?, ?, 'smart', ?, 'all')
            """,
            (chat_id, username, first_name, int(time.time()), DEFAULT_FLASH_SCORE),
        )
        conn.commit()
    return is_new


def update_subscriber_prefs(
    conn: sqlite3.Connection,
    chat_id: str,
    instant_mode: str | None = None,
    min_instant_score: int | None = None,
    instant_cap: str | None = None,
    watchlist: str | None = None,
    watchlist_only: int | None = None,
) -> None:
    if instant_mode is not None:
        conn.execute(
            "UPDATE subscribers SET instant_mode = ? WHERE chat_id = ?",
            (instant_mode, chat_id),
        )
    if min_instant_score is not None:
        conn.execute(
            "UPDATE subscribers SET min_instant_score = ? WHERE chat_id = ?",
            (min_instant_score, chat_id),
        )
    if instant_cap is not None:
        conn.execute(
            "UPDATE subscribers SET instant_cap = ? WHERE chat_id = ?",
            (instant_cap, chat_id),
        )
    if watchlist is not None:
        conn.execute(
            "UPDATE subscribers SET watchlist = ? WHERE chat_id = ?",
            (watchlist, chat_id),
        )
    if watchlist_only is not None:
        conn.execute(
            "UPDATE subscribers SET watchlist_only = ? WHERE chat_id = ?",
            (watchlist_only, chat_id),
        )
    conn.commit()


def remove_subscriber(conn: sqlite3.Connection, chat_id: str) -> None:
    conn.execute("DELETE FROM subscribers WHERE chat_id = ?", (chat_id,))
    conn.commit()


def get_all_subscriber_prefs(conn: sqlite3.Connection) -> list[dict]:
    cur = conn.execute(
        "SELECT chat_id, instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only FROM subscribers"
    )
    return [
        {
            "chat_id": row[0],
            "instant_mode": row[1] or "smart",
            "min_instant_score": row[2] if row[2] is not None else DEFAULT_FLASH_SCORE,
            "instant_cap": row[3] or "all",
            "watchlist": row[4] or "",
            "watchlist_only": int(row[5] or 0),
        }
        for row in cur.fetchall()
    ]


def get_subscriber_pref(conn: sqlite3.Connection, chat_id: str) -> dict:
    cur = conn.execute(
        "SELECT instant_mode, min_instant_score, instant_cap, watchlist, watchlist_only FROM subscribers WHERE chat_id = ?",
        (chat_id,),
    )
    row = cur.fetchone()
    if not row:
        return {
            "instant_mode": "smart",
            "min_instant_score": DEFAULT_FLASH_SCORE,
            "instant_cap": "all",
            "watchlist": "",
            "watchlist_only": 0,
        }
    return {
        "instant_mode": row[0] or "smart",
        "min_instant_score": row[1] if row[1] is not None else DEFAULT_FLASH_SCORE,
        "instant_cap": row[2] or "all",
        "watchlist": row[3] or "",
        "watchlist_only": int(row[4] or 0),
    }


def make_item_hash(source: str, title: str, link: str) -> str:
    raw = f"{source}|{title.strip()}|{link.strip()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def is_seen(conn: sqlite3.Connection, item_hash: str) -> bool:
    cur = conn.execute(
        "SELECT 1 FROM seen_items WHERE item_hash = ?", (item_hash,)
    )
    return cur.fetchone() is not None


def mark_seen(
    conn: sqlite3.Connection,
    item_hash: str,
    source: str,
    title: str,
    score: int,
) -> None:
    conn.execute(
        """
        INSERT OR IGNORE INTO seen_items (item_hash, source, title, score, created_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (item_hash, source, title, score, int(time.time())),
    )
    conn.commit()


def normalize_stock_key(company_name: str, ticker: str = "") -> str:
    """Normalizes company/ticker so 'Hero MotoCorp' and 'Hero MotoCorp Ltd' map to one key."""
    t = (ticker or "").strip().lower()
    if t and t not in ("n/a", "na", "sector", "macro", "none"):
        return re.sub(r"[^a-z0-9]", "", t)
    name = re.sub(r"\b(ltd|limited|india|private|pvt|corp|corporation|industries|ind)\b", "", (company_name or "").lower())
    return re.sub(r"[^a-z0-9]", "", name)


def is_in_cooldown(
    conn: sqlite3.Connection, key_name: str, hours: int = COMPANY_COOLDOWN_HOURS
) -> bool:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return False
    cur = conn.execute(
        "SELECT last_alert_at FROM company_cooldown WHERE company_key = ?",
        (key,),
    )
    row = cur.fetchone()
    if not row:
        return False
    return (int(time.time()) - row[0]) < (hours * 3600)


def update_cooldown(conn: sqlite3.Connection, key_name: str) -> None:
    key = key_name.strip().lower()
    if not key or key in ("n/a", "sector", "macro"):
        return
    conn.execute(
        "INSERT OR REPLACE INTO company_cooldown (company_key, last_alert_at) VALUES (?, ?)",
        (key, int(time.time())),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Telegram Messaging, User Settings, Reset Confirmation & Nightly Digest
# ---------------------------------------------------------------------------

def send_telegram_text(
    chat_id: str, text: str, reply_markup: dict | None = None
) -> int:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload: dict = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    resp = requests.post(url, json=payload, timeout=15)
    return resp.status_code


def answer_callback_query(callback_id: str) -> None:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery"
    try:
        requests.post(url, json={"callback_query_id": callback_id}, timeout=10)
    except Exception:
        pass


def broadcast_to_subscribers(
    conn: sqlite3.Connection,
    subs: list[dict],
    message: str,
    reply_markup: dict | None = None,
) -> int:
    sent_count = 0
    for sub in subs:
        chat_id = sub["chat_id"]
        try:
            status = send_telegram_text(chat_id, message, reply_markup=reply_markup)
            if status == 200:
                sent_count += 1
            elif status == 403:
                remove_subscriber(conn, chat_id)
                logger.info("Removed blocked subscriber %s", chat_id)
        except Exception as exc:
            logger.error("Telegram send failed for chat_id %s: %s", chat_id, exc)
    return sent_count


def send_settings_menu(conn: sqlite3.Connection, chat_id: str) -> None:
    pref = get_subscriber_pref(conn, chat_id)
    mode_label = {
        "all": "⚡ Sabhi Alerts Instant (Score 25+)",
        "smart": f"🛡️ Default / Smart Mode (Score {pref['min_instant_score']}+)",
    }.get(pref["instant_mode"], pref["instant_mode"])
    cap_label = {
        "all": "Sabhi Companies (Large + Mid + Small)",
        "large": "Sirf Large Cap",
        "mid": "Sirf Mid Cap",
        "small": "Sirf Small / Micro Cap",
    }.get(pref["instant_cap"], pref["instant_cap"])
    wl = pref["watchlist"] or "Koi stock nahi"
    wl_mode = "Sirf Watchlist Stocks" if pref["watchlist_only"] else "All Market Stocks"

    msg = (
        f"⚙️ <b>Aapki Personal Alert Settings</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"• <b>Mode:</b> {mode_label}\n"
        f"• <b>Market Cap Filter:</b> {cap_label}\n"
        f"• <b>Watchlist ({wl_mode}):</b> <code>{html.escape(wl)}</code>\n\n"
        f"Button tap karein ya seedhe likh kar bhejein:\n"
        f"• Score/Cap: <i>\"55 se up instant\"</i> ya <i>\"only large cap instant\"</i>\n"
        f"• Watchlist: <i>\"watch: RELIANCE, TCS, TATASTEEL\"</i>"
    )
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "⚡ Sabhi Instant (25+)", "callback_data": "pref:mode_all"},
                {"text": "🛡️ Default (65+ Instant)", "callback_data": "pref:mode_default65"},
            ],
            [
                {"text": "🏢 Only Large Cap", "callback_data": "pref:cap_large"},
                {"text": "📊 Only Mid Cap", "callback_data": "pref:cap_mid"},
            ],
            [
                {"text": "🎯 Score 55+ Instant", "callback_data": "pref:score_55"},
                {"text": "⭐ Watchlist Kaise Banayein", "callback_data": "pref:wl_help"},
            ],
            [
                {"text": "🌐 All Stocks Mode", "callback_data": "pref:wl_off"},
                {"text": "🔄 Reset to Default", "callback_data": "pref:reset_ask"},
            ],
        ]
    }
    send_telegram_text(chat_id, msg, reply_markup=keyboard)


def handle_pref_command(conn: sqlite3.Connection, chat_id: str, text: str) -> bool:
    """Handles preference buttons/commands including confirmable Reset. Returns True if handled."""
    q = text.lower().strip()

    if q == "reset_ask" or q == "reset":
        keyboard = {
            "inline_keyboard": [
                [
                    {"text": "✅ Haan, Reset Karein", "callback_data": "pref:reset_confirm"},
                    {"text": "❌ Cancel", "callback_data": "pref:reset_cancel"},
                ]
            ]
        }
        send_telegram_text(
            chat_id,
            "⚠️ <b>Confirm Reset?</b>\n\nKya aap apni sabhi customizations (Large/Mid Cap filter, custom score) hata kar <b>Default (Score 65+ Instant, All Caps)</b> par reset karna chahte hain?",
            reply_markup=keyboard,
        )
        return True

    if q == "wl_help":
        send_telegram_text(
            chat_id,
            "⭐ <b>Apni Personal Watchlist Banayein:</b>\n\n"
            "Bas apne favourite stocks ke naam ya symbol likh kar bhej dein aise:\n"
            "<code>watch: RELIANCE, TCS, HDFCBANK, HAL</code>\n\n"
            "• Iske baad aapko <b>sirf unhi stocks</b> ki news aur events milenge!\n"
            "• Wapas sabhi stocks chalu karne ke liye <code>all stocks</code> likhein ya Settings me <b>All Stocks Mode</b> dabayein.",
        )
        return True

    if q == "wl_off" or q == "all stocks" or "all stocks" in q:
        update_subscriber_prefs(conn, chat_id, watchlist_only=0)
        send_telegram_text(chat_id, "🌐 <b>All Stocks Mode On!</b> Ab aapko poore NSE/BSE market ke alerts milenge.")
        return True

    if q.startswith("watch:") or q.startswith("watchlist:") or q.startswith("/watch "):
        raw_stocks = text.split(":", 1)[1] if ":" in text else text.split(None, 1)[1]
        cleaned = ", ".join(s.strip().upper() for s in raw_stocks.split(",") if s.strip())
        if not cleaned:
            send_telegram_text(chat_id, "⚠️ Kam se kam ek stock likhein, jaise: <code>watch: RELIANCE, TCS</code>")
            return True
        update_subscriber_prefs(conn, chat_id, watchlist=cleaned, watchlist_only=1)
        send_telegram_text(
            chat_id,
            f"⭐ <b>Watchlist Saved!</b>\nAb aapko sirf in stocks ke alerts aayenge:\n<code>{html.escape(cleaned)}</code>\n\n(Wapas sabhi stocks ke liye <code>all stocks</code> likhein.)",
        )
        return True

    if q == "reset_confirm":
        update_subscriber_prefs(
            conn, chat_id, instant_mode="smart", min_instant_score=DEFAULT_FLASH_SCORE, instant_cap="all", watchlist="", watchlist_only=0
        )
        send_telegram_text(
            chat_id,
            f"🔄 <b>Reset Complete!</b> Aapki settings wapas <b>Default (Score {DEFAULT_FLASH_SCORE}+ Instant, All Caps)</b> par set ho gayi hain.",
        )
        return True

    if q == "reset_cancel":
        send_telegram_text(chat_id, "✅ Reset cancel kar diya gaya — aapki purani settings waise hi rahengi.")
        return True

    if q == "mode_all" or ("sabhi" in q and "instant" in q) or ("all" in q and "instant" in q and "cap" not in q):
        update_subscriber_prefs(conn, chat_id, instant_mode="all", min_instant_score=25)
        send_telegram_text(chat_id, "✅ <b>Updated!</b> Ab aapko <b>sabhi alerts (Score 25+)</b> turant instant milenge.")
        return True

    if q == "mode_default65" or ("default" in q and "instant" in q):
        update_subscriber_prefs(
            conn, chat_id, instant_mode="smart", min_instant_score=DEFAULT_FLASH_SCORE, instant_cap="all"
        )
        send_telegram_text(
            chat_id,
            f"✅ <b>Updated!</b> Default mode set: <b>{DEFAULT_FLASH_SCORE}+ Score, Red Flags, Events & Shocks</b> instant, baaki 8:30 PM Digest me.",
        )
        return True

    if q == "cap_large" or ("large" in q and "instant" in q):
        update_subscriber_prefs(conn, chat_id, instant_cap="large")
        send_telegram_text(chat_id, "✅ <b>Updated!</b> Ab instant alerts sirf <b>Large Cap</b> stocks (aur Sector/Policy) ke liye aayenge.")
        return True

    if q == "cap_mid" or ("mid" in q and "instant" in q):
        update_subscriber_prefs(conn, chat_id, instant_cap="mid")
        send_telegram_text(chat_id, "✅ <b>Updated!</b> Ab instant alerts sirf <b>Mid Cap</b> stocks (aur Sector/Policy) ke liye aayenge.")
        return True

    if q == "cap_small" or ("small" in q and "instant" in q):
        update_subscriber_prefs(conn, chat_id, instant_cap="small")
        send_telegram_text(chat_id, "✅ <b>Updated!</b> Ab instant alerts sirf <b>Small Cap</b> stocks (aur Sector/Policy) ke liye aayenge.")
        return True

    if q.startswith("score_") or ("instant" in q and re.search(r"\b(\d{1,3})\b", q)):
        nums = re.findall(r"\b(\d{1,3})\b", q)
        if nums:
            val = max(1, min(100, int(nums[0])))
            update_subscriber_prefs(conn, chat_id, instant_mode="smart", min_instant_score=val)
            send_telegram_text(
                chat_id,
                f"✅ <b>Updated!</b> Ab aapko <b>Score ±{val}+</b> wale alerts instant milenge (baaki 8:30 PM Digest me).",
            )
            return True

    return False


def query_digest_rows(
    conn: sqlite3.Connection, query_text: str
) -> tuple[str, list[tuple]]:
    q = query_text.lower()
    cutoff = int(time.time()) - (36 * 3600)
    cur = conn.execute(
        """
        SELECT company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at
        FROM digest_queue
        WHERE created_at >= ?
        ORDER BY ABS(score) DESC
        """,
        (cutoff,),
    )
    rows = cur.fetchall()

    min_abs = 0
    nums = re.findall(r"\b(\d{1,3})\b", q)
    if nums:
        cand = int(nums[0])
        if 1 <= cand <= 100:
            min_abs = cand

    cap_filter = None
    if "mid" in q:
        cap_filter = "Mid Cap"
    elif "large" in q:
        cap_filter = "Large Cap"
    elif "small" in q or "micro" in q or "sme" in q:
        cap_filter = "Small"

    cat_filter = None
    if "promoter" in q or "holding" in q or "fii" in q or "dii" in q or "insider" in q:
        cat_filter = "Promoter / FII-DII"
    elif "order" in q or "contract" in q:
        cat_filter = "Order / Contract"
    elif "policy" in q or "gov" in q or "rbi" in q or "rule" in q:
        cat_filter = "Govt / Global Policy"
    elif "result" in q or "turnaround" in q:
        cat_filter = "Results / Turnaround"
    elif "red" in q or "negative" in q or "gir" in q:
        cat_filter = "NEGATIVE_ONLY"
    elif "positive" in q or "tezi" in q or "gain" in q:
        cat_filter = "POSITIVE_ONLY"

    filtered = []
    for row in rows:
        _name, _ticker, mcap, cat, score, _etype, _summ, _link, _ht, _pub, _cat_ts = row
        if abs(score) < min_abs:
            continue
        if cap_filter:
            if cap_filter == "Small":
                if "Small" not in mcap and "Micro" not in mcap:
                    continue
            elif mcap != cap_filter:
                continue
        if cat_filter == "NEGATIVE_ONLY" and score >= 0:
            continue
        elif cat_filter == "POSITIVE_ONLY" and score <= 0:
            continue
        elif cat_filter and cat_filter not in ("NEGATIVE_ONLY", "POSITIVE_ONLY"):
            if cat != cat_filter:
                continue
        filtered.append(row)

    title_parts = []
    if min_abs:
        title_parts.append(f"Score ≥ {min_abs}")
    if cap_filter:
        title_parts.append(cap_filter)
    if cat_filter:
        title_parts.append(cat_filter)
    label = " | ".join(title_parts) if title_parts else "All Queued Updates"
    deduped = []
    seen_keys = set()
    for r in filtered:
        skey = normalize_stock_key(r[0], r[1])
        if skey and skey in seen_keys:
            continue
        if skey:
            seen_keys.add(skey)
        deduped.append(r)
    return label, deduped


def send_filtered_digest(
    conn: sqlite3.Connection, chat_id: str, query_text: str
) -> None:
    """Sends ALL matching updates cleanly (splits into Part 1/2 only if >3900 chars)."""
    label, rows = query_digest_rows(conn, query_text)
    if not rows:
        send_telegram_text(
            chat_id,
            f"🔍 <b>Filter:</b> {html.escape(label)}\n\n"
            "Abhi is filter me koi queued update nahi mila. Dusra filter try karein (jaise <code>/digest</code> ya <code>mid cap 30+</code>).",
        )
        return

    entries: list[str] = []
    for name, ticker, mcap, _cat, score, etype, summ, link, htitle, pub_ist, created_ts in rows:
        dot = "🟢" if score > 0 else "🔴"
        title_show = htitle or etype
        if not pub_ist or pub_ist == "Time not specified":
            pub_ist = datetime.fromtimestamp(created_ts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        time_tag = f" • 🕒 {html.escape(pub_ist)}"
        entries.append(
            f"{dot} <b>{html.escape(title_show)}</b> — "
            f"<a href=\"{html.escape(link)}\"><b>{html.escape(name)}</b></a> "
            f"({html.escape(ticker)} • {html.escape(mcap)} • <b>{score:+d}</b>{time_tag})\n"
            f"   <i>{html.escape(summ)}</i>"
        )

    chunks: list[str] = []
    current_chunk: list[str] = []
    current_len = 0
    for entry in entries:
        if current_chunk and current_len + len(entry) + 2 > 3700:
            chunks.append("\n\n".join(current_chunk))
            current_chunk = [entry]
            current_len = len(entry)
        else:
            current_chunk.append(entry)
            current_len += len(entry) + 2
    if current_chunk:
        chunks.append("\n\n".join(current_chunk))

    total_parts = len(chunks)
    for idx, body in enumerate(chunks, start=1):
        part_tag = f" (Part {idx}/{total_parts})" if total_parts > 1 else ""
        header = f"📋 <b>DIGEST: {html.escape(label)} ({len(rows)} Updates){part_tag}</b>\n━━━━━━━━━━━━━━━━━━\n\n"
        send_telegram_text(chat_id, header + body)


def process_natural_user_message(
    client: genai.Client, conn: sqlite3.Connection, chat_id: str, raw_text: str
) -> None:
    """Uses Gemini to answer today's news questions OR set stock-only watchlist cleanly."""
    # First check fast rule-based pref/score commands
    with DB_LOCK:
        handled_fast = handle_pref_command(conn, chat_id, raw_text)
    if handled_fast:
        return

    cutoff = int(time.time()) - (36 * 3600)
    with DB_LOCK:
        rows = conn.execute(
            """
            SELECT id, company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at
            FROM digest_queue
            WHERE created_at >= ?
            ORDER BY created_at DESC
            LIMIT 60
            """,
            (cutoff,),
        ).fetchall()

    news_lines = []
    row_map: dict[int, tuple] = {}
    for r in rows:
        rid, cname, ticker, mcap, cat, score, etype, summ, link, htitle, pub_ist, cts = r
        row_map[rid] = r
        news_lines.append(
            f"ID={rid} | {cname} ({ticker}, {mcap}) | Cat={cat} | Score={score:+d} | Title={htitle or etype} | Summary={summ}"
        )
    news_context = "\n".join(news_lines) if news_lines else "No news items stored in last 36 hours."

    prompt = (
        f"User Message: {raw_text}\n\n"
        f"NEWS_LIST (Last 36h):\n{news_context}\n\n"
        "Classify the user's intent:\n"
        "- If they ask a question (e.g., 'aaj kis company me promoter holding badhi he', 'koi pharma news?'), pick all matching IDs from NEWS_LIST.\n"
        "- If they ask to send ONLY updates of specific stock(s) (e.g., 'muje hdfc bank ke hi updates bhejna'), set intent_type='set_watchlist' and put stock name + NSE symbol in watchlist_stocks_csv.\n"
        "- If they ask to go back to normal/all stocks, set intent_type='reset_to_normal'."
    )

    intent: UserQueryIntent | None = None
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            resp = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=UserQueryIntent,
                    temperature=0.1,
                ),
            )
            if resp.text:
                intent = UserQueryIntent.model_validate_json(resp.text)
                break
        except Exception as exc:
            logger.warning("Natural query AI failed on %s: %s", model_name, exc)
            time.sleep(2)

    if intent is None:
        send_filtered_digest(conn, chat_id, raw_text)
        return

    if intent.intent_type == "set_watchlist" and intent.watchlist_stocks_csv.strip():
        cleaned = ", ".join(
            s.strip().upper() for s in intent.watchlist_stocks_csv.split(",") if s.strip()
        )
        with DB_LOCK:
            update_subscriber_prefs(conn, chat_id, watchlist=cleaned, watchlist_only=1)
        send_telegram_text(
            chat_id,
            f"⭐ <b>Watchlist Mode Activated!</b>\n\n"
            f"Aapke liye default all-market alerts band karke ab <b>sirf</b> in stocks ke updates bheje jayenge:\n"
            f"<code>{html.escape(cleaned)}</code>\n\n"
            f"🔄 <b>Wapas normal (default 65+ all-market) karne ke liye:</b> bas likh kar bhejein <code>all stocks</code> (ya <code>/settings</code> me <b>Reset to Default</b> dabayein).",
        )
        return

    if intent.intent_type == "reset_to_normal":
        with DB_LOCK:
            update_subscriber_prefs(
                conn,
                chat_id,
                instant_mode="smart",
                min_instant_score=DEFAULT_FLASH_SCORE,
                instant_cap="all",
                watchlist="",
                watchlist_only=0,
            )
        send_telegram_text(
            chat_id,
            f"🔄 <b>Normal Mode Restored!</b>\nAb aapko wapas default settings (Score <b>{DEFAULT_FLASH_SCORE}+</b> all-market alerts + 8:30 PM Digest) milenge.",
        )
        return

    # ask_news_query (DO NOT modify user's normal settings!)
    matched_rows = [row_map[mid] for mid in intent.matching_row_ids if mid in row_map]
    # Deduplicate by normalized stock key
    deduped = []
    seen_s = set()
    for r in matched_rows:
        sk = normalize_stock_key(r[1], r[2])
        if sk and sk in seen_s:
            continue
        if sk:
            seen_s.add(sk)
        deduped.append(r)

    if not deduped:
        send_telegram_text(
            chat_id,
            f"🔍 <b>Query:</b> {html.escape(raw_text)}\n\n"
            "Aaj (pichle 36 ghante) me is topic par koi matching news nahi mili.",
        )
        return

    entries = []
    for _rid, cname, ticker, mcap, _cat, score, etype, summ, link, htitle, pub_ist, cts in deduped:
        dot = "🟢" if score > 0 else "🔴"
        title_show = htitle or etype
        if not pub_ist or pub_ist == "Time not specified":
            pub_ist = datetime.fromtimestamp(cts, tz=timezone.utc).astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        entries.append(
            f"{dot} <b>{html.escape(title_show)}</b>\n"
            f"🏢 <b>{html.escape(cname)}</b> ({html.escape(ticker)} • {html.escape(mcap)})\n"
            f"📊 <b>Impact Score:</b> {score:+d}/100\n"
            f"🕒 <b>News Time:</b> {html.escape(pub_ist)}\n"
            f"📝 <b>AI Summary:</b> {html.escape(summ)}\n"
            f"🔗 <a href=\"{html.escape(link)}\">Source Link</a>"
        )

    header = f"🔍 <b>{html.escape(intent.reply_note_hinglish)} ({len(deduped)} Found)</b>\n━━━━━━━━━━━━━━━━━━\n\n"
    chunk: list[str] = []
    clen = len(header)
    for ent in entries:
        if chunk and clen + len(ent) + 2 > 3800:
            send_telegram_text(chat_id, header + "\n\n".join(chunk))
            chunk = [ent]
            clen = len(ent)
        else:
            chunk.append(ent)
            clen += len(ent) + 2
    if chunk:
        send_telegram_text(chat_id, header + "\n\n".join(chunk))


def sync_telegram_subscribers(conn: sqlite3.Connection, client: genai.Client | None = None) -> None:
    last_offset = get_state(conn, "last_update_id")
    params: dict[str, int] = {"timeout": 2}
    if last_offset is not None:
        params["offset"] = int(last_offset) + 1

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        logger.warning("Failed to sync Telegram updates: %s", exc)
        return

    updates = data.get("result", [])
    if not updates:
        return

    max_update_id = int(last_offset) if last_offset is not None else 0
    for upd in updates:
        upd_id = upd.get("update_id", 0)
        if upd_id > max_update_id:
            max_update_id = upd_id

        cb = upd.get("callback_query")
        if cb:
            cb_id = cb.get("id", "")
            if cb_id:
                answer_callback_query(cb_id)
            chat_id = str(cb.get("message", {}).get("chat", {}).get("id", "")).strip()
            cb_data = cb.get("data", "")
            if chat_id and cb_data.startswith("digest:"):
                send_filtered_digest(conn, chat_id, cb_data.replace("digest:", ""))
            elif chat_id and cb_data.startswith("pref:"):
                handle_pref_command(conn, chat_id, cb_data.replace("pref:", ""))
            continue

        msg = upd.get("message") or upd.get("edited_message")
        if not msg:
            continue

        chat = msg.get("chat", {})
        chat_id = str(chat.get("id", "")).strip()
        if not chat_id:
            continue

        raw_text = (msg.get("text") or "").strip()
        text = raw_text.lower()
        username = chat.get("username") or ""
        first_name = chat.get("first_name") or "User"

        if text.startswith("/stop") or text.startswith("/unsubscribe"):
            remove_subscriber(conn, chat_id)
            try:
                send_telegram_text(
                    chat_id,
                    "❌ <b>Unsubscribed!</b> Aapko ab stock alerts nahi aayenge.\n"
                    "Dobara shuru karne ke liye /start bhejein.",
                )
            except Exception:
                pass
        elif text.startswith("/start") or text.startswith("/subscribe"):
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            try:
                send_telegram_text(
                    chat_id,
                    "✅ <b>Welcome to Indian Stock Institutional Bot!</b>\n\n"
                    "• 🟢 = Positive Side | 🔴 = Negative Side\n"
                    f"• ⚡ <b>Default Mode:</b> Score <b>{DEFAULT_FLASH_SCORE}+</b>, Red Flags, Big Events, Commodity Shocks & Sector Impacts turant aayenge.\n"
                    "• 🌙 <b>Raat 8:30 PM Digest:</b> Baaki sabhi updates ek hi message me milenge — aap likh kar bhi filter maang sakte hain (e.g., <i>\"45 se jyada impact wale mid cap stock\"</i>).\n"
                    "• ⚙️ Apne hisaab se instant filter badalne ke liye /settings dabayein.",
                )
                send_settings_menu(conn, chat_id)
            except Exception:
                pass
        elif text.startswith("/settings") or text.startswith("/prefs"):
            if not is_blocked_user(conn, chat_id):
                add_subscriber(conn, chat_id, username, first_name)
                send_settings_menu(conn, chat_id)
        elif text == "/users" and chat_id in ADMIN_CHAT_IDS:
            rows = conn.execute(
                "SELECT chat_id, username, first_name FROM subscribers"
            ).fetchall()
            if not rows:
                send_telegram_text(chat_id, "Abhi koi subscriber nahi hai.")
            else:
                lines = [
                    f"• <b>{html.escape(r[2] or 'User')}</b> (@{html.escape(r[1] or 'no_username')}) — <code>{r[0]}</code>"
                    + (" 👑" if r[0] in ADMIN_CHAT_IDS else "")
                    for r in rows
                ]
                send_telegram_text(
                    chat_id,
                    f"👥 <b>Active Subscribers ({len(rows)}):</b>\n\n"
                    + "\n".join(lines)
                    + "\n\nKisi ko hatane ke liye bhejein:\n<code>/remove CHAT_ID</code> (ya <code>/remove @username</code>)",
                )
        elif (text.startswith("/remove ") or text.startswith("/kick ")) and chat_id in ADMIN_CHAT_IDS:
            target = raw_text.split(None, 1)[1]
            removed_id = block_and_remove_user(conn, target)
            if removed_id:
                send_telegram_text(
                    chat_id,
                    f"🚫 <b>Removed & Blocked!</b> User <code>{html.escape(removed_id)}</code> ko bot se hata diya gaya hai.",
                )
            else:
                send_telegram_text(
                    chat_id,
                    "⚠️ User nahi mila. Pehle <code>/users</code> bhejkar sahi ID ya username dekhein.",
                )
        elif text.startswith("/unblock ") and chat_id in ADMIN_CHAT_IDS:
            target = raw_text.split(None, 1)[1].strip()
            conn.execute("DELETE FROM blocked_users WHERE chat_id = ?", (target,))
            conn.commit()
            send_telegram_text(chat_id, f"✅ User <code>{html.escape(target)}</code> ko unblock kar diya gaya hai.")
        elif raw_text:
            if is_blocked_user(conn, chat_id):
                continue
            add_subscriber(conn, chat_id, username, first_name)
            if text.startswith("/digest"):
                send_filtered_digest(conn, chat_id, raw_text)
            elif client is not None:
                process_natural_user_message(client, conn, chat_id, raw_text)
            elif not handle_pref_command(conn, chat_id, raw_text):
                send_filtered_digest(conn, chat_id, raw_text)

    set_state(conn, "last_update_id", str(max_update_id))


# ---------------------------------------------------------------------------
# Feed Fetching & Noise Filtering
# ---------------------------------------------------------------------------

def should_analyze(title: str, summary: str, feed_kind: str) -> bool:
    if not FILTER_ROUTINE_NOISE:
        return True

    combined = f"{title} {summary}".lower()
    if any(kw in combined for kw in ROUTINE_NOISE_KEYWORDS):
        return False

    if feed_kind in ("event", "insider"):
        return True

    if feed_kind == "policy":
        return any(kw in combined for kw in POLICY_RELEVANCE_KEYWORDS)

    return any(kw in combined for kw in HIGH_IMPACT_KEYWORDS)


def format_published_ist(entry: dict) -> str:
    """Converts any RSS/Atom timestamp to exact readable IST date & time."""
    tm = entry.get("published_parsed") or entry.get("updated_parsed")
    if tm:
        try:
            utc_ts = calendar.timegm(tm)
            dt_ist = datetime.fromtimestamp(utc_ts, tz=timezone.utc).astimezone(IST)
            return dt_ist.strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            pass

    raw = (
        entry.get("published")
        or entry.get("updated")
        or entry.get("date")
        or ""
    ).strip()
    if raw:
        try:
            dt = parsedate_to_datetime(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            pass
        try:
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(IST).strftime("%d %b %Y, %I:%M %p IST")
        except Exception:
            return raw

    return datetime.now(IST).strftime("%d %b %Y, %I:%M %p IST")


def fetch_feed_entries(feed_cfg: dict[str, str]) -> list[dict[str, str]]:
    try:
        resp = requests.get(
            feed_cfg["url"], headers=HTTP_HEADERS, timeout=15
        )
        resp.raise_for_status()
        parsed = feedparser.parse(resp.content)
        items: list[dict[str, str]] = []
        for entry in parsed.entries[:20]:
            pub_ist = format_published_ist(entry)
            items.append(
                {
                    "source": feed_cfg["name"],
                    "kind": feed_cfg["kind"],
                    "title": entry.get("title", "").strip(),
                    "summary": entry.get("summary", "").strip(),
                    "link": entry.get("link", feed_cfg["url"]).strip(),
                    "published": pub_ist,
                }
            )
        return items
    except Exception as exc:
        logger.warning("Failed to fetch %s: %s", feed_cfg["name"], exc)
        return []


# ---------------------------------------------------------------------------
# Global Markets, Commodity Margin Shocks & NSE FII/DII
# ---------------------------------------------------------------------------

def fetch_yahoo_quote(symbol: str) -> tuple[float, float] | None:
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
        resp = requests.get(
            url,
            params={"range": "5d", "interval": "1d"},
            headers={"User-Agent": HTTP_HEADERS["User-Agent"]},
            timeout=10,
        )
        resp.raise_for_status()
        meta = resp.json()["chart"]["result"][0]["meta"]
        price = meta.get("regularMarketPrice")
        prev = meta.get("chartPreviousClose") or meta.get("previousClose")
        if price is None or not prev:
            return None
        pct = (price - prev) / prev * 100.0
        return float(price), float(pct)
    except Exception:
        return None


def fetch_market_quotes() -> list[dict[str, str]]:
    quotes: list[dict[str, str]] = []
    for label, symbol in GLOBAL_TICKERS:
        res = fetch_yahoo_quote(symbol)
        if not res:
            continue
        price, pct = res
        sign = "+" if pct >= 0 else ""
        quotes.append(
            {
                "label": label,
                "price": f"{price:,.2f}",
                "change": f"{sign}{pct:.2f}%",
                "pct": pct,
                "emoji": "🟢" if pct >= 0 else "🔴",
            }
        )
    return quotes


def check_commodity_shocks(
    conn: sqlite3.Connection, subs: list[dict]
) -> None:
    now = int(time.time())
    for item in COMMODITY_WATCH:
        res = fetch_yahoo_quote(item["symbol"])
        if not res:
            continue
        price, pct = res
        if abs(pct) < COMMODITY_SHOCK_PCT:
            continue

        state_key = f"comm_shock_{item['symbol']}"
        last_sent = get_state(conn, state_key)
        if last_sent and (now - int(last_sent)) < 86400:
            continue

        dot = "🔴" if pct > 0 else "🟢"
        verb = "Increase" if pct > 0 else "Drop"
        companies = item["up_companies"] if pct > 0 else item["down_companies"]
        msg = (
            f"{dot} <b>Sector Impact: Raw Material Price {verb} by {pct:+.2f}% ({html.escape(item['name'])})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"💲 <b>Current Price:</b> {price:,.2f} (<b>{pct:+.2f}%</b>)\n"
            f"🏢 <b>Impact on Companies:</b> {html.escape(companies)}\n\n"
            f"📝 <b>AI Summary:</b> {html.escape(item['name'])} me {abs(pct):.2f}% ki achanak move se in companies ke input cost aur operating margins par seedha asar padega."
        )
        if broadcast_to_subscribers(conn, subs, msg) > 0:
            set_state(conn, state_key, str(now))
            logger.info("Commodity shock sent: %s (%.2f%%)", item["name"], pct)


def fetch_nse_fii_dii() -> str:
    try:
        session = requests.Session()
        session.headers.update(
            {
                "User-Agent": HTTP_HEADERS["User-Agent"],
                "Accept": "application/json, text/plain, */*",
                "Referer": "https://www.nseindia.com/reports/fii-dii",
            }
        )
        session.get("https://www.nseindia.com", timeout=10)
        resp = session.get(
            "https://www.nseindia.com/api/fiidiiTradeReact", timeout=10
        )
        resp.raise_for_status()
        rows = resp.json()
        lines = []
        for row in rows:
            cat = row.get("category", "")
            date_str = row.get("date", "")
            buy_val = row.get("buyValue", "0")
            sell_val = row.get("sellValue", "0")
            net_val = row.get("netValue", "0")
            try:
                net_num = float(str(net_val).replace(",", ""))
                icon = "🟢 Net Buy" if net_num >= 0 else "🔴 Net Sell"
            except ValueError:
                icon = "Net"
            lines.append(
                f"• <b>{html.escape(cat)}</b> ({html.escape(date_str)}): "
                f"{icon} <b>₹{html.escape(str(net_val))} Cr</b> "
                f"(Buy ₹{buy_val} | Sell ₹{sell_val})"
            )
        if lines:
            return "\n".join(lines)
    except Exception as exc:
        logger.warning("NSE FII/DII API unavailable: %s", exc)
    return "• FII/DII data NSE server se abhi fetch nahi ho paya (check <a href='https://www.nseindia.com/reports/fii-dii'>NSE FII/DII Page</a>)."


# ---------------------------------------------------------------------------
# Gemini AI Veteran Analyst Engine
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """
You are a 50+ year Indian stock market veteran, former mutual fund manager, and forensic equity analyst.
Analyze each numbered item in the batch and return one result per item_index.

STRICT INSTITUTIONAL RULES & GUARDRAILS:
1. HEADLINE TITLE: Put the exact category + metric in headline_title (e.g., "Promoter Holding + by 1.45%", "Order Win ₹420 Cr", "Q2 Profit +42% YoY", "Governance Red Flag: CFO Exit", "Govt PLI Boost for Solar").
2. SECTOR-WIDE CONSOLIDATION: If a news/policy/rule/tariff affects a whole sector or multiple companies (rather than 1 company), set is_sector_wide=true, market_cap='Macro / Sector', affected_sectors='<Sector Name>', and list top 4-6 impacted Indian companies in impacted_companies (e.g., 'HAL, BEL, Mazagon Dock, Data Patterns').
3. MATERIALITY CHECK: Compare order/contract/penalty size against company scale. A Rs 50-100 Cr order for a Large Cap is low impact (+10 to +25), whereas for a Small Cap it can be +65 to +85.
4. GOVERNANCE RED FLAGS (is_red_flag = true, score -75 to -100, category='Governance Red Flag'): Auditor/CFO/Independent Director abrupt exit, Promoter pledge spike/invocation, SEBI ban/penalty, ED/IT raid, NCLT/insolvency, loan default.
5. OPERATOR / MOU TRAP GUARDRAIL: Non-binding MoUs must NEVER exceed +25. Reserve +60 to +100 for binding orders, turnaround results, buybacks, USFDA EIR, MSCI/Nifty inclusion, or promoter open-market buying.
6. PROMOTER / FII-DII DEALS (kind='insider' or stake news, category='Promoter / FII-DII'): Promoter open-market buying / FII-DII stake increase is positive (+45 to +75); heavy promoter selling / anchor lock-in unlock is negative (-40 to -70).
7. SHARP TRIGGERS (category='Rating / USFDA / Index'): MSCI/Nifty/FTSE inclusion/exclusion, ASM/ESM/F&O ban, Credit Rating upgrade/downgrade, USFDA EIR/Form 483/Import Alert, Commercial Production start, Turnaround/Debt-Free.
8. MARKET CAP & SME RISK: Classify market_cap accurately ('Large Cap', 'Mid Cap', 'Small Cap', 'Micro / SME', or 'Macro / Sector'). Set is_sme_or_circuit_risk=true for illiquid SME/micro-caps.
9. INDIA-ONLY RELEVANCE: If an item from a global feed is about a foreign company or crypto token (e.g., US crypto, individual US/EU stocks) with NO direct Indian listed stock or Indian sector impact, set impact_score=0.

SCORING HORIZON (-100 to +100):
- +75..+100: 1-2 days | +50..+74: within 1 month | +25..+49: 1-2 months | +1..+24: long term
- -1..-24: long term | -25..-49: 1-2 months | -50..-74: within 1 month | -75..-100: 1-2 days
Write summary_hinglish in 1 crisp Hinglish sentence explaining what happened and why it matters.
""".strip()


def analyze_batch(
    client: genai.Client, batch: list[dict[str, str]]
) -> dict[int, NewsAnalysis]:
    prompt_parts = []
    for idx, item in enumerate(batch):
        prompt_parts.append(
            f"[ITEM {idx}]\n"
            f"Source: {item['source']} (kind={item['kind']})\n"
            f"Published: {item['published']}\n"
            f"Title: {item['title']}\n"
            f"Details: {item['summary'][:500]}\n"
        )
    prompt = "\n".join(prompt_parts)

    models_to_try = [GEMINI_MODEL, FALLBACK_MODEL]
    for attempt in range(3):
        model_name = models_to_try[min(attempt, len(models_to_try) - 1)]
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    system_instruction=SYSTEM_PROMPT,
                    response_mime_type="application/json",
                    response_schema=BatchAnalysisResponse,
                    temperature=0.2,
                ),
            )
            if not response.text:
                continue
            parsed = BatchAnalysisResponse.model_validate_json(response.text)
            return {res.item_index: res for res in parsed.results}
        except Exception as exc:
            err_str = str(exc)
            if "429" in err_str or "503" in err_str or "RESOURCE_EXHAUSTED" in err_str:
                wait_sec = 20 if "429" in err_str else 8
                logger.warning("Rate/capacity limit on %s. Waiting %ds...", model_name, wait_sec)
                time.sleep(wait_sec)
            else:
                logger.error("Gemini batch failed on %s: %s", model_name, exc)
                break
    return {}


def generate_market_estimate(
    client: genai.Client, quotes_text: str, events_text: str
) -> MarketOutlookResponse | None:
    prompt = (
        f"Global, VIX, Yield & Indian Market Snapshot:\n{quotes_text}\n\n"
        f"Today's / Upcoming Big Indian Events:\n{events_text}\n\n"
        "As a 50-year Indian market veteran, estimate today's Nifty/market direction and sectors in focus."
    )
    for model_name in (GEMINI_MODEL, FALLBACK_MODEL):
        try:
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=MarketOutlookResponse,
                    temperature=0.3,
                ),
            )
            if response.text:
                return MarketOutlookResponse.model_validate_json(response.text)
        except Exception as exc:
            logger.warning("Market estimate failed on %s: %s", model_name, exc)
            time.sleep(5)
    return None


# ---------------------------------------------------------------------------
# Alert Formatting, Per-User Matching & Scheduled Briefings
# ---------------------------------------------------------------------------

def format_flash_alert(item: dict[str, str], analysis: NewsAnalysis) -> str:
    score = analysis.impact_score
    horizon = score_to_horizon_label(score)

    if score > 0:
        dot = "🟢"
        score_text = f"+{score}/100 (Positive)"
    elif score < 0:
        dot = "🔴"
        score_text = f"{score}/100 (Negative)"
    else:
        dot = "⚪"
        score_text = "0/100 (Neutral)"

    # Sector-wide / Policy consolidated format (1 message, all affected companies listed)
    if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
        companies_list = (
            analysis.impacted_companies
            if analysis.impacted_companies and analysis.impacted_companies != "N/A"
            else analysis.company_name
        )
        return (
            f"{dot} <b>Sector Impact: {html.escape(analysis.affected_sectors)} — {html.escape(analysis.headline_title)}</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🕒 <b>News Time:</b> {html.escape(item['published'])}\n"
            f"🏢 <b>Impact on Companies:</b> {html.escape(companies_list)}\n"
            f"📊 <b>Score:</b> {score_text}\n"
            f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n\n"
            f"📝 <b>AI Summary:</b> {html.escape(analysis.summary_hinglish)}\n\n"
            f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
        )

    title_line = f"{dot} <b>{html.escape(analysis.headline_title)}</b>"
    extra_lines = ""
    if analysis.is_upcoming_event:
        extra_lines += f"\n🗓 <b>Event Date:</b> {html.escape(analysis.event_date)}"
    if analysis.is_sme_or_circuit_risk:
        extra_lines += "\n⚠️ <b>Warning:</b> High Volatility / Circuit Liquidity Risk"

    return (
        f"{title_line}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🏢 <b>{html.escape(analysis.company_name)}</b> "
        f"({html.escape(analysis.ticker_or_code)} • {html.escape(analysis.market_cap)})\n"
        f"🕒 <b>News Time:</b> {html.escape(item['published'])}\n"
        f"📊 <b>Score:</b> {score_text}\n"
        f"⏱ <b>Timeframe:</b> {html.escape(horizon)}\n"
        f"🏷 <b>Category:</b> {html.escape(analysis.category)}"
        f"{extra_lines}\n\n"
        f"📝 <b>Summary:</b> {html.escape(analysis.summary_hinglish)}\n\n"
        f"🔗 <a href=\"{html.escape(item['link'])}\">Source: {html.escape(item['source'])}</a>"
    )


def matches_watchlist(watchlist_csv: str, analysis: NewsAnalysis) -> bool:
    terms = [t.strip().lower() for t in watchlist_csv.split(",") if t.strip()]
    if not terms:
        return True
    haystack = f"{analysis.company_name} {analysis.ticker_or_code} {analysis.impacted_companies}".lower()
    return any(t in haystack for t in terms)


def should_send_instant_to_user(sub: dict, analysis: NewsAnalysis) -> bool:
    abs_score = abs(analysis.impact_score)
    # Never send low-impact noise (2, 5, 10) unless it is a genuine Governance Red Flag
    if abs_score < DIGEST_MIN_ABS_SCORE and not analysis.is_red_flag:
        return False

    # Personal Watchlist-only filter
    if sub.get("watchlist_only") and sub.get("watchlist"):
        if not matches_watchlist(sub["watchlist"], analysis):
            return False
        # For user's own watchlist stocks, allow >= 25 impact immediately
        return True

    cap_pref = sub["instant_cap"]
    if cap_pref != "all" and not analysis.is_sector_wide and analysis.market_cap != "Macro / Sector":
        if cap_pref == "large" and analysis.market_cap != "Large Cap":
            return False
        if cap_pref == "mid" and analysis.market_cap != "Mid Cap":
            return False
        if cap_pref == "small" and "Small" not in analysis.market_cap and "Micro" not in analysis.market_cap:
            return False

    if sub["instant_mode"] == "all":
        return abs_score >= DIGEST_MIN_ABS_SCORE or analysis.is_red_flag

    min_score = sub["min_instant_score"]
    return (
        abs_score >= min_score
        or (analysis.is_red_flag and abs_score >= 50)
        or (analysis.is_upcoming_event and abs_score >= 50)
        or (analysis.is_sector_wide and abs_score >= min(55, min_score))
        or (analysis.category == "Promoter / FII-DII" and abs_score >= min(55, min_score))
    )


def maybe_send_scheduled_briefings(
    client: genai.Client, conn: sqlite3.Connection, subs: list[dict]
) -> None:
    if not subs:
        return

    now_ist = datetime.now(IST)
    today_str = now_ist.strftime("%Y-%m-%d")
    hhmm = now_ist.hour * 100 + now_ist.minute

    # 1. Pre-Market Morning Outlook (08:15 - 09:15 IST)
    if 815 <= hhmm <= 915 and get_state(conn, "last_premarket_date") != today_str:
        quotes = fetch_market_quotes()
        quotes_lines = [
            f"{q['emoji']} <b>{q['label']}:</b> {q['price']} ({q['change']})"
            for q in quotes
        ]
        quotes_text = "\n".join(quotes_lines) if quotes_lines else "Global quotes unavailable."

        cur = conn.execute(
            "SELECT company_name, event_type, event_date, score FROM upcoming_events ORDER BY created_at DESC LIMIT 8"
        )
        ev_rows = cur.fetchall()
        events_text = (
            "\n".join(
                f"• <b>{html.escape(r[0])}</b> — {html.escape(r[1])} ({html.escape(r[2])}) [{r[3]:+d}]"
                for r in ev_rows
            )
            if ev_rows
            else "• Aaj koi major queued corporate event nahi hai."
        )

        outlook = generate_market_estimate(client, quotes_text, events_text)
        outlook_block = ""
        if outlook:
            outlook_block = (
                f"\n🧭 <b>Today's Market Estimate ({html.escape(outlook.market_bias)}):</b>\n"
                f"{html.escape(outlook.nifty_estimate_hinglish)}\n"
                f"🎯 <b>Sectors in Focus:</b> {html.escape(outlook.sectors_in_focus)}\n"
            )

        msg = (
            f"🌅 <b>PRE-MARKET OUTLOOK ({now_ist.strftime('%d %b %Y')})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"🌍 <b>Global, VIX & Commodity Cues:</b>\n{quotes_text}\n"
            f"{outlook_block}\n"
            f"📅 <b>Key Scheduled Events:</b>\n{events_text}"
        )
        broadcast_to_subscribers(conn, subs, msg)
        set_state(conn, "last_premarket_date", today_str)

    # 2. Post-Market FII/DII Wrap (16:15 - 17:30 IST)
    if 1615 <= hhmm <= 1730 and get_state(conn, "last_postmarket_date") != today_str:
        quotes = fetch_market_quotes()
        india_lines = [
            f"{q['emoji']} <b>{q['label']}:</b> {q['price']} ({q['change']})"
            for q in quotes
            if q["label"] in ("Nifty 50", "Sensex", "India VIX", "Brent Crude ($)", "USD/INR")
        ]
        india_text = "\n".join(india_lines) if india_lines else "Closing data unavailable."
        fii_dii_text = fetch_nse_fii_dii()

        msg = (
            f"🌆 <b>POST-MARKET FII/DII WRAP ({now_ist.strftime('%d %b %Y')})</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"📉 <b>Market Closing:</b>\n{india_text}\n\n"
            f"🏦 <b>FII / DII Cash Activity:</b>\n{fii_dii_text}\n\n"
            f"🌙 <i>Baaki sabhi updates raat 8:30 PM Digest me milenge.</i>"
        )
        broadcast_to_subscribers(conn, subs, msg)
        set_state(conn, "last_postmarket_date", today_str)

    # 3. Nightly 8:30 PM IST Interactive Digest Menu (20:15 - 21:30 IST)
    if 2015 <= hhmm <= 2130 and get_state(conn, "last_nightly_digest_date") != today_str:
        cutoff = int(time.time()) - (24 * 3600)
        cur = conn.execute(
            "SELECT market_cap, category, score FROM digest_queue WHERE created_at >= ?",
            (cutoff,),
        )
        rows = cur.fetchall()
        if rows:
            total = len(rows)
            mid_45 = sum(1 for r in rows if r[0] == "Mid Cap" and abs(r[2]) >= 45)
            promo = sum(1 for r in rows if r[1] == "Promoter / FII-DII")
            pos_cnt = sum(1 for r in rows if r[2] > 0)
            neg_cnt = sum(1 for r in rows if r[2] < 0)

            msg = (
                f"🌙 <b>NIGHTLY STOCK DIGEST ({now_ist.strftime('%d %b %Y')})</b>\n"
                f"━━━━━━━━━━━━━━━━━━\n"
                f"Aaj ke <b>{total} queued updates</b> ready hain:\n"
                f"• 🟢 Positive: <b>{pos_cnt}</b> | 🔴 Negative: <b>{neg_cnt}</b>\n"
                f"• 💰 Promoter / FII-DII Deals: <b>{promo}</b>\n"
                f"• 📊 Mid-Cap (Score 45+): <b>{mid_45}</b>\n\n"
                f"Neeche button tap karein (1 hi message me sab aa jayega) ya apna custom filter likh kar bhejein:"
            )
            keyboard = {
                "inline_keyboard": [
                    [
                        {"text": f"📊 Mid-Cap 45+ ({mid_45})", "callback_data": "digest:midcap 45"},
                        {"text": f"💰 Promoter Deals ({promo})", "callback_data": "digest:promoter"},
                    ],
                    [
                        {"text": f"🟢 All Positive ({pos_cnt})", "callback_data": "digest:positive"},
                        {"text": f"🔴 All Negative ({neg_cnt})", "callback_data": "digest:negative"},
                    ],
                    [
                        {"text": f"📋 Show All in 1 Message ({total})", "callback_data": "digest:all"},
                    ],
                ]
            }
            broadcast_to_subscribers(conn, subs, msg, reply_markup=keyboard)
        set_state(conn, "last_nightly_digest_date", today_str)


# ---------------------------------------------------------------------------
# Main Polling Cycle
# ---------------------------------------------------------------------------

def run_cycle(client: genai.Client, conn: sqlite3.Connection) -> None:
    with DB_LOCK:
        subs = get_all_subscriber_prefs(conn)
    logger.info("Active public subscribers: %d", len(subs))

    if not subs:
        logger.info("No active subscribers yet. Waiting for /start.")
        return

    maybe_send_scheduled_briefings(client, conn, subs)
    check_commodity_shocks(conn, subs)

    logger.info("Scanning %d official feeds...", len(FEEDS))
    pending_items: list[tuple[str, dict[str, str]]] = []

    for feed_cfg in FEEDS:
        entries = fetch_feed_entries(feed_cfg)
        logger.info("Fetched %d items from %s", len(entries), feed_cfg["name"])

        for item in entries:
            if not item["title"]:
                continue

            item_hash = make_item_hash(
                item["source"], item["title"], item["link"]
            )
            if is_seen(conn, item_hash):
                continue

            if not should_analyze(item["title"], item["summary"], item["kind"]):
                mark_seen(conn, item_hash, item["source"], item["title"], 0)
                continue

            pending_items.append((item_hash, item))

    logger.info("High-signal items to analyze: %d", len(pending_items))
    alerts_sent = 0

    for i in range(0, len(pending_items), BATCH_SIZE):
        chunk = pending_items[i : i + BATCH_SIZE]
        batch_items = [pair[1] for pair in chunk]
        results = analyze_batch(client, batch_items)

        for idx, (item_hash, item) in enumerate(chunk):
            analysis = results.get(idx)
            if analysis is None:
                continue

            mark_seen(
                conn,
                item_hash,
                item["source"],
                item["title"],
                analysis.impact_score,
            )

            if analysis.is_upcoming_event:
                ev_key = hashlib.sha256(
                    f"{analysis.company_name}|{analysis.event_type}|{analysis.event_date}".encode()
                ).hexdigest()
                conn.execute(
                    """
                    INSERT OR REPLACE INTO upcoming_events
                    (event_key, company_name, event_type, event_date, score, summary_hinglish, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ev_key,
                        analysis.company_name,
                        analysis.event_type,
                        analysis.event_date,
                        analysis.impact_score,
                        analysis.summary_hinglish,
                        int(time.time()),
                    ),
                )
                conn.commit()

            abs_score = abs(analysis.impact_score)

            if abs_score >= DIGEST_MIN_ABS_SCORE:
                conn.execute(
                    """
                    INSERT INTO digest_queue
                    (company_name, ticker, market_cap, category, score, event_type, summary_hinglish, link, headline_title, published_ist, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        analysis.company_name,
                        analysis.ticker_or_code,
                        analysis.market_cap,
                        analysis.category,
                        analysis.impact_score,
                        analysis.event_type,
                        analysis.summary_hinglish,
                        item["link"],
                        analysis.headline_title,
                        item["published"],
                        int(time.time()),
                    ),
                )
                conn.commit()

            # Deduplicate Sector-Wide news (6h cooldown per sector) & Company news (48h cooldown)
            if analysis.is_sector_wide or analysis.market_cap == "Macro / Sector":
                cd_key = f"sector:{analysis.affected_sectors}"
                if is_in_cooldown(conn, cd_key, hours=SECTOR_COOLDOWN_HOURS):
                    continue
            elif not analysis.is_red_flag:
                cd_key = normalize_stock_key(analysis.company_name, analysis.ticker_or_code)
                if is_in_cooldown(conn, cd_key, hours=COMPANY_COOLDOWN_HOURS):
                    continue
            else:
                cd_key = ""

            matching_subs = [
                s for s in subs if should_send_instant_to_user(s, analysis)
            ]
            if matching_subs:
                msg = format_flash_alert(item, analysis)
                sent = broadcast_to_subscribers(conn, matching_subs, msg)
                if sent > 0:
                    alerts_sent += sent
                    if cd_key:
                        update_cooldown(conn, cd_key)
                    time.sleep(1.2)

        if i + BATCH_SIZE < len(pending_items):
            time.sleep(5)

    logger.info("Cycle complete. Flash alerts sent: %d", alerts_sent)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Indian Stock Market Institutional News, Commodity & Event Bot"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single scan cycle and exit.",
    )
    args = parser.parse_args()

    missing = [
        name
        for name, val in (
            ("GEMINI_API_KEY", GEMINI_API_KEY),
            ("TELEGRAM_BOT_TOKEN", TELEGRAM_BOT_TOKEN),
        )
        if not val
    ]
    if missing:
        raise SystemExit(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    client = genai.Client(api_key=GEMINI_API_KEY)
    conn = init_db(DB_PATH)

    if args.once:
        sync_telegram_subscribers(conn, client)
        run_cycle(client, conn)
        return

    def telegram_listener_loop() -> None:
        logger.info("Instant Telegram listener started (1.5s polling).")
        while True:
            try:
                sync_telegram_subscribers(conn, client)
            except Exception as exc:
                logger.warning("Listener error: %s", exc)
            time.sleep(1.5)

    listener_thread = threading.Thread(target=telegram_listener_loop, daemon=True)
    listener_thread.start()

    logger.info("Institutional Stock Bot started in 24/7 instant mode.")
    while True:
        try:
            run_cycle(client, conn)
        except Exception as exc:
            logger.exception("Unexpected error in polling cycle: %s", exc)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
