"""
fno_sniper.py — V5.6 Institutional F&O Sniper & PDF-Verified Quant Impact Engine
--------------------------------------------------------------------------------
Target bot: @DeepXstocknews_bot | Host: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests (+ optional pypdf & google-genai already in requirements.txt)

Zero-Edit Plug-and-Play Production Suite (v5.6 — ZERO edits required to indian_stock_news_bot.py or ipo_analyzer.py):
1. PDF-Verified Quantitative Impact Engine (Fixes blind title-only +30 guesses):
   - Auto-extracts Pages 1-3 of BSE/NSE PDFs (AttachLive -> AttachHis fallback) for Sales Updates, Business Updates,
     Order Wins, Quarterly Results, USFDA, QIP/OFS/Fundraising BEFORE Gemini scores them.
   - Zero-Guess Guard: If a quantitative filing has no verified numbers (%, YoY/QoQ, units, Rs Cr) in PDF or text,
     caps score to 0 and suppresses misleading instant alerts.
   - Demerged Entity Clarity: Detects CV vs PV (Tata Motors Commercial 544569 vs Passenger), ITC Hotels, Siemens Energy, etc.
   - Contra / Trap Post-Guard: Prevents positive alerts when PAT/margin/sales declined YoY or on discounted QIP/OFS dilution.
2. 6-Pool Dynamic Multi-Angle F&O Watchlist (Auto-Refreshes Every 35 Min During Market Hours — Top 25 Liquid F&O):
   - Pool A: Live Intraday F&O Movers | Pool B: 24h News & Sector Catalysts (+8 pts confluence bonus)
   - Pool C: Multi-Day Bottom/Oversold Reversal (CE) | Pool D: Multi-Day Overbought/Exhaustion (PE)
   - Pool E: Minervini VCP / 20D-High Breakout | Pool F: O'Neil Relative Strength (RS) Divergence vs Nifty
3. Practical Calibrated 9-Engine Sniper + Top-6 Candidate Fallback + DTE-Aware 3-Pass Strike Selector:
   - Score threshold calibrated to 72/100 (practical daily hit-rate without sacrificing institutional quality).
   - Never aborts at #1 candidate; checks top 6 qualifying setups across ITM/ATM, Liquid Slight OTM, and Month-Start OTM.
4. Exact 100% Audited main.py & ipo_analyzer.py Hook Contracts:
   - Verified signatures for analyze_batch(client, batch), should_send_instant_to_user(sub, a, item),
     broadcast_to_subscribers(conn, subs, text, ...), IPOAnalyzer.handle_callback(cb_data, chat_id, msg_id, send, edit),
     run_sector_wave_radar_scan (preserves manual /sectors), and on_breaking_news (supports both 1-10 and 0-100 scales).
5. 12:00 PM Admin-Only Zero-Sniper Diagnostic DM + Sat/Sun 10:00 AM Conditional Results Calendar + 365-Day Shubh Header
   + Dual BSE/NSE Express F&O Results (~12-20s) + 5-Layer Symbol Resolver + 3+1 Limit + Admin 1-Tap Shock Shield.
"""

from __future__ import annotations

import csv
import html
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

try:
    from pypdf import PdfReader  # type: ignore
except Exception:
    PdfReader = None  # type: ignore

logger = logging.getLogger("fno_sniper")
IST = timezone(timedelta(hours=5, minutes=30))

# ---------------------------------------------------------------------------
# Constants & Risk Parameters (v5.6 — Audited & Practically Calibrated)
# ---------------------------------------------------------------------------
BRAIN_FILE = os.getenv("FNO_BRAIN_FILE", "fno_brain.json")
STATE_FILE = os.getenv("FNO_STATE_FILE", "fno_state.json")
ESTIMATES_FILE = os.getenv("FNO_ESTIMATES_FILE", "earnings_estimates.json")

TOTAL_CAPITAL_INR = 25000.0
BASE_DEPLOY_MIN = 10000.0
BASE_DEPLOY_MAX = 15000.0
MAX_STOCK_LOT_COST = 22000.0
MINERVINI_BRAKE_CAP = 9500.0
HERO_ZERO_BUDGET_MIN = 1500.0
HERO_ZERO_BUDGET_MAX = 2500.0
MAX_ACTIVE_TRADES = 2
MAX_PER_SECTOR = 1
MAX_PUBLIC_ALERTS_PER_DAY = 3
MAX_PUBLIC_ALERTS_WITH_HERO_ZERO = 4
MAX_WATCHLIST_ALERTS_PER_DAY = 2
MAX_OVERNIGHT_WATCHLIST_830AM = 2
OVERNIGHT_IMPACT_MIN = 85
WATCHLIST_EXPIRY_MINUTES = 45
ALERT_COOLDOWN_SECONDS = 1800
SCORE_THRESHOLD = 72
MAX_ORGANIC_SL_PCT = 0.35
STRUCTURE_TIME_STOP_MINUTES = 65
HARD_EXIT_HHMM = (15, 7)
BTST_MIN_DTE_DAYS = 7
GAP_CHASE_LIMIT_PCT = 3.5
MAX_SPREAD_INR = 1.00
NIFTY_SHOCK_PCT_THRESHOLD = 1.20
SHOCK_ALERT_COOLDOWN_SEC = 900
SHOCK_APPROVAL_EXPIRY_SEC = 300
RESULT_LOCK_SECONDS = 12 * 3600
WATCHLIST_REFRESH_SEC = 2100
VIX_52W_LOW = 8.72
VIX_52W_HIGH = 28.91

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational market setup based on quantitative price/OI data — "
    "NOT SEBI-registered investment advice. Manage your own risk and consult a SEBI-registered advisor."
)

SEBI_DISCLAIMER_HTML = (
    "⚠️ <i>Disclaimer: Educational market setup based on quantitative price/OI data — "
    "NOT SEBI-registered investment advice. Hamesha Limit Order aur strict SL use karein.</i>"
)

MORNING_SHUBH_HEADER_HTML = (
    "🙏 <b>श्री गणेशाय नमः • जय माँ रिद्धि-सिद्धि • शुभ-लाभ</b> 🙏\n"
    "🔱 <i>जय शिव-शक्ति • उमापति महादेव • जय माँ उमिया</i>\n"
    "✨ <i>जय श्री राधे-कृष्ण • जय बजरंगबली • जय माँ सरस्वती • ॐ श्रीं लक्ष्मी-कुबेराय नमः</i>\n"
    "🕉️ <i>ॐ सर्वदेवी-देवेभ्यः, नवग्रहेभ्यः, दिव्यशक्तिभ्यः, गुरुभ्यः, मातृ-पितृभ्यः, पूर्वज-पितृभ्यः, स्वजनेभ्यः, सर्वजीव-पशुपक्षि-चराचरेभ्यश्च नमः।</i>\n"
    "🌸 <i>अस्माकं मंगलकार्यं निर्विघ्नं, सुखमयं, नित्यं सफलं भवतु॥</i>\n"
    "━━━━━━━━━━━━━━━━━━\n"
)

_SME_ONLY_KEYWORDS = (
    "nse emerge", "bse sme", "sme platform", "sme ipo", "sme board",
    "emerge platform", "sme exchange", "sme segment", "microcap sme",
)

_BLOAT_NOISE_KEYWORDS = (
    "intimation of board meeting", "prior intimation", "board meeting to be held",
    "meeting of board of directors will be held", "reschedule of board meeting",
    "rescheduling of board meeting", "postponement of board meeting",
    "notice of board meeting", "board meeting intimation",
    "closure of trading window", "trading window",
    "schedule of analyst", "analyst / institutional investor", "investor meet",
    "institutional investor meet", "conference call invite", "earnings call invite",
    "audio recording of", "transcript of earnings", "transcript of conference call",
    "investor presentation", "newspaper publication", "publication of financial results",
    "newspaper advertisement", "regulation 74(5)", "reg. 74(5)", "reg 74(5)",
    "regulation 39(3)", "reg. 39(3)", "loss of share certificate", "duplicate share certificate",
    "reconciliation of share capital", "regulation 76", "postal ballot",
    "scrutinizer report", "scrutinizer's report", "voting results",
    "compliance certificate", "statement of deviation", "credit rating reaffirmed",
    "reaffirmation of credit rating", "esop allotment", "allotment of equity shares under esop",
)

_QUANT_PDF_KEYWORDS = (
    "sales", "business update", "operational update", "quarterly update", "monthly",
    "production", "dispatch", "dispatches", "volumes", "press release",
    "order", "contract", "loa", "award", "epc", "financial results", "unaudited",
    "audited", "usfda", "qip", "preferential", "ofs", "offer for sale", "buyback",
    "fund raising", "demerger", "aum", "deposits", "advances",
)

_CONTRA_NEGATIVE_PATTERNS = (
    "yoy decline", "yoy drop", "yoy fall", "sales fell", "sales declined", "sales dropped",
    "profit fell", "pat fell", "net profit declined", "net profit dropped", "net loss",
    "margin contracted", "ebitda margin fell", "discounted qip", "offer for sale",
    "promoter stake sale", "promoter sold", "pledge created",
)

_EARNINGS_PREVIEW_KEYWORDS = (
    "q1 preview", "q2 preview", "q3 preview", "q4 preview", "results preview",
    "earnings preview", "q1 estimates", "q2 estimates", "q3 estimates", "q4 estimates",
    "expected to report", "seen rising", "seen falling", "brokerage estimates",
    "street expects", "analysts expect", "earnings expectations", "results expectations",
    "ahead of q1", "ahead of q2", "ahead of q3", "ahead of q4", "poll of analysts",
)

_ACTUAL_RESULT_KEYWORDS = (
    "financial results", "unaudited financial", "audited financial",
    "quarterly results", "q1 results", "q2 results", "q3 results", "q4 results",
    "q1fy", "q2fy", "q3fy", "q4fy", "standalone and consolidated financial",
    "consolidated financial results", "standalone financial results",
    "statement of unaudited", "statement of audited", "limited review report",
    "outcome of board meeting", "net profit jumps", "net profit rises",
    "net profit falls", "net profit drops", "posts net profit", "reports net profit",
)

_MACRO_INDEX_KEYWORDS = (
    "us fed", "federal reserve", "fomc", "powell", "rbi", "repo rate", "tariff",
    "trump", "dow jones", "nasdaq", "s&p 500", "wall street", "gift nifty",
    "crude oil", "brent", "gdp", "inflation", "cpi", "ceasefire", "war",
    "stimulus", "fii", "sensex", "nifty", "bank nifty", "budget", "gst",
)

_SECTOR_KEYWORD_TO_FNO: Dict[str, Tuple[str, ...]] = {
    "defence": ("HAL", "BEL", "MAZDOCK", "BDL"),
    "defense": ("HAL", "BEL", "MAZDOCK", "BDL"),
    "bank": ("SBIN", "HDFCBANK", "ICICIBANK", "AXISBANK", "BANKBARODA"),
    "rbi": ("SBIN", "HDFCBANK", "ICICIBANK", "BAJFINANCE"),
    "pharma": ("SUNPHARMA", "CIPLA", "DRREDDY", "LUPIN", "DIVISLAB"),
    "usfda": ("SUNPHARMA", "CIPLA", "DRREDDY", "LUPIN", "AUROPHARMA"),
    "it": ("TCS", "INFY", "HCLTECH", "WIPRO", "PERSISTENT"),
    "software": ("TCS", "INFY", "HCLTECH", "PERSISTENT", "LTIM"),
    "metal": ("TATASTEEL", "HINDALCO", "JSWSTEEL", "VEDL", "NATIONALUM"),
    "steel": ("TATASTEEL", "JSWSTEEL", "SAIL"),
    "auto": ("TATAMOTORS", "M&M", "MARUTI", "BAJAJ-AUTO", "EICHERMOT"),
    "power": ("NTPC", "POWERGRID", "TATAPOWER", "TORNTPOWER", "CGPOWER"),
    "oil": ("ONGC", "BPCL", "IOC", "RELIANCE"),
    "crude": ("ONGC", "BPCL", "INDIGO", "ASIANPAINT"),
    "realty": ("DLF", "GODREJPROP", "OBEROIRLTY", "PRESTIGE"),
    "cement": ("ULTRACEMCO", "GRASIM", "AMBUJACEM", "SHREECEM"),
    "rail": ("IRFC", "IRCTC", "RVNL", "TITAGARH"),
    "telecom": ("BHARTIARTL",),
    "fmcg": ("ITC", "HINDUNILVR", "NESTLEIND", "TATACONSUM"),
}

_FNO_NAME_ALIASES: Dict[str, str] = {
    "state bank of india": "SBIN",
    "tata consultancy services": "TCS",
    "hindustan unilever": "HINDUNILVR",
    "hindustan aeronautics": "HAL",
    "bharat electronics": "BEL",
    "bharat heavy electricals": "BHEL",
    "larsen toubro": "LT",
    "larsen and toubro": "LT",
    "mahindra mahindra": "M&M",
    "mahindra and mahindra": "M&M",
    "oil natural gas": "ONGC",
    "oil and natural gas": "ONGC",
    "steel authority of india": "SAIL",
    "bharat petroleum": "BPCL",
    "hindustan petroleum": "HINDPETRO",
    "indian oil": "IOC",
    "power grid": "POWERGRID",
    "power finance": "PFC",
    "rural electrification": "RECLTD",
    "rec": "RECLTD",
    "indian railway finance": "IRFC",
    "indian railway catering": "IRCTC",
    "mahanagar gas": "MGL",
    "indraprastha gas": "IGL",
    "gujarat gas": "GUJGASLTD",
    "dr reddys laboratories": "DRREDDY",
    "dr reddy laboratories": "DRREDDY",
    "sun pharmaceutical": "SUNPHARMA",
    "divis laboratories": "DIVISLAB",
    "divi laboratories": "DIVISLAB",
    "aurobindo pharma": "AUROPHARMA",
    "zydus lifesciences": "ZYDUSLIFE",
    "glenmark pharmaceuticals": "GLENMARK",
    "interglobe aviation": "INDIGO",
    "bajaj finance": "BAJFINANCE",
    "bajaj finserv": "BAJAJFINSV",
    "bajaj auto": "BAJAJ-AUTO",
    "jio financial": "JIOFIN",
    "shriram finance": "SHRIRAMFIN",
    "hdfc bank": "HDFCBANK",
    "icici bank": "ICICIBANK",
    "axis bank": "AXISBANK",
    "kotak mahindra bank": "KOTAKBANK",
    "indusind bank": "INDUSINDBK",
    "bank of baroda": "BANKBARODA",
    "punjab national bank": "PNB",
    "canara bank": "CANBK",
    "federal bank": "FEDERALBNK",
    "idfc first bank": "IDFCFIRSTB",
    "bharti airtel": "BHARTIARTL",
    "reliance industries": "RELIANCE",
    "tata motors": "TATAMOTORS",
    "tata motors commercial": "TMLCV",
    "tata motors passenger": "TMPV",
    "tata steel": "TATASTEEL",
    "tata power": "TATAPOWER",
    "tata consumer": "TATACONSUM",
    "hcl technologies": "HCLTECH",
    "tech mahindra": "TECHM",
    "ltimindtree": "LTIM",
    "persistent systems": "PERSISTENT",
    "maruti suzuki": "MARUTI",
    "eicher motors": "EICHERMOT",
    "hero motocorp": "HEROMOTOCO",
    "ultratech cement": "ULTRACEMCO",
    "grasim industries": "GRASIM",
    "adani ports": "ADANIPORTS",
    "adani enterprises": "ADANIENT",
    "adani green": "ADANIGREEN",
    "adani energy": "ADANIENSOL",
    "patanjali foods": "PATANJALI",
    "cupid": "CUPID",
    "dixon technologies": "DIXON",
    "polycab": "POLYCAB",
    "asian paints": "ASIANPAINT",
    "nestle": "NESTLEIND",
    "hindalco": "HINDALCO",
    "jsw steel": "JSWSTEEL",
    "vedanta": "VEDL",
    "coal india": "COALINDIA",
    "national aluminium": "NATIONALUM",
    "mazagon dock": "MAZDOCK",
    "bharat dynamics": "BDL",
    "cochin shipyard": "COCHINSHIP",
    "titagarh rail": "TITAGARH",
    "rail vikas nigam": "RVNL",
    "pb fintech": "POLICYBZR",
    "one 97 communications": "PAYTM",
    "eternal": "ETERNAL",
    "zomato": "ETERNAL",
    "fsn e commerce": "NYKAA",
    "info edge": "NAUKRI",
    "pidilite": "PIDILITIND",
    "godrej properties": "GODREJPROP",
    "oberoi realty": "OBEROIRLTY",
    "prestige estates": "PRESTIGE",
    "shree cement": "SHREECEM",
    "ambuja cements": "AMBUJACEM",
    "acc": "ACC",
    "cholamandalam investment": "CHOLAFIN",
    "muthoot finance": "MUTHOOTFIN",
    "lic housing": "LICHSGFIN",
    "life insurance corporation": "LICI",
    "sbi life": "SBILIFE",
    "hdfc life": "HDFCLIFE",
    "icici lombard": "ICICIGI",
    "icici prudential": "ICICIPRULI",
    "max healthcare": "MAXHEALTH",
    "apollo hospitals": "APOLLOHOSP",
    "fortis healthcare": "FORTIS",
    "cg power": "CGPOWER",
    "abb": "ABB",
    "siemens": "SIEMENS",
    "cummins": "CUMMINSIND",
    "torrent power": "TORNTPOWER",
    "torrent pharmaceuticals": "TORNTPHARM",
    "kalyan jewellers": "KALYANKJIL",
    "varun beverages": "VBL",
    "trent": "TRENT",
    "titan": "TITAN",
    "dlf": "DLF",
    "itc": "ITC",
    "infosys": "INFY",
    "wipro": "WIPRO",
    "cipla": "CIPLA",
    "lupin": "LUPIN",
    "biocon": "BIOCON",
    "ntpc": "NTPC",
}

_CORP_STOPWORDS = frozenset({
    "limited", "ltd", "india", "indian", "industries", "industry", "enterprises",
    "enterprise", "corporation", "corp", "company", "co", "holdings", "holding",
    "the", "of", "and", "private", "pvt", "public", "services", "service",
    "solutions", "systems", "technologies", "technology", "group", "global",
})

SECTOR_MAP: Dict[str, str] = {
    "NIFTY": "INDEX", "BANKNIFTY": "BANKING", "SENSEX": "INDEX",
    "HDFCBANK": "BANKING", "ICICIBANK": "BANKING", "SBIN": "BANKING",
    "AXISBANK": "BANKING", "KOTAKBANK": "BANKING", "INDUSINDBK": "BANKING",
    "BANKBARODA": "BANKING", "PNB": "BANKING", "CANBK": "BANKING",
    "FEDERALBNK": "BANKING", "IDFCFIRSTB": "BANKING",
    "BAJFINANCE": "NBFC", "BAJAJFINSV": "NBFC", "JIOFIN": "NBFC",
    "SHRIRAMFIN": "NBFC", "IRFC": "NBFC", "PFC": "NBFC", "RECLTD": "NBFC",
    "CHOLAFIN": "NBFC", "MUTHOOTFIN": "NBFC", "LICHSGFIN": "NBFC",
    "RELIANCE": "ENERGY", "ONGC": "ENERGY", "BPCL": "ENERGY", "NTPC": "ENERGY",
    "POWERGRID": "ENERGY", "MGL": "ENERGY", "IGL": "ENERGY", "IOC": "ENERGY",
    "TCS": "IT", "INFY": "IT", "HCLTECH": "IT", "WIPRO": "IT", "TECHM": "IT",
    "PERSISTENT": "IT", "LTIM": "IT",
    "SUNPHARMA": "PHARMA", "CIPLA": "PHARMA", "DRREDDY": "PHARMA", "DIVISLAB": "PHARMA",
    "LUPIN": "PHARMA", "AUROPHARMA": "PHARMA", "ZYDUSLIFE": "PHARMA", "GLENMARK": "PHARMA",
    "TATAMOTORS": "AUTO", "TMLCV": "AUTO", "TMPV": "AUTO", "M&M": "AUTO", "MARUTI": "AUTO",
    "BAJAJ-AUTO": "AUTO", "EICHERMOT": "AUTO", "HEROMOTOCO": "AUTO",
    "TATASTEEL": "METALS", "HINDALCO": "METALS", "JSWSTEEL": "METALS", "VEDL": "METALS",
    "COALINDIA": "METALS", "SAIL": "METALS", "NATIONALUM": "METALS",
    "LT": "INFRA", "DLF": "REALTY", "GODREJPROP": "REALTY", "HAL": "DEFENCE",
    "BEL": "DEFENCE", "MAZDOCK": "DEFENCE", "BDL": "DEFENCE", "BHEL": "INFRA",
    "INDIGO": "AVIATION", "DIXON": "CONSUMER_DURABLES", "TRENT": "RETAIL",
    "TITAN": "CONSUMER_DURABLES", "POLYCAB": "INFRA", "BHARTIARTL": "TELECOM",
    "ITC": "FMCG", "HINDUNILVR": "FMCG", "PATANJALI": "FMCG", "NESTLEIND": "FMCG",
    "ULTRACEMCO": "CEMENT", "GRASIM": "CEMENT", "ADANIPORTS": "INFRA", "ADANIENT": "INFRA",
}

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
    "PATANJALI": 300, "CUPID": 1000, "MGL": 400, "IGL": 1375,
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


def _norm_company_name(raw: str) -> str:
    s = re.sub(r"[^a-z0-9\s]", " ", (raw or "").lower())
    s = re.sub(r"\s+", " ", s).strip()
    tokens = [t for t in s.split() if t not in ("limited", "ltd", "pvt", "private", "the")]
    return " ".join(tokens)


def _core_tokens(raw: str) -> set[str]:
    s = re.sub(r"[^a-z0-9\s]", " ", (raw or "").lower())
    return {t for t in s.split() if len(t) >= 2 and t not in _CORP_STOPWORDS}


def _detect_demerged_entity_tag(title: str, pdf_text: str) -> str:
    """Identifies exact demerged entity/division from PDF header & BSE scrip code."""
    blob = f"{title} {pdf_text[:1400]}".lower()
    if "tata motors" in blob or "544569" in blob:
        has_cv = any(k in blob for k in ("commercial vehicle", "cv sales", "mhcv", "ilcv", "scv", "tml commercial", "544569"))
        has_pv = any(k in blob for k in ("passenger vehicle", "pv sales", "ev sales", "tata motors passenger", "jlr", "jaguar land rover"))
        if has_cv and not has_pv:
            return "[ENTITY: Tata Motors Commercial Vehicles (CV — Demerged Entity)]"
        if has_pv and not has_cv:
            return "[ENTITY: Tata Motors Passenger Vehicles (PV / EV / JLR)]"
        if has_cv and has_pv:
            return "[ENTITY: Tata Motors (Both CV & PV Segments — Check Segment Split)]"
    if "itc hotels" in blob:
        return "[ENTITY: ITC Hotels Ltd (Demerged Hospitality Entity)]"
    if "siemens energy" in blob:
        return "[ENTITY: Siemens Energy India Ltd (Demerged Energy Entity)]"
    if "raymond lifestyle" in blob:
        return "[ENTITY: Raymond Lifestyle Ltd (Demerged Apparel Entity)]"
    return ""


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------
@dataclass
class ActiveTrade:
    trade_id: str
    symbol: str
    sector: str
    engine: str
    option_type: str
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
    trail_stage: int = 0
    peak_premium: float = 0.0
    status: str = "OPEN"
    close_reason: str = ""
    pnl_inr: float = 0.0
    pnl_pct: float = 0.0
    hold_mode: str = "INTRADAY"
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
    option_type: str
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
    option_type: str
    last_close: float
    expected_spot_low: float
    expected_spot_high: float
    expected_strike: float
    impact_score: int
    catalyst: str
    created_date: str
    created_ts: float


# ---------------------------------------------------------------------------
# Self-Learning F&O Brain (Admin-Only, 4:10 PM IST)
# ---------------------------------------------------------------------------
class FnOBrain:
    DEFAULT_BRAIN = {
        "weights": {
            "S6_BEAR": 0, "PDC_BREAKDOWN": 0, "S13_BULL": 0,
            "SWEEP_SIDEWAYS": 0, "NEWS_FASTTRACK": 0,
            "EXPIRY_GAMMA": 0, "EXPIRY_HERO_ZERO": 0,
            "BOTTOM_REVERSAL_CE": 0, "TOP_REVERSAL_PE": 0,
            "VCP_BREAKOUT": 0, "RS_DIVERGENCE": 0,
        },
        "stats": {},
        "failure_tags": {
            "THETA_BURN": 0, "IV_CRUSH": 0, "NIFTY_OPPOSITE": 0,
            "GAP_TRAP": 0, "FAKE_BREAKOUT": 0, "STRUCTURE_BREAK": 0,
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
        if (trade.option_type == "CE" and nifty_trend == "BEAR") or (trade.option_type == "PE" and nifty_trend == "BULL"):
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
            st = self.data["stats"].setdefault(trade.engine, {"trades": 0, "wins": 0, "losses": 0, "net_pnl": 0.0})
            st["trades"] += 1
            st["wins" if is_win else "losses"] += 1
            st["net_pnl"] = round(st["net_pnl"] + trade.pnl_inr, 2)
            self.data["history"].append({
                "date": datetime.now(IST).strftime("%Y-%m-%d"),
                "symbol": trade.symbol, "engine": trade.engine,
                "option": f"{int(trade.strike)}{trade.option_type}",
                "entry": trade.entry_premium, "exit": trade.current_premium,
                "pnl_inr": round(trade.pnl_inr, 2), "pnl_pct": round(trade.pnl_pct, 2),
                "tag": tag, "reason": trade.close_reason, "hold_mode": trade.hold_mode,
            })
            self.data["history"] = self.data["history"][-250:]
        self.save()
        return tag

    def run_daily_410pm_learning(self) -> str:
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
                new_w = min(10, old_w + 2) if (wr >= 68.0 and net_pnl > 0) else (
                    max(-10, old_w - 2) if (wr < 52.0 or net_pnl < -3000) else old_w
                )
                if new_w != old_w:
                    self.data["weights"][engine] = new_w
                    adjustments.append(f"• `{engine}`: {old_w:+d} → {new_w:+d} pts (WR {wr:.1f}%, N={n})")
            today_trades = [h for h in self.data["history"] if h.get("date") == today_str]
            self.data["last_review_date"] = today_str
        self.save()

        total_t = len(today_trades)
        wins = sum(1 for t in today_trades if t["pnl_inr"] > 0)
        net_day = sum(t["pnl_inr"] for t in today_trades)
        brake_txt = f"🔴 ACTIVE (Half-Size ≤₹{MINERVINI_BRAKE_CAP:,.0f})" if self.is_minervini_brake_active() else "🟢 OFF (Normal ₹10k–₹22k)"
        lines = [
            f"🧠 *F&O AI BRAIN v5.6 — ADMIN DAILY AUDIT ({today_str}, 4:10 PM IST)*",
            f"• Today's Closed Trades: *{total_t}* | Wins: *{wins}* | Net Est. P&L: *₹{net_day:+,.0f}*",
            f"• Minervini Risk Brake: {brake_txt}",
        ]
        if today_trades:
            lines.append("\n*Today's Trade Tags:*")
            for t in today_trades:
                emoji = "✅" if t["pnl_inr"] > 0 else "❌"
                lines.append(f"{emoji} `{t['symbol']} {t['option']}` ({t['engine']}) → {t['pnl_pct']:+.1f}% (₹{t['pnl_inr']:+,.0f}) | Tag: `{t['tag']}`")
        else:
            lines.append("• No closed F&O trades today (BTST/Positional trades, if any, carry overnight).")
        lines.append("\n*Weight Adjustments Applied (Capped ±10, N≥15):*" if adjustments else "\n• Weight Adjustments: None (guardrail locked until N ≥ 15/engine).")
        lines.extend(adjustments)
        top_fails = sorted(((k, v) for k, v in self.data["failure_tags"].items() if v > 0), key=lambda x: x[1], reverse=True)[:3]
        if top_fails:
            lines.append(f"• Cumulative Top Failure Tags: `{', '.join(f'{k}: {v}' for k, v in top_fails)}`")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Dual-Source NSE v3 + Official Lot CSV + Ban CSV + 5-Layer F&O Name Resolver
# ---------------------------------------------------------------------------
class NSEFastClient:
    BASE_URL = "https://www.nseindia.com"
    LOT_CSV_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
    BAN_CSV_URL = "https://nsearchives.nseindia.com/content/fo/fo_secban.csv"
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
        self._ban_list: set[str] = set()
        self._ban_csv_ts: float = 0.0
        self._expiry_cache: Dict[str, Tuple[List[str], float]] = {}
        self._lot_defaults: Dict[str, int] = dict(DEFAULT_LOT_SIZES)
        if lot_sizes:
            self._lot_defaults.update(lot_sizes)
        self._fno_symbols_cache: set[str] = set(self._lot_defaults.keys()) | set(SECTOR_MAP.keys()) | set(_FNO_NAME_ALIASES.values())
        self._name_to_symbol: Dict[str, str] = {}
        self._token_index: List[Tuple[set[str], str]] = []
        self.last_oc_error: str = ""
        for alias_name, sym in _FNO_NAME_ALIASES.items():
            self._register_company_name(alias_name, sym)

    def _register_company_name(self, raw_name: str, symbol: str) -> None:
        sym = symbol.upper().strip()
        if not sym or sym in ("NIFTY", "BANKNIFTY", "SENSEX", "FINNIFTY", "MIDCPNIFTY", "SECURITIES IN F&O"):
            return
        norm = _norm_company_name(raw_name)
        if norm and len(norm) >= 3:
            self._name_to_symbol[norm] = sym
            toks = _core_tokens(norm)
            if toks:
                self._token_index.append((toks, sym))

    def resolve_fno_symbol(self, title: str, summary: str = "", company_hint: str = "") -> str:
        t = (title or "").strip()
        s = (summary or "").strip()
        comp_raw = (company_hint or t.split(":")[0].split(" - ")[0]).strip()

        for m in re.finditer(r"\(([A-Z0-9&\-]{2,18})\)", t):
            cand = m.group(1).upper().strip()
            if self.is_fno_enabled(cand):
                return cand

        head_clean = re.sub(r"[^A-Z0-9&\-]", "", comp_raw.upper())
        if head_clean and len(head_clean) >= 2 and self.is_fno_enabled(head_clean):
            return head_clean

        norm_comp = _norm_company_name(comp_raw)
        if norm_comp:
            if norm_comp in self._name_to_symbol:
                return self._name_to_symbol[norm_comp]

            best_sym = ""
            best_len = 0
            for known_name, sym in self._name_to_symbol.items():
                if len(known_name) < 5:
                    continue
                if norm_comp.startswith(known_name) or known_name.startswith(norm_comp):
                    if len(known_name) > best_len:
                        best_len = len(known_name)
                        best_sym = sym
            if best_sym:
                return best_sym

            comp_toks = _core_tokens(norm_comp)
            if comp_toks:
                best_tok_sym = ""
                best_tok_score = 0
                for known_toks, sym in self._token_index:
                    if not known_toks:
                        continue
                    inter = comp_toks & known_toks
                    min_len = min(len(comp_toks), len(known_toks))
                    if min_len >= 2 and len(inter) == min_len:
                        if len(inter) > best_tok_score:
                            best_tok_score = len(inter)
                            best_tok_sym = sym
                    elif len(known_toks) == 1 and len(comp_toks) == 1 and inter:
                        tok = next(iter(inter))
                        if len(tok) >= 5:
                            best_tok_sym = sym
                            best_tok_score = 2
                if best_tok_sym:
                    return best_tok_sym

        blob_u = f" {t} {s} ".upper()
        for sym in self._fno_symbols_cache:
            if len(sym) >= 3 and sym not in ("NIFTY", "BANKNIFTY", "SENSEX", "FINNIFTY", "MIDCPNIFTY"):
                if re.search(rf"\b{re.escape(sym)}\b", blob_u):
                    return sym
        return ""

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
        self, path: str, timeout: float = 4.5,
        referer: str = "https://www.nseindia.com/", for_option_chain: bool = False,
    ) -> Optional[Any]:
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
                comp_name = row[0].strip()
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
                    if comp_name:
                        self._register_company_name(comp_name, sym)
                    synced += 1
            if synced > 20:
                self._lot_csv_ts = now
                logger.info("Synced %d official NSE F&O lot sizes + legal names", synced)
            return synced
        except Exception as exc:
            logger.debug("NSE lot CSV sync error: %s", exc)
            return 0

    def sync_nse_ban_list(self, force: bool = False) -> set[str]:
        now = time.time()
        if not force and (now - self._ban_csv_ts) < 14400:
            return self._ban_list
        try:
            r = requests.get(
                self.BAN_CSV_URL,
                headers={"User-Agent": self.HEADERS["User-Agent"], "Accept": "text/csv,*/*"},
                timeout=6.0,
            )
            if r.status_code == 200 and r.text:
                banned: set[str] = set()
                for line in r.text.splitlines():
                    parts = [p.strip().upper() for p in line.split(",") if p.strip()]
                    if len(parts) >= 2 and parts[0].isdigit():
                        banned.add(parts[1])
                self._ban_list = banned
                self._ban_csv_ts = now
        except Exception as exc:
            logger.debug("NSE F&O ban CSV sync error: %s", exc)
        return self._ban_list

    def is_in_ban(self, symbol: str) -> bool:
        if time.time() - self._ban_csv_ts >= 14400:
            self.sync_nse_ban_list()
        return symbol.upper().strip() in self._ban_list

    def refresh_fno_universe(self) -> set[str]:
        self.sync_official_nse_lot_sizes()
        data = self._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
        if isinstance(data, dict) and "data" in data:
            for row in data["data"]:
                sym = str(row.get("symbol", "")).upper().strip()
                if not sym or sym == "SECURITIES IN F&O":
                    continue
                self._fno_symbols_cache.add(sym)
                meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
                cname = str(meta.get("companyName") or row.get("companyName") or "").strip()
                if cname:
                    self._register_company_name(cname, sym)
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
        if isinstance(data, dict) and isinstance(data.get("stocks"), list):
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

    def get_today_fno_board_results(self) -> List[Tuple[str, str]]:
        self.refresh_fno_universe()
        data = self._get_json(
            "/api/corporate-board-meetings?index=equities",
            timeout=6.0,
            referer="https://www.nseindia.com/companies-listing/corporate-filings-board-meetings",
        )
        if not isinstance(data, list):
            return []
        today_ist = datetime.now(IST).date()
        hits: List[Tuple[str, str]] = []
        seen = set()
        for row in data:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("bm_symbol") or row.get("symbol") or "").upper().strip()
            if not sym or sym in seen or not self.is_fno_enabled(sym):
                continue
            purpose = str(row.get("bm_purpose") or row.get("purpose") or "").strip()
            desc = str(row.get("bm_desc") or "").strip()
            blob = f"{purpose} {desc}".lower()
            if "result" not in blob and "financial" not in blob:
                continue
            dt_raw = str(row.get("bm_date") or row.get("date") or "").strip()
            parsed_d = None
            for fmt in ("%d-%b-%Y", "%d %b %Y", "%Y-%m-%d", "%d/%m/%Y"):
                try:
                    parsed_d = datetime.strptime(dt_raw, fmt).date()
                    break
                except Exception:
                    continue
            if parsed_d == today_ist:
                seen.add(sym)
                hits.append((sym, purpose[:70] or "Financial Results"))
        return hits

    def get_yahoo_1w_runup(self, symbol: str) -> Optional[Dict[str, float]]:
        sym = symbol.upper().strip()
        y_sym = YAHOO_INDEX_MAP.get(sym, f"{sym}.NS")
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(y_sym)}?interval=1d&range=1mo"
        try:
            r = requests.get(url, headers={"User-Agent": self.HEADERS["User-Agent"]}, timeout=5.0)
            if r.status_code != 200:
                return None
            res = (r.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return None
            q = (res.get("indicators", {}).get("quote") or [{}])[0]
            closes = [float(c) for c in (q.get("close") or []) if c is not None and c > 0]
            highs = [float(h) for h in (q.get("high") or []) if h is not None and h > 0]
            lows = [float(l) for l in (q.get("low") or []) if l is not None and l > 0]
            if len(closes) < 2:
                return None
            last_c = closes[-1]
            ref_5d = closes[-6] if len(closes) >= 6 else closes[0]
            runup_1w = round(((last_c - ref_5d) / ref_5d) * 100.0, 2) if ref_5d > 0 else 0.0
            hi_20d = max(highs[-20:]) if highs else last_c
            lo_20d = min(lows[-20:]) if lows else last_c
            dd_20d = round(((last_c - hi_20d) / hi_20d) * 100.0, 2) if hi_20d > 0 else 0.0
            up_20d = round(((last_c - lo_20d) / lo_20d) * 100.0, 2) if lo_20d > 0 else 0.0
            return {
                "last_close": round(last_c, 2),
                "runup_1w_pct": runup_1w,
                "high_20d": round(hi_20d, 2),
                "low_20d": round(lo_20d, 2),
                "dd_from_20d_high": dd_20d,
                "rally_from_20d_low": up_20d,
            }
        except Exception:
            return None

    @staticmethod
    def _detect_5m_candle_pattern(bars: List[Tuple[float, float, float, float, float]], vwap: float) -> str:
        if len(bars) < 3:
            return "NONE"
        o1, _, _, c1, _ = bars[-2]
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
            valid_bars = [
                (float(o), float(h), float(l), float(c), float(v or 0.0))
                for o, h, l, c, v in zip(
                    q.get("open") or [], q.get("high") or [], q.get("low") or [],
                    q.get("close") or [], q.get("volume") or [],
                )
                if o is not None and h is not None and l is not None and c is not None
            ]
            ltp = float(meta.get("regularMarketPrice") or (valid_bars[-1][3] if valid_bars else 0.0))
            if ltp <= 0:
                return None
            pdc = float(meta.get("chartPreviousClose") or meta.get("previousClose") or ltp)
            op = float(meta.get("regularMarketOpen") or (valid_bars[0][0] if valid_bars else ltp))
            hi = float(meta.get("regularMarketDayHigh") or (max(b[1] for b in valid_bars) if valid_bars else ltp))
            lo = float(meta.get("regularMarketDayLow") or (min(b[2] for b in valid_bars) if valid_bars else ltp))

            tp_v_sum = sum(((h + l + c) / 3.0) * v for _, h, l, c, v in valid_bars if v > 0)
            v_sum = sum(v for _, _, _, _, v in valid_bars if v > 0)
            vwap = (tp_v_sum / v_sum) if v_sum > 0 else (
                (sum((h + l + c) / 3.0 for _, h, l, c, _ in valid_bars) / len(valid_bars)) if valid_bars else (hi + lo + ltp) / 3.0
            )
            trs = [
                max(valid_bars[i][1] - valid_bars[i][2], abs(valid_bars[i][1] - valid_bars[i - 1][3]), abs(valid_bars[i][2] - valid_bars[i - 1][3]))
                for i in range(1, len(valid_bars))
            ]
            recent_trs = trs[-14:]
            atr_5m = (sum(recent_trs) / len(recent_trs)) if recent_trs else max(ltp * 0.0035, (hi - lo) * 0.15)
            recent_6 = valid_bars[-6:] if valid_bars else []
            vol_bars = [b[4] for b in valid_bars if b[4] > 0]
            vol_ratio = 1.0
            if len(vol_bars) >= 4:
                avg_v = sum(vol_bars[:-1]) / max(1, len(vol_bars) - 1)
                if avg_v > 0:
                    vol_ratio = round(vol_bars[-1] / avg_v, 2)
            return {
                "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                "vwap": round(vwap, 2),
                "pct_change": round(((ltp - pdc) / pdc * 100.0) if pdc else 0.0, 2),
                "gap_pct": round(((op - pdc) / pdc * 100.0) if pdc else 0.0, 2),
                "vol_ratio": vol_ratio,
                "atr_5m": round(max(atr_5m, ltp * 0.0015), 2),
                "swing_low_5m": round(min((b[2] for b in recent_6), default=lo), 2),
                "swing_high_5m": round(max((b[1] for b in recent_6), default=hi), 2),
                "candle_pattern": self._detect_5m_candle_pattern(valid_bars, vwap),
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
        if isinstance(data, dict) and "data" in data:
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
        regime = "BULL" if nifty_chg >= 0.40 else ("BEAR" if nifty_chg <= -0.40 else "SIDEWAYS")
        return float(vix), regime, float(nifty_chg)

    def get_equity_quote(self, symbol: str, include_5m_vol: bool = True) -> Optional[Dict[str, Any]]:
        sym = symbol.upper().strip()
        nse_q: Optional[Dict[str, Any]] = None
        if sym in ("NIFTY", "BANKNIFTY"):
            data = self._get_json("/api/allIndices", timeout=3.5)
            target = "NIFTY 50" if sym == "NIFTY" else "NIFTY BANK"
            if isinstance(data, dict) and "data" in data:
                for row in data["data"]:
                    if str(row.get("index", "")).upper() == target:
                        ltp = float(row.get("last", 0) or 0)
                        if ltp > 0:
                            pdc = float(row.get("previousClose", ltp) or ltp)
                            op = float(row.get("open", ltp) or ltp)
                            hi = float(row.get("high", ltp) or ltp)
                            lo = float(row.get("low", ltp) or ltp)
                            nse_q = {
                                "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                                "vwap": (hi + lo + ltp) / 3.0,
                                "pct_change": ((ltp - pdc) / pdc * 100.0) if pdc else 0.0,
                                "gap_pct": ((op - pdc) / pdc * 100.0) if pdc else 0.0,
                                "vol_ratio": 1.0,
                                "atr_5m": round(max(ltp * 0.0025, (hi - lo) * 0.14), 2),
                                "swing_low_5m": lo, "swing_high_5m": hi,
                                "candle_pattern": "NONE", "source": "NSE_LIVE",
                            }
                        break
        elif sym != "SENSEX":
            data = self._get_json(f"/api/quote-equity?symbol={quote_plus(sym)}", timeout=3.5)
            if isinstance(data, dict) and "priceInfo" in data:
                pi = data["priceInfo"]
                hl = pi.get("intraDayHighLow") or {}
                ltp = float(pi.get("lastPrice", 0) or 0)
                if ltp > 0:
                    pdc = float(pi.get("previousClose", ltp) or ltp)
                    op = float(pi.get("open", ltp) or ltp)
                    hi = float(hl.get("max", ltp) or ltp)
                    lo = float(hl.get("min", ltp) or ltp)
                    nse_q = {
                        "ltp": ltp, "pdc": pdc, "open": op, "high": hi, "low": lo,
                        "vwap": float(pi.get("vwap", 0) or 0) or ((hi + lo + ltp) / 3.0),
                        "pct_change": float(pi.get("pChange", 0) or 0),
                        "gap_pct": ((op - pdc) / pdc * 100.0) if pdc else 0.0,
                        "vol_ratio": 1.0,
                        "atr_5m": round(max(ltp * 0.0035, (hi - lo) * 0.15), 2),
                        "swing_low_5m": lo, "swing_high_5m": hi,
                        "candle_pattern": "NONE", "source": "NSE_LIVE",
                    }
        if include_5m_vol or nse_q is None:
            yq = self.get_yahoo_intraday_5m(sym)
            if nse_q and yq:
                for k in ("vol_ratio", "atr_5m", "swing_low_5m", "swing_high_5m", "candle_pattern"):
                    nse_q[k] = yq[k]
                if sym in ("NIFTY", "BANKNIFTY") and yq.get("vwap", 0) > 0:
                    nse_q["vwap"] = yq["vwap"]
                return nse_q
            if yq:
                return yq
        return nse_q

    def get_option_expiries(self, symbol: str) -> List[str]:
        sym = symbol.upper().strip()
        cached = self._expiry_cache.get(sym)
        if cached and (time.time() - cached[1]) < 21600:
            return cached[0]
        data = self._get_json(
            f"/api/option-chain-contract-info?symbol={quote_plus(sym)}",
            timeout=5.0, referer="https://www.nseindia.com/option-chain", for_option_chain=True,
        )
        exps = (data or {}).get("expiryDates") if isinstance(data, dict) else []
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
        data = self._get_json(
            f"/api/option-chain-v3?type={oc_type}&symbol={quote_plus(sym)}&expiry={quote_plus(target_exp)}",
            timeout=5.5, referer="https://www.nseindia.com/option-chain", for_option_chain=True,
        )
        if not isinstance(data, dict) or "records" not in data:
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
                    leg.setdefault("bidprice", leg.get("buyPrice1", 0) or 0)
                    leg.setdefault("askPrice", leg.get("sellPrice1", 0) or 0)
        return data


# ---------------------------------------------------------------------------
# Main Institutional F&O Sniper v5.6 + PDF-Verified Quant Impact Engine
# ---------------------------------------------------------------------------
class FnOSniper:
    def __init__(
        self,
        nse_session: Optional[requests.Session] = None,
        broadcast_fn: Optional[Callable[[str], None]] = None,
        admin_notify_fn: Optional[Callable[[str], None]] = None,
        lot_sizes: Optional[Dict[str, int]] = None,
    ):
        global _ACTIVE_SNIPER_INSTANCE
        self.nse = NSEFastClient(lot_sizes=lot_sizes)
        if nse_session is not None:
            self.nse.session = nse_session
        self.broadcast_fn = broadcast_fn or (lambda msg: logger.info("[FNO PUBLIC]\n%s", msg))
        self.admin_notify_fn = admin_notify_fn or (lambda msg: logger.info("[FNO ADMIN]\n%s", msg))
        self.brain = FnOBrain()
        self.lock = threading.Lock()
        self._dedup_lock = threading.Lock()

        self.active_trades: Dict[str, ActiveTrade] = {}
        self.pending_watchlist: Dict[str, PendingWatchItem] = {}
        self.overnight_watchlist: Dict[str, OvernightWatchItem] = {}
        self.pending_shock_approvals: Dict[str, Dict[str, Any]] = {}
        self.last_alert_ts: Dict[str, float] = {}
        self.sent_bulk_deals_keys: set[str] = set()
        self.alerts_sent_today: int = 0
        self.hero_zero_sent_today: bool = False
        self.watchlist_alerts_today: int = 0
        self.daily_date_str: str = datetime.now(IST).strftime("%Y-%m-%d")
        self.nifty_regime: str = "SIDEWAYS"
        self.nifty_chg_pct: float = 0.0
        self.india_vix: float = 13.5
        self.iv_rank_pct: float = 25.0
        self.premarket_watchlist: List[str] = []
        self._watchlist_pool_tags: Dict[str, List[str]] = {}
        self._news_catalyst_syms: Dict[str, Dict[str, Any]] = {}
        self._multiday_metrics: Dict[str, Dict[str, float]] = {}
        self._multiday_sync_slot: str = ""
        self._last_wl_refresh_ts: float = 0.0
        self._last_strike_reject: str = ""
        self._diag_sent_date: str = ""
        self._scan_diag: Dict[str, Any] = {
            "scans": 0, "stocks_checked": 0, "engine_hits": 0,
            "score_pass": 0, "top_reject": "None yet", "best_score_seen": 0,
            "best_sym_seen": "", "pool_counts": {},
        }

        self._morning_header_sent_date: str = ""
        self._830am_done_date: str = ""
        self._845am_done_date: str = ""
        self._weekend_cal_done_date: str = ""
        self._sector_wave_sent_date: str = ""
        self._processed_results: Dict[str, float] = {}
        self._earnings_estimates: Dict[str, Dict[str, Any]] = self._load_estimates()
        self._last_result_context: Dict[str, Dict[str, Any]] = {}
        self._hooks_attached: bool = False

        self._load_state()
        _ACTIVE_SNIPER_INSTANCE = self
        self._attach_main_bot_hooks()
        self._start_startup_sync_and_morning_daemon()

    # ------------------------------------------------------------------
    # Startup Sync + Daily Daemon (8:30 AM, 8:45 AM, Sat/Sun 10:00 AM, 12:00 PM Diag)
    # ------------------------------------------------------------------
    def _start_startup_sync_and_morning_daemon(self) -> None:
        def _runner() -> None:
            try:
                self.nse.refresh_fno_universe()
                self.nse.sync_nse_ban_list()
                self._refresh_multiday_metrics_cache(slot_tag="STARTUP")
                self._attach_main_bot_hooks()
            except Exception as exc:
                logger.debug("Startup F&O sync error: %s", exc)

            while True:
                try:
                    now = datetime.now(IST)
                    today_s = now.strftime("%Y-%m-%d")
                    hhmm = (now.hour, now.minute)
                    is_open = self._is_market_open_day(now)

                    if is_open:
                        if (8, 30) <= hhmm <= (8, 42) and self._830am_done_date != today_s:
                            self._830am_done_date = today_s
                            self.run_830am_overnight_watchlist()
                        if (8, 45) <= hhmm <= (8, 58) and self._845am_done_date != today_s:
                            self._845am_done_date = today_s
                            self.run_845am_fno_results_calendar(silent_if_empty=False)
                        if (12, 0) <= hhmm <= (12, 12) and self._diag_sent_date != today_s:
                            self._diag_sent_date = today_s
                            self._refresh_multiday_metrics_cache(slot_tag="NOON")
                            if self.alerts_sent_today == 0:
                                self._send_12pm_admin_diagnostic()
                    else:
                        if (9, 48) <= hhmm <= (10, 5) and self._morning_header_sent_date != today_s:
                            should_send_hol = False
                            with self.lock:
                                if self._morning_header_sent_date != today_s:
                                    self._morning_header_sent_date = today_s
                                    should_send_hol = True
                            if should_send_hol:
                                self._save_state()
                                self._broadcast_html_with_markup(
                                    MORNING_SHUBH_HEADER_HTML
                                    + "🗓️ <i>Aaj market holiday hai — DeepX Radar 24x7 corporate results aur major news track kar raha hai.</i>"
                                )
                        if (10, 0) <= hhmm <= (10, 15) and self._weekend_cal_done_date != today_s:
                            self._weekend_cal_done_date = today_s
                            self.run_845am_fno_results_calendar(silent_if_empty=True)
                except Exception as exc:
                    logger.debug("Morning daemon error: %s", exc)
                time.sleep(30)

        threading.Thread(target=_runner, name="fno-morning-daemon", daemon=True).start()

    @staticmethod
    def _is_market_open_day(now: Optional[datetime] = None) -> bool:
        dt = now or datetime.now(IST)
        if dt.weekday() >= 5:
            return False
        main_mod = sys.modules.get("__main__")
        if main_mod is not None and hasattr(main_mod, "NSE_HOLIDAYS"):
            try:
                if dt.strftime("%Y-%m-%d") in getattr(main_mod, "NSE_HOLIDAYS"):
                    return False
            except Exception:
                pass
        return True

    def _is_overnight_capture_window(self, now: Optional[datetime] = None) -> bool:
        dt = now or datetime.now(IST)
        if not self._is_market_open_day(dt):
            return True
        hhmm = (dt.hour, dt.minute)
        return hhmm >= (15, 30) or hhmm < (8, 30)

    # ------------------------------------------------------------------
    # Silent Street-Estimates Learner
    # ------------------------------------------------------------------
    def _load_estimates(self) -> Dict[str, Dict[str, Any]]:
        if os.path.exists(ESTIMATES_FILE):
            try:
                with open(ESTIMATES_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
        return {}

    def _save_estimates(self) -> None:
        try:
            cutoff = time.time() - (21 * 86400)
            cleaned = {k: v for k, v in self._earnings_estimates.items() if float(v.get("ts", 0)) >= cutoff}
            self._earnings_estimates = cleaned
            tmp = ESTIMATES_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(cleaned, f, indent=2, ensure_ascii=False)
            os.replace(tmp, ESTIMATES_FILE)
        except Exception as exc:
            logger.debug("Save estimates error: %s", exc)

    def _extract_fno_symbol_from_item(self, item: Any) -> str:
        title = str(item.get("title", "")) if isinstance(item, dict) else ""
        summary = str(item.get("summary", "")) if isinstance(item, dict) else ""
        comp = str(item.get("company", "")) if isinstance(item, dict) else ""
        return self.nse.resolve_fno_symbol(title, summary, comp)

    def _capture_silent_street_estimate(self, symbol: str, title: str, summary: str, source: str) -> None:
        sym = symbol.upper().strip()
        if not sym:
            return
        snippet = f"{title}. {summary}".strip()[:420]
        self._earnings_estimates[sym] = {
            "symbol": sym, "snippet": snippet, "source": source[:60],
            "date": datetime.now(IST).strftime("%Y-%m-%d"), "ts": time.time(),
        }
        self._save_estimates()

    # ------------------------------------------------------------------
    # Dual BSE Stream Fetcher (General + Dedicated strCat=Result Top-25)
    # ------------------------------------------------------------------
    def _fetch_bse_dual_stream(self, orig_bse_fetch: Callable[[], List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
        merged: List[Dict[str, Any]] = []
        seen_ids: set[str] = set()

        def _add_item(it: Dict[str, Any]) -> None:
            uid = str(it.get("id") or it.get("link") or it.get("title") or "").strip()
            if uid and uid not in seen_ids:
                seen_ids.add(uid)
                merged.append(it)

        try:
            for it in (orig_bse_fetch() or []):
                if isinstance(it, dict):
                    _add_item(it)
        except Exception as exc:
            logger.debug("Orig BSE fetch error: %s", exc)

        try:
            today_str = datetime.now(IST).strftime("%Y%m%d")
            res_url = (
                f"https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w?"
                f"pageno=1&strCat=Result&strPrevDate={today_str}&strScrip=&strSearch=P"
                f"&strToDate={today_str}&strType=C&subcategory=-1"
            )
            hdrs = {
                "User-Agent": NSEFastClient.HEADERS["User-Agent"],
                "Accept": "application/json, text/plain, */*",
                "Referer": "https://www.bseindia.com/",
                "Origin": "https://www.bseindia.com",
            }
            r = requests.get(res_url, headers=hdrs, timeout=8.0)
            if r.status_code == 200:
                rows = (r.json() or {}).get("Table", [])
                for row in rows[:25]:
                    if not isinstance(row, dict):
                        continue
                    comp = str(row.get("SLONGNAME") or "Unknown").strip()
                    subj = str(row.get("NEWSSUB") or row.get("HEADLINE") or "").strip()
                    if not subj:
                        continue
                    att = str(row.get("ATTACHMENTNAME") or "").strip()
                    link = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else "https://www.bseindia.com/"
                    dt_str = str(row.get("NEWS_DT") or "")
                    pub_ep = 0.0
                    try:
                        if "T" in dt_str:
                            dt_obj = datetime.fromisoformat(dt_str.split(".")[0]).replace(tzinfo=IST)
                            pub_ep = dt_obj.timestamp()
                    except Exception:
                        pub_ep = 0.0
                    if pub_ep <= 0:
                        pub_ep = time.time()
                    nid = str(row.get("NEWSID") or f"{comp}_{subj[:30]}")
                    _add_item({
                        "id": f"bse_res_{nid}",
                        "title": f"{comp}: {subj}",
                        "company": comp,
                        "link": link,
                        "attachment": att,
                        "summary": str(row.get("MORE") or subj)[:320],
                        "source": "BSE Direct (Results)",
                        "published_epoch": pub_ep,
                        "raw_cat": "Result",
                        "is_bse_result_feed": True,
                    })
        except Exception as exc:
            logger.debug("BSE Dedicated Results stream error: %s", exc)
        return merged

    # ------------------------------------------------------------------
    # Zero-Edit Main-Bot Monkey-Patch Hooks (100% Audited Exact Signatures)
    # ------------------------------------------------------------------
    def _attach_main_bot_hooks(self) -> None:
        if self._hooks_attached:
            return
        main_mod = sys.modules.get("__main__")
        if main_mod is None or not hasattr(main_mod, "should_analyze"):
            return

        sniper_ref = self

        # 1. Dual BSE Stream Hook
        if hasattr(main_mod, "fetch_bse_direct_json_announcements"):
            orig_bse = main_mod.fetch_bse_direct_json_announcements

            def _wrapped_bse_fetch() -> List[Dict[str, Any]]:
                return sniper_ref._fetch_bse_dual_stream(orig_bse)

            main_mod.fetch_bse_direct_json_announcements = _wrapped_bse_fetch

        # 2. Bloat Kill-Switch + Silent Preview Catcher + Dual BSE/NSE F&O Express Fast-Lane
        orig_should_analyze = main_mod.should_analyze

        def _wrapped_should_analyze(item: Any) -> bool:
            try:
                title = str(item.get("title", "")) if isinstance(item, dict) else ""
                summary = str(item.get("summary", "")) if isinstance(item, dict) else ""
                source = str(item.get("source", "")) if isinstance(item, dict) else ""
                link = str(item.get("link", "")) if isinstance(item, dict) else ""
                blob = f"{title} {summary}".lower()
                is_bse_res_feed = bool(isinstance(item, dict) and item.get("is_bse_result_feed"))
                fno_sym = sniper_ref._extract_fno_symbol_from_item(item)

                if any(k in blob for k in _SME_ONLY_KEYWORDS):
                    return False

                is_actual_result = is_bse_res_feed or any(k in blob for k in _ACTUAL_RESULT_KEYWORDS)
                if not is_actual_result and any(k in blob for k in _BLOAT_NOISE_KEYWORDS):
                    return False

                if any(k in blob for k in _EARNINGS_PREVIEW_KEYWORDS) and not is_actual_result:
                    if fno_sym:
                        sniper_ref._capture_silent_street_estimate(fno_sym, title, summary, source)
                    return False

                is_official_exch = any(x in source.lower() for x in ("nse", "bse")) or (
                    "bseindia.com" in link.lower() or "nseindia.com" in link.lower()
                )
                if is_actual_result and fno_sym and (is_official_exch or is_bse_res_feed):
                    if sniper_ref._dispatch_fno_result_fastlane(fno_sym, item):
                        return False
            except Exception as exc:
                logger.debug("should_analyze hook error: %s", exc)
            return orig_should_analyze(item)

        main_mod.should_analyze = _wrapped_should_analyze

        # 3. Analyze Batch Hook — Exact signature analyze_batch(client, batch)
        #    Implements: PDF-Verified Quant Extraction + Demerged Entity Tag + Zero-Guess Guard + Contra Trap Filter
        if hasattr(main_mod, "analyze_batch"):
            orig_analyze_batch = main_mod.analyze_batch

            def _wrapped_analyze_batch(client: Any, batch: List[Dict[str, Any]]) -> List[Any]:
                # Pre-enrich quantitative filings with actual PDF Pages 1-3 + Demerged Entity tag
                for it in (batch or []):
                    if not isinstance(it, dict):
                        continue
                    try:
                        t_l = f"{it.get('title', '')} {it.get('summary', '')}".lower()
                        link = str(it.get("link") or "")
                        needs_quant = any(k in t_l for k in _QUANT_PDF_KEYWORDS)
                        it["_needs_quant_verify"] = needs_quant
                        if needs_quant and ".pdf" in link.lower():
                            pdf_txt = sniper_ref._fast_extract_result_pdf(link, str(it.get("attachment") or ""), max_pages=3)
                            if pdf_txt:
                                it["_has_pdf_data"] = True
                                it["_pdf_excerpt"] = pdf_txt[:1500]
                                ent_tag = _detect_demerged_entity_tag(str(it.get("title", "")), pdf_txt)
                                clean_exc = re.sub(r"\s+", " ", pdf_txt)[:1200]
                                it["summary"] = (
                                    f"{it.get('summary', '')[:260]} {ent_tag} "
                                    f"[PDF_VERIFIED_NUMBERS — SCORE STRICTLY FROM THESE ACTUAL YoY/QoQ/Rs FIGURES, NEVER GUESS]: {clean_exc}"
                                ).strip()
                    except Exception as exc:
                        logger.debug("PDF pre-enrich error: %s", exc)

                results = orig_analyze_batch(client, batch)
                filtered: List[Any] = []
                for res in (results or []):
                    try:
                        idx = int(getattr(res, "item_index", -1))
                        src_item = batch[idx] if (0 <= idx < len(batch)) else {}
                        mcap = str(getattr(res, "market_cap", "") or "").strip()
                        cat = str(getattr(res, "category", "") or "").strip()
                        hl = str(getattr(res, "headline_title", "") or "")
                        summ = str(getattr(res, "summary_hinglish", "") or "")
                        title_l = f"{hl} {summ}".lower()
                        ticker = str(getattr(res, "ticker_or_code", "") or "").upper().strip()
                        score = int(getattr(res, "impact_score", 0) or 0)

                        # Micro / SME Kill-Switch (matches exact NewsAnalysis Literal "Micro / SME")
                        if mcap in ("Micro / SME", "Micro Cap", "SME") or any(k in title_l for k in _SME_ONLY_KEYWORDS):
                            continue
                        if cat == "Results / Turnaround" and mcap not in ("Large Cap", "Mid Cap") and not sniper_ref.nse.is_fno_enabled(ticker):
                            continue

                        # Zero-Guess Guard: if a Sales/Business/Results filing had NO verified numbers anywhere, never guess +30/+50
                        if src_item.get("_needs_quant_verify") and not src_item.get("_has_pdf_data"):
                            combined_num_check = f"{src_item.get('title', '')} {src_item.get('summary', '')} {summ}"
                            has_real_num = bool(re.search(r"(\d+(?:\.\d+)?\s*%|\b(?:rs\.?|₹|inr)\s*[\d,]+|\b\d[\d,]*\s*(?:crore|cr|lakh|units|vehicles|mw|gw)\b)", combined_num_check, re.I))
                            if not has_real_num and 0 < abs(score) < 75:
                                res.impact_score = 0
                                score = 0

                        # Contra / "Good News, Ulta Asar" Guard
                        if score > 15 and any(p in title_l for p in _CONTRA_NEGATIVE_PATTERNS):
                            res.impact_score = -max(35, min(60, abs(score)))
                            score = res.impact_score

                        if abs(score) >= 75:
                            sniper_ref.on_active_trade_news_shock(
                                symbol=ticker, headline=hl or str(getattr(res, "company_name", "")),
                                impact_score=score, is_macro=any(k in title_l for k in _MACRO_INDEX_KEYWORDS),
                            )
                        if sniper_ref._is_overnight_capture_window() and abs(score) >= OVERNIGHT_IMPACT_MIN and ticker:
                            sniper_ref._capture_overnight_catalyst(
                                symbol=ticker, impact_score=score, catalyst=(hl or summ)[:95],
                            )
                        filtered.append(res)
                    except Exception:
                        filtered.append(res)
                return filtered

            main_mod.analyze_batch = _wrapped_analyze_batch

        # 4. Instant Send Gate — Exact signature should_send_instant_to_user(sub, a, item)
        if hasattr(main_mod, "should_send_instant_to_user"):
            orig_instant = main_mod.should_send_instant_to_user

            def _wrapped_instant(sub: Any, a: Any, item: Any) -> bool:
                try:
                    mcap = str(getattr(a, "market_cap", "") or "").strip()
                    sc = abs(int(getattr(a, "impact_score", 0) or 0))
                    if mcap in ("Micro / SME", "Micro Cap", "SME"):
                        return False
                    # Block zero-number / weak noise pings (<35) from spamming instant alerts
                    if sc < 35:
                        return False
                except Exception:
                    pass
                return orig_instant(sub, a, item)

            main_mod.should_send_instant_to_user = _wrapped_instant

        # 5. Bulk Deals Deduplication Guard
        if hasattr(main_mod, "fetch_nse_bulk_deals_raw"):
            orig_bulk = main_mod.fetch_nse_bulk_deals_raw

            def _wrapped_bulk(*args: Any, **kwargs: Any) -> List[Dict[str, Any]]:
                sniper_ref._reset_if_new_day()
                rows = orig_bulk(*args, **kwargs)
                fresh: List[Dict[str, Any]] = []
                for row in (rows or []):
                    try:
                        sym = str(row.get("symbol") or row.get("SYMBOL") or "").upper().strip()
                        client_n = str(row.get("clientName") or row.get("CLIENT_NAME") or "").upper().strip()[:40]
                        side = str(row.get("buySell") or row.get("BUY_SELL") or "").upper().strip()
                        qty = str(row.get("quantity") or row.get("QTY") or "").strip()
                        dedup_key = f"{sniper_ref.daily_date_str}|{sym}|{client_n}|{side}|{qty}"
                        if dedup_key in sniper_ref.sent_bulk_deals_keys:
                            continue
                        sniper_ref.sent_bulk_deals_keys.add(dedup_key)
                        fresh.append(row)
                    except Exception:
                        fresh.append(row)
                if fresh:
                    sniper_ref._save_state()
                return fresh

            main_mod.fetch_nse_bulk_deals_raw = _wrapped_bulk

        # 6. 365-Day First-Broadcast Shubh Header Hook — Exact signature broadcast_to_subscribers(conn, subs, text, ...)
        if hasattr(main_mod, "broadcast_to_subscribers"):
            orig_broadcast = main_mod.broadcast_to_subscribers

            def _wrapped_broadcast_to_subscribers(conn: Any, subs: Any, text: str, *args: Any, **kwargs: Any) -> Any:
                try:
                    now = datetime.now(IST)
                    today_s = now.strftime("%Y-%m-%d")
                    should_prepend = False
                    if now.hour >= 9 and subs:
                        with sniper_ref.lock:
                            if sniper_ref._morning_header_sent_date != today_s:
                                sniper_ref._morning_header_sent_date = today_s
                                should_prepend = True
                        if should_prepend:
                            sniper_ref._save_state()
                            if MORNING_SHUBH_HEADER_HTML[:20] not in (text or ""):
                                text = MORNING_SHUBH_HEADER_HTML + (text or "")
                except Exception:
                    pass
                return orig_broadcast(conn, subs, text, *args, **kwargs)

            main_mod.broadcast_to_subscribers = _wrapped_broadcast_to_subscribers

        # 7. Major-Move-Only Sector Wave Hook (Max 1/Day auto-push; manual /sectors always allowed)
        if hasattr(main_mod, "run_sector_wave_radar_scan"):
            orig_sector_scan = main_mod.run_sector_wave_radar_scan

            def _wrapped_sector_wave_scan(*args: Any, **kwargs: Any) -> Any:
                if kwargs.get("force_report_chat_id"):
                    return orig_sector_scan(*args, **kwargs)
                try:
                    today_s = datetime.now(IST).strftime("%Y-%m-%d")
                    if sniper_ref._sector_wave_sent_date == today_s:
                        return []
                    data = sniper_ref.nse._get_json("/api/allIndices", timeout=4.0)
                    major_found = False
                    if isinstance(data, dict) and isinstance(data.get("data"), list):
                        for row in data["data"]:
                            idx_name = str(row.get("index", "")).upper()
                            if not idx_name.startswith("NIFTY "):
                                continue
                            if idx_name in ("NIFTY 50", "NIFTY 100", "NIFTY 200", "NIFTY 500", "NIFTY NEXT 50"):
                                continue
                            pct = abs(float(row.get("percentChange") or 0.0))
                            adv = int(row.get("advances") or 0)
                            dec = int(row.get("declines") or 0)
                            tot = adv + dec
                            dom = (max(adv, dec) / tot) if tot >= 5 else 0.0
                            if pct >= 2.25 and dom >= 0.58:
                                major_found = True
                                break
                    if not major_found:
                        return []
                    res = orig_sector_scan(*args, **kwargs)
                    if res:
                        sniper_ref._sector_wave_sent_date = today_s
                        sniper_ref._save_state()
                    return res
                except Exception as exc:
                    logger.debug("Sector wave filter error: %s", exc)
                    return []

            main_mod.run_sector_wave_radar_scan = _wrapped_sector_wave_scan

        # 8. Callback Hook — Exact signature IPOAnalyzer.handle_callback(self, callback_data, chat_id, message_id, send_msg_fn, edit_msg_fn)
        ipo_cls = getattr(main_mod, "IPOAnalyzer", None)
        if ipo_cls is not None and hasattr(ipo_cls, "handle_callback"):
            orig_cb = ipo_cls.handle_callback

            def _wrapped_ipo_cb(
                self_ipo: Any, callback_data: str, chat_id: Any, message_id: Any,
                send_msg_fn: Any, edit_msg_fn: Any,
            ) -> bool:
                cb_s = str(callback_data or "")
                if cb_s.startswith("fno_shock:") or cb_s.startswith("fno_res_setup:"):
                    sniper_ref.handle_callback(chat_id, cb_s)
                    return True
                return orig_cb(self_ipo, callback_data, chat_id, message_id, send_msg_fn, edit_msg_fn)

            ipo_cls.handle_callback = _wrapped_ipo_cb

        self._hooks_attached = True
        logger.info("F&O Sniper v5.6 hooks attached (100%% audited main.py/ipo_analyzer.py contracts + PDF Quant Engine).")

    # ------------------------------------------------------------------
    # Safe HTML Broadcaster with Inline Buttons & Leak-Free DB Close
    # ------------------------------------------------------------------
    def _broadcast_html_with_markup(self, html_text: str, reply_markup: Optional[Dict[str, Any]] = None) -> None:
        main_mod = sys.modules.get("__main__")
        now = datetime.now(IST)
        today_s = now.strftime("%Y-%m-%d")
        if now.hour >= 9:
            should_prepend = False
            with self.lock:
                if self._morning_header_sent_date != today_s:
                    self._morning_header_sent_date = today_s
                    should_prepend = True
            if should_prepend:
                self._save_state()
                if MORNING_SHUBH_HEADER_HTML[:20] not in html_text:
                    html_text = MORNING_SHUBH_HEADER_HTML + html_text

        if main_mod is not None and hasattr(main_mod, "init_db") and hasattr(main_mod, "send_telegram_text"):
            conn = None
            try:
                db_lock = getattr(main_mod, "DB_LOCK", None)
                if db_lock is not None:
                    with db_lock:
                        conn = main_mod.init_db()
                        rows = conn.execute("SELECT chat_id FROM subscribers").fetchall()
                else:
                    conn = main_mod.init_db()
                    rows = conn.execute("SELECT chat_id FROM subscribers").fetchall()
                for row in rows:
                    cid = str(row["chat_id"] if isinstance(row, dict) or hasattr(row, "keys") else row[0])
                    main_mod.send_telegram_text(cid, html_text, reply_markup=reply_markup)
                return
            except Exception as exc:
                logger.debug("HTML markup broadcast fallback: %s", exc)
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
        self.broadcast_fn(html_text)

    # ------------------------------------------------------------------
    # 8:45 AM / Sat-Sun 10:00 AM Conditional F&O Results Calendar
    # ------------------------------------------------------------------
    def run_845am_fno_results_calendar(self, silent_if_empty: bool = False) -> None:
        hits = self.nse.get_today_fno_board_results()
        if not hits:
            if not silent_if_empty:
                logger.info("No F&O board results scheduled today.")
            return
        today_lbl = datetime.now(IST).strftime("%d %b %Y (%a)")
        lines = [
            f"📅 <b>TODAY'S F&amp;O RESULTS RADAR ({today_lbl})</b>",
            "<i>Aaj in F&amp;O stocks ke quarterly numbers aane wale hain — Dual BSE+NSE Fast-Lane ON hai:</i>\n",
        ]
        for idx, (sym, purpose) in enumerate(hits[:18], 1):
            est = self._earnings_estimates.get(sym)
            est_badge = " 📊 <i>(Street Est. Loaded)</i>" if est else ""
            lines.append(f"{idx}. <b>{html.escape(sym)}</b> — {html.escape(purpose)}{est_badge}")
        lines.append("\n⚡ <i>Result PDF upload hote hi 12–20 sec mein forensic breakdown + 1-tap Live F&amp;O Setup button milega.</i>")
        self._broadcast_html_with_markup("\n".join(lines))

    # ------------------------------------------------------------------
    # Dual BSE + NSE Express F&O Results Fast-Lane (~12–20s)
    # ------------------------------------------------------------------
    def _dispatch_fno_result_fastlane(self, symbol: str, item: Dict[str, Any]) -> bool:
        sym = symbol.upper().strip()
        now_ts = time.time()
        with self._dedup_lock:
            self._processed_results = {k: v for k, v in self._processed_results.items() if now_ts - v < RESULT_LOCK_SECONDS}
            if sym in self._processed_results:
                return True
            self._processed_results[sym] = now_ts

        threading.Thread(
            target=self._process_fno_result_fastlane,
            args=(sym, dict(item)),
            name=f"fno-res-{sym}",
            daemon=True,
        ).start()
        return True

    def _fast_extract_result_pdf(self, link: str, attachment: str = "", max_pages: int = 6) -> str:
        if not link or PdfReader is None:
            return ""
        urls_to_try = [link]
        if "AttachLive/" in link:
            urls_to_try.append(link.replace("AttachLive/", "AttachHis/"))
        elif attachment and "bseindia.com" in link.lower():
            urls_to_try.append(f"https://www.bseindia.com/xml-data/corpfiling/AttachHis/{attachment}")

        hdrs = {
            "User-Agent": NSEFastClient.HEADERS["User-Agent"],
            "Referer": "https://www.bseindia.com/" if "bseindia" in link.lower() else "https://www.nseindia.com/",
        }
        for u in urls_to_try:
            try:
                r = requests.get(u, headers=hdrs, timeout=7.5)
                if r.status_code != 200 or not r.content or b"%PDF" not in r.content[:1024]:
                    continue
                if len(r.content) > 3_000_000:
                    continue
                reader = PdfReader(io.BytesIO(r.content))
                chunks: List[str] = []
                for p_idx in range(min(max_pages, len(reader.pages))):
                    txt = (reader.pages[p_idx].extract_text() or "").strip()
                    if txt:
                        chunks.append(txt[:2600])
                joined = "\n---\n".join(chunks)
                if len(joined) >= 120:
                    return joined[:12000]
            except Exception as exc:
                logger.debug("Result PDF extract error %s: %s", u, exc)
        return ""

    def _run_forensic_result_llm(self, symbol: str, title: str, pdf_text: str, est_snippet: str) -> Optional[Dict[str, Any]]:
        main_mod = sys.modules.get("__main__")
        client = getattr(main_mod, "client", None) if main_mod is not None else None
        if client is None:
            return None
        ent_tag = _detect_demerged_entity_tag(title, pdf_text)
        prompt = (
            f"You are an institutional Indian F&O equity analyst. Analyze this official exchange quarterly result filing for {symbol} {ent_tag}.\n"
            f"Filing Title: {title}\n"
            f"Street Estimate Context (if any): {est_snippet or 'None available'}\n"
            f"Extracted Filing Text:\n{pdf_text[:9500]}\n\n"
            "Return STRICT JSON ONLY with these exact keys:\n"
            "{\n"
            '  "is_actual_numbers": true/false,\n'
            '  "grade": "A+ (BLOCKBUSTER)" | "A (STRONG)" | "B (IN-LINE)" | "C (WEAK)" | "D (MISS)",\n'
            '  "sentiment": "BULLISH" | "BEARISH" | "NEUTRAL",\n'
            '  "revenue_line": "concise YoY & QoQ revenue with exact Rs Cr figures",\n'
            '  "pat_line": "concise YoY & QoQ Net Profit/PAT with exact Rs Cr figures",\n'
            '  "margin_line": "EBITDA/OPM or NIM/GNPA trend in 1 crisp line",\n'
            '  "street_verdict": "Beat / Miss / In-line vs Street (or pure YoY/QoQ verdict if no estimate)",\n'
            '  "hinglish_takeaway": "2 crisp Hinglish institutional sentences on what matters for F&O traders"\n'
            "}\n"
            "If this PDF is ONLY a cover letter / intimation / trading window / no actual profit & revenue numbers, set is_actual_numbers=false."
        )
        try:
            resp = client.models.generate_content(model="gemini-2.5-flash", contents=prompt)
            raw = (getattr(resp, "text", "") or "").strip()
            m = re.search(r"\{.*\}", raw, re.DOTALL)
            if not m:
                return None
            return json.loads(m.group(0))
        except Exception as exc:
            logger.debug("Forensic result LLM error %s: %s", symbol, exc)
            return None

    def _get_sector_peers(self, symbol: str) -> List[str]:
        sec = SECTOR_MAP.get(symbol.upper(), "")
        if not sec or sec == "INDEX":
            return []
        return [s for s, sc in SECTOR_MAP.items() if sc == sec and s != symbol.upper()][:3]

    def _process_fno_result_fastlane(self, symbol: str, item: Dict[str, Any]) -> None:
        try:
            title = str(item.get("title", "")).strip()
            link = str(item.get("link", "")).strip()
            att = str(item.get("attachment", "")).strip()
            source = str(item.get("source", "Exchange")).strip()
            pdf_text = self._fast_extract_result_pdf(link, att)

            if not pdf_text:
                with self._dedup_lock:
                    self._processed_results.pop(symbol, None)
                return

            est_obj = self._earnings_estimates.get(symbol) or {}
            est_snippet = str(est_obj.get("snippet", ""))
            parsed = self._run_forensic_result_llm(symbol, title, pdf_text, est_snippet)
            if not parsed or not parsed.get("is_actual_numbers", False):
                with self._dedup_lock:
                    self._processed_results.pop(symbol, None)
                return

            grade = str(parsed.get("grade", "B (IN-LINE)")).strip()
            sentiment = str(parsed.get("sentiment", "NEUTRAL")).upper().strip()
            rev_l = str(parsed.get("revenue_line", "N/A")).strip()
            pat_l = str(parsed.get("pat_line", "N/A")).strip()
            mgn_l = str(parsed.get("margin_line", "N/A")).strip()
            st_v = str(parsed.get("street_verdict", "N/A")).strip()
            take = str(parsed.get("hinglish_takeaway", "")).strip()

            q = self.nse.get_equity_quote(symbol, include_5m_vol=False)
            ltp_str = f"₹{q['ltp']:,.2f} ({q['pct_change']:+.2f}%)" if q else "N/A"
            peers = self._get_sector_peers(symbol)
            peer_str = ", ".join(peers) if peers else "—"
            icon = "🟢" if sentiment == "BULLISH" else ("🔴" if sentiment == "BEARISH" else "🟡")

            self._last_result_context[symbol] = {
                "grade": grade, "sentiment": sentiment, "title": title, "ts": time.time(),
            }

            msg_html = (
                f"⚡ <b>EXPRESS F&amp;O RESULT FLASH: {html.escape(symbol)}</b> {icon}\n"
                f"🏆 <b>Grade:</b> {html.escape(grade)} | <b>Spot:</b> {html.escape(ltp_str)}\n"
                f"📡 <b>Source:</b> {html.escape(source)}\n\n"
                f"• <b>Revenue:</b> {html.escape(rev_l)}\n"
                f"• <b>Net Profit (PAT):</b> {html.escape(pat_l)}\n"
                f"• <b>Margins / Quality:</b> {html.escape(mgn_l)}\n"
                f"• <b>vs Street:</b> {html.escape(st_v)}\n\n"
                f"🧠 <b>Trader Takeaway:</b> {html.escape(take)}\n"
                f"🔗 <b>Sector Peers to Watch:</b> {html.escape(peer_str)}\n"
                f"📄 <a href=\"{html.escape(link)}\">Official Exchange PDF</a>\n\n"
                f"{SEBI_DISCLAIMER_HTML}"
            )
            markup = {
                "inline_keyboard": [[
                    {"text": f"🎯 Get Live F&O Setup ({symbol})", "callback_data": f"fno_res_setup:{symbol}"}
                ]]
            }
            self._broadcast_html_with_markup(msg_html, reply_markup=markup)

            if self._is_overnight_capture_window() and (grade.startswith("A+") or grade.startswith("D")):
                imp = 92 if sentiment == "BULLISH" else (-92 if sentiment == "BEARISH" else 0)
                if imp != 0:
                    self._capture_overnight_catalyst(symbol, imp, f"Result {grade}: {pat_l[:65]}")
        except Exception as exc:
            logger.debug("Fast-lane result process error %s: %s", symbol, exc)

    def _handle_result_fno_setup_callback(self, chat_id: Any, symbol: str) -> None:
        main_mod = sys.modules.get("__main__")
        send_fn = getattr(main_mod, "send_telegram_text", None) if main_mod is not None else None

        def _reply(html_body: str) -> None:
            if send_fn is not None:
                send_fn(str(chat_id), html_body)
            else:
                self.admin_notify_fn(html_body)

        sym = symbol.upper().strip()
        if self.nse.is_in_ban(sym):
            _reply(f"🚫 <b>{html.escape(sym)}</b> abhi <b>NSE F&amp;O BAN</b> mein hai — fresh option entry avoid karein.")
            return
        ctx = self._last_result_context.get(sym) or {}
        sentiment = str(ctx.get("sentiment", "NEUTRAL")).upper()
        q = self.nse.get_equity_quote(sym, include_5m_vol=True)
        if not q:
            _reply(f"⚠️ <b>{html.escape(sym)}</b> ka live quote fetch nahi ho paya. Thodi der baad retry karein.")
            return
        opt_type = "CE" if sentiment == "BULLISH" else ("PE" if sentiment == "BEARISH" else ("CE" if q["pct_change"] >= 0 else "PE"))
        oc = self.nse.get_option_chain(sym)
        if not oc:
            _reply(f"⚠️ <b>{html.escape(sym)}</b> ka live NSE Option Chain abhi unavailable hai (Spot: ₹{q['ltp']:,.2f}).")
            return
        strike_info = self._select_strike_and_levels(sym, opt_type, q, oc, "NEWS_FASTTRACK", score_hint=85)
        if not strike_info:
            rej = self._last_strike_reject or "Budget/Liquidity filter"
            _reply(
                f"⚠️ <b>{html.escape(sym)} ({opt_type})</b> — Spot ₹{q['ltp']:,.2f} ({q['pct_change']:+.2f}%)\n"
                f"• Live strike filter match nahi hua: <i>{html.escape(rej)}</i>"
            )
            return
        lv = self._compute_setup_levels(opt_type, q, strike_info, "NEWS_FASTTRACK")
        cost = strike_info["entry"] * strike_info["lot_size"] * strike_info["lots"]
        _reply(
            f"🎯 <b>LIVE RESULT F&amp;O SETUP — {html.escape(sym)}</b>\n"
            f"• <b>Contract:</b> <code>{html.escape(sym)} {int(strike_info['strike'])}{opt_type} ({html.escape(strike_info['expiry'])})</code>\n"
            f"• <b>Strike Tier:</b> {html.escape(strike_info.get('tier', 'ATM/ITM'))} | <b>DTE:</b> {strike_info.get('dte_days', 0)}d\n"
            f"• <b>Spot:</b> ₹{q['ltp']:,.2f} (VWAP ₹{q['vwap']:,.2f} | {q['pct_change']:+.2f}%)\n"
            f"• <b>Entry Limit:</b> ₹{strike_info['entry']:.2f} × {strike_info['lot_size']} qty = <b>₹{cost:,.0f}</b>\n"
            f"• <b>SL:</b> ₹{lv['sl']:.2f} | <b>TP1:</b> ₹{lv['tp1']:.2f} | <b>TP2:</b> ₹{lv['tp2']:.2f}\n"
            f"• <b>OI Wall:</b> {int(strike_info['oi_wall'])} | <b>Delta:</b> {strike_info['delta']:.2f}\n\n"
            f"{SEBI_DISCLAIMER_HTML}"
        )

    # ------------------------------------------------------------------
    # 6-Pool Dynamic Multi-Angle Watchlist + Pool B News/Sector Catalyst
    # ------------------------------------------------------------------
    def _load_recent_news_catalyst_fno(self) -> Dict[str, Dict[str, Any]]:
        catalysts: Dict[str, Dict[str, Any]] = {}
        main_mod = sys.modules.get("__main__")
        if main_mod is None or not hasattr(main_mod, "init_db"):
            return catalysts
        conn = None
        try:
            db_lock = getattr(main_mod, "DB_LOCK", None)
            sql = (
                "SELECT company_name, ticker, score, headline_title, category "
                "FROM digest_queue WHERE abs(score) >= 50 "
                "ORDER BY id DESC LIMIT 60"
            )
            if db_lock is not None:
                with db_lock:
                    conn = main_mod.init_db()
                    rows = conn.execute(sql).fetchall()
            else:
                conn = main_mod.init_db()
                rows = conn.execute(sql).fetchall()

            for r in rows:
                tkr = str(r["ticker"] if hasattr(r, "keys") else r[1] or "").upper().strip()
                comp = str(r["company_name"] if hasattr(r, "keys") else r[0] or "").strip()
                sc = int(r["score"] if hasattr(r, "keys") else r[2] or 0)
                hl = str(r["headline_title"] if hasattr(r, "keys") else r[3] or "").strip()
                cat = str(r["category"] if hasattr(r, "keys") else r[4] or "").strip()
                bias = "CE" if sc > 0 else "PE"

                sym = tkr if self.nse.is_fno_enabled(tkr) else self.nse.resolve_fno_symbol(hl, comp, comp)
                if sym and sym not in ("NIFTY", "BANKNIFTY") and not self.nse.is_in_ban(sym):
                    prev = catalysts.get(sym)
                    if not prev or abs(sc) > abs(prev["score"]):
                        catalysts[sym] = {"score": sc, "bias": bias, "reason": f"News ({sc:+d}): {hl[:48]}"}

                blob = f"{hl} {cat}".lower()
                for kw, leaders in _SECTOR_KEYWORD_TO_FNO.items():
                    if re.search(rf"\b{re.escape(kw)}\b", blob):
                        for lsym in leaders[:2]:
                            if lsym not in catalysts and self.nse.is_fno_enabled(lsym) and not self.nse.is_in_ban(lsym):
                                catalysts[lsym] = {"score": sc, "bias": bias, "reason": f"Sector({kw.upper()} {sc:+d})"}
        except Exception as exc:
            logger.debug("Pool B digest_queue catalyst load error: %s", exc)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        self._news_catalyst_syms = catalysts
        return catalysts

    def _refresh_multiday_metrics_cache(self, slot_tag: str = "MORNING") -> None:
        today_slot = f"{datetime.now(IST).strftime('%Y-%m-%d')}_{slot_tag}"
        if self._multiday_sync_slot == today_slot and len(self._multiday_metrics) >= 15:
            return
        try:
            data = self.nse._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
            rows = data.get("data", []) if isinstance(data, dict) else []
            scored_30d: List[Tuple[float, str, float]] = []
            for r in rows:
                sym = str(r.get("symbol", "")).upper().strip()
                if not sym or sym == "SECURITIES IN F&O" or self.nse.is_in_ban(sym):
                    continue
                p30 = float(r.get("perChange30d") or 0.0)
                p1d = float(r.get("pChange") or 0.0)
                scored_30d.append((p30, sym, p1d))

            oversold = [s for _, s, _ in sorted(scored_30d, key=lambda x: x[0])[:10]]
            overbought = [s for _, s, _ in sorted(scored_30d, key=lambda x: x[0], reverse=True)[:10]]
            movers = [s for _, s, _ in sorted(scored_30d, key=lambda x: abs(x[2]), reverse=True)[:10]]
            targets = list(dict.fromkeys(oversold + overbought + movers))[:28]

            new_cache: Dict[str, Dict[str, float]] = dict(self._multiday_metrics)
            p30_map = {s: p30 for p30, s, _ in scored_30d}
            for sym in targets:
                m = self.nse.get_yahoo_1w_runup(sym)
                if m:
                    m["per30d"] = round(p30_map.get(sym, 0.0), 2)
                    new_cache[sym] = m
            self._multiday_metrics = new_cache
            self._multiday_sync_slot = today_slot
        except Exception as exc:
            logger.debug("Multiday metrics cache refresh error: %s", exc)

    def _refresh_smart_watchlist(self, force: bool = False) -> List[str]:
        now_ts = time.time()
        if not force and self.premarket_watchlist and (now_ts - self._last_wl_refresh_ts) < WATCHLIST_REFRESH_SEC:
            return self.premarket_watchlist

        pool_tags: Dict[str, List[str]] = {}
        pool_counts = {"A_Movers": 0, "B_News": 0, "C_Bottom": 0, "D_Top": 0, "E_VCP": 0, "F_RS": 0}

        def _tag(sym: str, pool_name: str) -> None:
            s = sym.upper().strip()
            if not s or s == "SECURITIES IN F&O" or self.nse.is_in_ban(s):
                return
            if not self.nse.is_fno_enabled(s):
                return
            tags = pool_tags.setdefault(s, [])
            if pool_name not in tags:
                tags.append(pool_name)

        data = self.nse._get_json("/api/equity-stockIndices?index=SECURITIES%20IN%20F%26O", timeout=5.0)
        rows = [
            r for r in (data.get("data", []) if isinstance(data, dict) else [])
            if isinstance(r, dict) and str(r.get("symbol", "")).upper() != "SECURITIES IN F&O"
        ]

        sorted_gain = sorted(rows, key=lambda r: float(r.get("pChange") or 0.0), reverse=True)
        sorted_lose = sorted(rows, key=lambda r: float(r.get("pChange") or 0.0))
        for r in sorted_gain[:6] + sorted_lose[:6]:
            s = str(r.get("symbol", "")).upper().strip()
            if s and abs(float(r.get("pChange") or 0.0)) >= 0.7:
                _tag(s, "A_MOVER")
                pool_counts["A_Movers"] += 1

        news_cats = self._load_recent_news_catalyst_fno()
        for sym in list(news_cats.keys())[:8]:
            _tag(sym, "B_NEWS")
            pool_counts["B_News"] += 1

        for sym, md in self._multiday_metrics.items():
            r1w = float(md.get("runup_1w_pct", 0.0))
            p30 = float(md.get("per30d", 0.0))
            dd20 = float(md.get("dd_from_20d_high", 0.0))
            up20 = float(md.get("rally_from_20d_low", 0.0))
            if r1w <= -3.5 or p30 <= -7.0 or dd20 <= -7.5:
                _tag(sym, "C_BOTTOM")
                pool_counts["C_Bottom"] += 1
            if r1w >= 5.0 or p30 >= 10.0 or up20 >= 10.0:
                _tag(sym, "D_TOP")
                pool_counts["D_Top"] += 1
            if -2.5 <= dd20 <= 0.5 and up20 >= 3.5:
                _tag(sym, "E_VCP")
                pool_counts["E_VCP"] += 1

        if self.nifty_chg_pct <= -0.20:
            for r in sorted_gain[:6]:
                if float(r.get("pChange") or 0.0) >= 1.0:
                    _tag(str(r.get("symbol", "")), "F_RS_BULL")
                    pool_counts["F_RS"] += 1
        elif self.nifty_chg_pct >= 0.20:
            for r in sorted_lose[:6]:
                if float(r.get("pChange") or 0.0) <= -1.0:
                    _tag(str(r.get("symbol", "")), "F_RS_BEAR")
                    pool_counts["F_RS"] += 1

        ranked = sorted(pool_tags.keys(), key=lambda s: (len(pool_tags[s]), s in news_cats), reverse=True)
        final_wl = ["NIFTY", "BANKNIFTY"] + [s for s in ranked if s not in ("NIFTY", "BANKNIFTY")][:23]
        self.premarket_watchlist = final_wl
        self._watchlist_pool_tags = pool_tags
        self._last_wl_refresh_ts = now_ts
        self._scan_diag["pool_counts"] = pool_counts
        return final_wl

    def _send_12pm_admin_diagnostic(self) -> None:
        d = self._scan_diag
        pc = d.get("pool_counts") or {}
        pool_txt = ", ".join(f"{k}:{v}" for k, v in pc.items()) if pc else "Pending"
        msg = (
            f"🔎 *F&O Sniper v5.6 — 12:00 PM Zero-Sniper Diagnostic (Admin-Only)*\n"
            f"• Nifty: `{self.nifty_regime}` ({self.nifty_chg_pct:+.2f}%) | VIX: `{self.india_vix:.2f}`\n"
            f"• Scans Run: *{d.get('scans', 0)}* | Stocks Checked: *{d.get('stocks_checked', 0)}*\n"
            f"• Engine Hits: *{d.get('engine_hits', 0)}* | Score ≥{SCORE_THRESHOLD} Passes: *{d.get('score_pass', 0)}*\n"
            f"• Highest Score Seen: *{d.get('best_score_seen', 0)}/100* (`{d.get('best_sym_seen') or 'None'}`)\n"
            f"• Top Strike/Filter Reject: `{d.get('top_reject', 'None')}`\n"
            f"• Active 6-Pool Mix: `{pool_txt}`\n"
            f"• NSE Option Chain Status: `{'🟢 OK' if not self.nse.last_oc_error else '🔴 ' + self.nse.last_oc_error}`"
        )
        self.admin_notify_fn(msg)

    # ------------------------------------------------------------------
    # 8:30 AM Overnight Catalyst Watchlist (Includes Sat/Sun News)
    # ------------------------------------------------------------------
    def _capture_overnight_catalyst(self, symbol: str, impact_score: int, catalyst: str) -> None:
        sym = symbol.upper().strip()
        if not sym or not self.nse.is_fno_enabled(sym) or self.nse.is_in_ban(sym):
            return
        opt_type = "CE" if impact_score > 0 else "PE"
        q = self.nse.get_equity_quote(sym, include_5m_vol=False)
        last_c = float(q["ltp"]) if q and q.get("ltp", 0) > 0 else 0.0
        if last_c <= 0:
            return
        step = self._round_strike_step(last_c)
        exp_strike = round(last_c / step) * step
        exp_low = round(last_c * (1.006 if opt_type == "CE" else 0.985), 2)
        exp_high = round(last_c * (1.018 if opt_type == "CE" else 0.994), 2)
        wid = f"ON_{sym}_{datetime.now(IST).strftime('%Y%m%d')}"
        self.overnight_watchlist[sym] = OvernightWatchItem(
            watch_id=wid, symbol=sym, option_type=opt_type, last_close=last_c,
            expected_spot_low=exp_low, expected_spot_high=exp_high, expected_strike=exp_strike,
            impact_score=abs(impact_score), catalyst=catalyst,
            created_date=datetime.now(IST).strftime("%Y-%m-%d"), created_ts=time.time(),
        )
        self._save_state()

    @staticmethod
    def _round_strike_step(price: float) -> float:
        if price >= 5000:
            return 100.0
        if price >= 1000:
            return 20.0
        if price >= 400:
            return 10.0
        if price >= 150:
            return 5.0
        return 2.5

    def run_830am_overnight_watchlist(self) -> None:
        now = datetime.now(IST)
        lookback_sec = 66 * 3600 if now.weekday() == 0 else 20 * 3600
        cutoff = time.time() - lookback_sec
        fresh = [
            w for w in self.overnight_watchlist.values()
            if w.created_ts >= cutoff and not self.nse.is_in_ban(w.symbol)
        ]
        fresh.sort(key=lambda x: x.impact_score, reverse=True)
        top = fresh[:MAX_OVERNIGHT_WATCHLIST_830AM]
        if not top:
            return
        lines = [
            "🌅 <b>8:30 AM OVERNIGHT CATALYST WATCHLIST</b>",
            "<i>After-hours / Weekend high-impact F&amp;O triggers (9:15 AM open confirmation mandatory):</i>\n",
        ]
        for idx, w in enumerate(top, 1):
            dir_e = "🟢 BULLISH (CE)" if w.option_type == "CE" else "🔴 BEARISH (PE)"
            lines.append(
                f"{idx}. <b>{html.escape(w.symbol)}</b> — {dir_e} | Score: <b>{w.impact_score}</b>\n"
                f"   • Prev Close: ₹{w.last_close:,.2f} | Watch Zone: ₹{w.expected_spot_low:,.2f}–₹{w.expected_spot_high:,.2f}\n"
                f"   • Catalyst: <i>{html.escape(w.catalyst)}</i>"
            )
        lines.append("\n⚠️ <i>Gap >3.5% chase nahi karenge — 9:15–9:25 AM VWAP + OI confirmation pe live entry alert aayega.</i>")
        self._broadcast_html_with_markup("\n".join(lines))

    def _monitor_overnight_watchlist(self) -> None:
        if not self.overnight_watchlist:
            return
        now = datetime.now(IST)
        if not ((9, 17) <= (now.hour, now.minute) <= (10, 30)):
            return
        for sym in list(self.overnight_watchlist.keys()):
            item = self.overnight_watchlist.get(sym)
            if not item or time.time() - item.created_ts > 72 * 3600:
                self.overnight_watchlist.pop(sym, None)
                continue
            if not self._can_emit_public_alert():
                break
            q = self.nse.get_equity_quote(sym, include_5m_vol=True)
            if not q or abs(q.get("gap_pct", 0.0)) > GAP_CHASE_LIMIT_PCT:
                continue
            aligned = (item.option_type == "CE" and q["ltp"] > q["vwap"]) or (item.option_type == "PE" and q["ltp"] < q["vwap"])
            if aligned:
                self._process_news_fasttrack(sym, item.catalyst, item.option_type, item.impact_score)
                self.overnight_watchlist.pop(sym, None)
                self._save_state()

    # ------------------------------------------------------------------
    # State Persistence & Date Utilities
    # ------------------------------------------------------------------
    @staticmethod
    def _calc_dte_days(expiry_str: str) -> int:
        for fmt in ("%d-%b-%Y", "%d %b %Y", "%Y-%m-%d"):
            try:
                exp_d = datetime.strptime(expiry_str.strip(), fmt).date()
                return max(0, (exp_d - datetime.now(IST).date()).days)
            except Exception:
                continue
        return 0

    def _is_today_nifty_expiry(self) -> bool:
        exps = self.nse.get_option_expiries("NIFTY")
        return bool(exps and self._calc_dte_days(exps[0]) == 0)

    def _load_state(self) -> None:
        if not os.path.exists(STATE_FILE):
            return
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                st = json.load(f)
            self.daily_date_str = st.get("daily_date_str", self.daily_date_str)
            self.alerts_sent_today = int(st.get("alerts_sent_today", 0))
            self.hero_zero_sent_today = bool(st.get("hero_zero_sent_today", False))
            self.watchlist_alerts_today = int(st.get("watchlist_alerts_today", 0))
            self._morning_header_sent_date = str(st.get("_morning_header_sent_date", ""))
            self._830am_done_date = str(st.get("_830am_done_date", ""))
            self._845am_done_date = str(st.get("_845am_done_date", ""))
            self._weekend_cal_done_date = str(st.get("_weekend_cal_done_date", ""))
            self._sector_wave_sent_date = str(st.get("_sector_wave_sent_date", ""))
            self._diag_sent_date = str(st.get("_diag_sent_date", ""))
            self.sent_bulk_deals_keys = set(st.get("sent_bulk_deals_keys", []))
            for tid, td in (st.get("active_trades") or {}).items():
                self.active_trades[tid] = ActiveTrade(**td)
            for sym, ow in (st.get("overnight_watchlist") or {}).items():
                self.overnight_watchlist[sym] = OvernightWatchItem(**ow)
        except Exception as exc:
            logger.debug("State load error: %s", exc)

    def _save_state(self) -> None:
        try:
            payload = {
                "daily_date_str": self.daily_date_str,
                "alerts_sent_today": self.alerts_sent_today,
                "hero_zero_sent_today": self.hero_zero_sent_today,
                "watchlist_alerts_today": self.watchlist_alerts_today,
                "_morning_header_sent_date": self._morning_header_sent_date,
                "_830am_done_date": self._830am_done_date,
                "_845am_done_date": self._845am_done_date,
                "_weekend_cal_done_date": self._weekend_cal_done_date,
                "_sector_wave_sent_date": self._sector_wave_sent_date,
                "_diag_sent_date": self._diag_sent_date,
                "sent_bulk_deals_keys": list(self.sent_bulk_deals_keys)[-200:],
                "active_trades": {k: asdict(v) for k, v in self.active_trades.items()},
                "overnight_watchlist": {k: asdict(v) for k, v in self.overnight_watchlist.items()},
            }
            tmp = STATE_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
            os.replace(tmp, STATE_FILE)
        except Exception as exc:
            logger.debug("State save error: %s", exc)

    def _reset_if_new_day(self) -> None:
        today_s = datetime.now(IST).strftime("%Y-%m-%d")
        if self.daily_date_str != today_s:
            self.daily_date_str = today_s
            self.alerts_sent_today = 0
            self.hero_zero_sent_today = False
            self.watchlist_alerts_today = 0
            self.pending_watchlist.clear()
            self.sent_bulk_deals_keys.clear()
            self._scan_diag = {
                "scans": 0, "stocks_checked": 0, "engine_hits": 0,
                "score_pass": 0, "top_reject": "None yet", "best_score_seen": 0,
                "best_sym_seen": "", "pool_counts": {},
            }
            self._save_state()

    # ------------------------------------------------------------------
    # 9:05 AM Premarket Stage-1 Readiness (Admin Report)
    # ------------------------------------------------------------------
    def run_premarket_stage1(self) -> None:
        self._reset_if_new_day()
        synced_lots = self.nse.sync_official_nse_lot_sizes(force=True)
        self.nse.sync_nse_ban_list(force=True)
        self.nse.refresh_fno_universe()
        self.india_vix, self.nifty_regime, self.nifty_chg_pct = self.nse.get_india_vix_and_nifty()
        self.iv_rank_pct = round(max(0.0, min(100.0, ((self.india_vix - VIX_52W_LOW) / (VIX_52W_HIGH - VIX_52W_LOW)) * 100.0)), 1)
        self._refresh_multiday_metrics_cache(slot_tag="MORNING")
        self._refresh_smart_watchlist(force=True)

        oc_test = self.nse.get_option_chain("NIFTY")
        oc_status = "🟢 LIVE OK (NSE v3)" if oc_test else f"🔴 {self.nse.last_oc_error or 'Offline'}"
        is_exp = self._is_today_nifty_expiry()
        sess = "🔥 NIFTY EXPIRY SESSION" if is_exp else "Normal Session"
        iv_lbl = "Sweet Spot (<50%)" if self.iv_rank_pct < 50 else "Elevated (≥50%)"
        pc = self._scan_diag.get("pool_counts") or {}
        pool_txt = ", ".join(f"{k}:{v}" for k, v in pc.items())
        on_list = ", ".join(self.overnight_watchlist.keys()) if self.overnight_watchlist else "None"

        msg = (
            f"🌅 *F&O Sniper v5.6 Stage-1 Ready (9:05 AM)*\n"
            f"• Session: *{sess}*\n"
            f"• Nifty Regime: *{self.nifty_regime}* ({self.nifty_chg_pct:+.2f}%)\n"
            f"• India VIX: `{self.india_vix:.2f}` | IV Rank: `{self.iv_rank_pct:.1f}%` ({iv_lbl})\n"
            f"• NSE Option Chain Feed: {oc_status}\n"
            f"• Official NSE Lot Sizes Synced: *{synced_lots or len(self.nse._lot_defaults)}* contracts\n"
            f"• 6-Pool Smart Watchlist ({len(self.premarket_watchlist)}): `{pool_txt}`\n"
            f"• 8:30 AM Overnight Watchlist: `{on_list}` | Carried BTST: *{len(self.active_trades)}*\n"
            f"• Guards: PDF Quant Engine ON | Dual BSE+NSE Results ON | 3-Pass Strikes ON | Score ≥{SCORE_THRESHOLD} | 3+1 Limit ON"
        )
        self.admin_notify_fn(msg)

    def _can_emit_public_alert(self, is_hero_zero: bool = False) -> bool:
        self._reset_if_new_day()
        if is_hero_zero:
            return (not self.hero_zero_sent_today) and (self.alerts_sent_today < MAX_PUBLIC_ALERTS_WITH_HERO_ZERO)
        return self.alerts_sent_today < MAX_PUBLIC_ALERTS_PER_DAY

    # ------------------------------------------------------------------
    # DTE-Aware 3-Pass Strike Selector (ITM + ATM + Dynamic OTM)
    # ------------------------------------------------------------------
    def _select_strike_and_levels(
        self, symbol: str, option_type: str, quote: Dict[str, Any],
        oc: Dict[str, Any], engine: str, score_hint: int = 72,
    ) -> Optional[Dict[str, Any]]:
        records = oc.get("records") or {}
        all_rows = records.get("data") or []
        if not all_rows:
            self._last_strike_reject = f"{symbol}: Empty option chain"
            return None

        spot = float(quote["ltp"])
        lot_size = self.nse.get_lot_size(symbol)
        if lot_size <= 0:
            self._last_strike_reject = f"{symbol}: Unknown lot size"
            return None

        exp_dates = records.get("expiryDates") or []
        target_exp = str(all_rows[0].get("expiryDate") or (exp_dates[0] if exp_dates else "")).strip()
        dte_days = self._calc_dte_days(target_exp)

        if engine == "EXPIRY_HERO_ZERO":
            max_budget = HERO_ZERO_BUDGET_MAX
        elif self.brain.is_minervini_brake_active():
            max_budget = MINERVINI_BRAKE_CAP
        elif symbol == "NIFTY":
            max_budget = BASE_DEPLOY_MAX
        else:
            max_budget = MAX_STOCK_LOT_COST

        wall_side = "CE" if option_type == "CE" else "PE"
        max_oi, oi_wall = -1.0, spot
        rows = sorted(all_rows, key=lambda r: abs(float(r.get("strikePrice", 0) or 0) - spot))[:24]
        for r in rows:
            leg = r.get(wall_side)
            if isinstance(leg, dict):
                oi_v = float(leg.get("openInterest") or 0)
                if oi_v > max_oi:
                    max_oi = oi_v
                    oi_wall = float(r.get("strikePrice", spot) or spot)

        def _moneyness(strike_p: float) -> float:
            return ((spot - strike_p) / spot) if option_type == "CE" else ((strike_p - spot) / spot)

        def _est_delta(mon: float) -> float:
            return round(max(0.18, min(0.80, 0.50 + (mon * 5.2))), 2)

        def _eval_row(r: Dict[str, Any], min_oi: int, min_vol: int, tier_label: str) -> Tuple[Optional[Dict[str, Any]], str]:
            leg = r.get(option_type)
            if not isinstance(leg, dict):
                return None, "missing_leg"
            ltp = float(leg.get("lastPrice") or 0)
            bid = float(leg.get("bidprice") or leg.get("buyPrice1") or 0)
            ask = float(leg.get("askPrice") or leg.get("sellPrice1") or 0)
            oi = float(leg.get("openInterest") or 0)
            vol = float(leg.get("totalTradedVolume") or 0)
            iv = float(leg.get("impliedVolatility") or 0)
            strike_p = float(r.get("strikePrice") or 0)

            prem = ask if ask > 0 else ltp
            if prem <= 0.5:
                return None, "zero_premium"
            if oi < min_oi and vol < min_vol:
                return None, f"low_liq(OI={int(oi)},Vol={int(vol)})"
            if bid > 0 and ask > 0:
                spread = ask - bid
                max_sp = max(MAX_SPREAD_INR, prem * 0.045)
                if spread > max_sp:
                    return None, f"spread(₹{spread:.2f}>₹{max_sp:.2f})"
            lot_cost = prem * lot_size
            if engine == "EXPIRY_HERO_ZERO":
                if not (HERO_ZERO_BUDGET_MIN <= lot_cost <= HERO_ZERO_BUDGET_MAX):
                    return None, f"hz_budget(₹{lot_cost:,.0f})"
            else:
                if lot_cost > max_budget:
                    return None, f"over_budget(₹{lot_cost:,.0f}>₹{max_budget:,.0f})"
            lots = 1
            if symbol == "NIFTY" and engine != "EXPIRY_HERO_ZERO":
                while (lots + 1) * lot_cost <= max_budget and lots < 3:
                    lots += 1
            mon = _moneyness(strike_p)
            return {
                "strike": strike_p, "expiry": target_exp, "dte_days": dte_days,
                "entry": round(prem, 2), "lot_size": lot_size, "lots": lots,
                "oi": oi, "vol": vol, "iv": iv, "delta": _est_delta(mon),
                "oi_wall": oi_wall, "tier": tier_label, "moneyness": mon,
            }, ""

        reject_reasons: List[str] = []

        # Pass 1: Ideal ITM / Near-ATM (-2.5% to +2.0%)
        p1_best: Optional[Dict[str, Any]] = None
        for r in rows:
            sp = float(r.get("strikePrice") or 0)
            mon = _moneyness(sp)
            if engine == "EXPIRY_HERO_ZERO":
                if not (-0.035 <= mon <= -0.005):
                    continue
            elif not (-0.025 <= mon <= 0.020):
                continue
            cand, rej = _eval_row(r, 150, 80, "Pass-1 ITM/ATM")
            if cand:
                if not p1_best or abs(cand["moneyness"]) < abs(p1_best["moneyness"]):
                    p1_best = cand
            elif rej:
                reject_reasons.append(f"P1({int(sp)}):{rej}")
        if p1_best:
            self._last_strike_reject = ""
            return p1_best

        # Pass 2: Liquid Slight OTM (-5.5% to -2.5%)
        if engine != "EXPIRY_HERO_ZERO":
            p2_best: Optional[Dict[str, Any]] = None
            for r in rows:
                sp = float(r.get("strikePrice") or 0)
                mon = _moneyness(sp)
                if not (-0.055 <= mon < -0.025):
                    continue
                cand, rej = _eval_row(r, 400, 250, "Pass-2 Slight-OTM")
                if cand:
                    if not p2_best or cand["moneyness"] > p2_best["moneyness"]:
                        p2_best = cand
                elif rej:
                    reject_reasons.append(f"P2({int(sp)}):{rej}")
            if p2_best:
                self._last_strike_reject = ""
                return p2_best

        # Pass 3: Month-Start Extended OTM (-8.0% to -5.5%) when DTE >= 10 & Score >= 76
        if engine != "EXPIRY_HERO_ZERO" and dte_days >= 10 and score_hint >= 76:
            p3_best: Optional[Dict[str, Any]] = None
            for r in rows:
                sp = float(r.get("strikePrice") or 0)
                mon = _moneyness(sp)
                if not (-0.080 <= mon < -0.055):
                    continue
                cand, rej = _eval_row(r, 800, 400, "Pass-3 Month-Start OTM")
                if cand:
                    if not p3_best or cand["moneyness"] > p3_best["moneyness"]:
                        p3_best = cand
                elif rej:
                    reject_reasons.append(f"P3({int(sp)}):{rej}")
            if p3_best:
                self._last_strike_reject = ""
                return p3_best

        self._last_strike_reject = f"{symbol} {option_type} (DTE {dte_days}d): " + (reject_reasons[0] if reject_reasons else "No strike in range")
        return None

    def _compute_setup_levels(
        self, option_type: str, quote: Dict[str, Any], strike_info: Dict[str, Any], engine: str,
    ) -> Dict[str, float]:
        entry = float(strike_info["entry"])
        delta = float(strike_info.get("delta", 0.45))
        atr = float(quote.get("atr_5m", quote["ltp"] * 0.0035))
        if engine == "EXPIRY_HERO_ZERO":
            sl = round(max(0.5, entry * 0.45), 2)
            tp1 = round(entry * 1.95, 2)
            tp2 = round(entry * 3.10, 2)
            return {"sl": sl, "tp1": tp1, "tp2": tp2}
        raw_risk = max(entry * 0.16, min(entry * MAX_ORGANIC_SL_PCT, atr * 1.65 * delta))
        sl = round(max(1.0, entry - raw_risk), 2)
        risk = max(0.5, entry - sl)
        tp1 = round(entry + risk * 1.45, 2)
        tp2 = round(entry + risk * 2.55, 2)
        return {"sl": sl, "tp1": tp1, "tp2": tp2}

    # ------------------------------------------------------------------
    # Calibrated Quantitative Confidence Scorer (Practical + High-Conviction)
    # ------------------------------------------------------------------
    def _compute_score(
        self, symbol: str, engine: str, option_type: str, quote: Dict[str, Any], reasons: List[str],
    ) -> int:
        score = 60
        vol_r = float(quote.get("vol_ratio", 1.0))
        pat = str(quote.get("candle_pattern", "NONE"))
        pct = float(quote.get("pct_change", 0.0))

        if (option_type == "CE" and self.nifty_regime == "BULL") or (option_type == "PE" and self.nifty_regime == "BEAR"):
            score += 11
            reasons.append(f"Nifty {self.nifty_regime} aligned")
        elif engine in ("RS_DIVERGENCE", "BOTTOM_REVERSAL_CE", "TOP_REVERSAL_PE", "NEWS_FASTTRACK", "VCP_BREAKOUT"):
            score += 8
            reasons.append("Independent catalyst/RS")
        elif self.nifty_regime == "SIDEWAYS":
            score += 6

        if vol_r >= 1.7:
            score += 9
            reasons.append(f"Vol {vol_r:.1f}x")
        elif vol_r >= 1.15:
            score += 6
            reasons.append(f"Vol {vol_r:.1f}x")

        bull_pats = ("BULL_ENGULF", "HAMMER_REJECTION", "VWAP_RECLAIM_BULL", "BULL_MARUBOZU")
        bear_pats = ("BEAR_ENGULF", "SHOOTING_STAR", "VWAP_REJECT_BEAR", "BEAR_MARUBOZU")
        if (option_type == "CE" and pat in bull_pats) or (option_type == "PE" and pat in bear_pats):
            score += 7
            reasons.append(pat.replace("_", " ").title())

        if self.iv_rank_pct < 50.0:
            score += 5
        elif self.iv_rank_pct > 75.0:
            score -= 6

        if 0.5 <= abs(pct) <= 3.5:
            score += 4

        # Pool B News / Sector Catalyst Confluence Bonus (+8 pts)
        cat = self._news_catalyst_syms.get(symbol)
        if cat and cat.get("bias") == option_type:
            score += 8
            reasons.append(cat.get("reason", "News Catalyst"))

        score += self.brain.get_weight_adjustment(engine)
        return int(max(0, min(99, score)))

    # ------------------------------------------------------------------
    # Breaking News Fast-Track Entry (Supports BOTH 1-10 & 0-100 Scales!)
    # ------------------------------------------------------------------
    def on_breaking_news(self, symbol: str, headline: str, sentiment: str, impact_score: int) -> None:
        sym = (symbol or "").upper().strip()
        if not sym or not self.nse.is_fno_enabled(sym) or self.nse.is_in_ban(sym):
            return
        # main.py line 6145 passes 7..10 scale; normalize cleanly to 0..100
        norm_score = impact_score * 10 if (1 <= abs(impact_score) <= 10) else impact_score
        if abs(norm_score) < 70:
            return
        opt_type = "CE" if (sentiment or "").upper() == "BULLISH" or norm_score > 0 else "PE"
        if self._is_overnight_capture_window():
            if abs(norm_score) >= OVERNIGHT_IMPACT_MIN:
                self._capture_overnight_catalyst(sym, norm_score, headline[:95])
            return
        now = datetime.now(IST)
        if not ((9, 18) <= (now.hour, now.minute) <= (14, 45)):
            return
        threading.Thread(
            target=self._process_news_fasttrack,
            args=(sym, headline, opt_type, abs(norm_score)),
            daemon=True,
        ).start()

    def _process_news_fasttrack(self, symbol: str, headline: str, option_type: str, impact_score: int) -> None:
        try:
            if not self._can_emit_public_alert():
                return
            if len(self.active_trades) >= MAX_ACTIVE_TRADES:
                return
            if time.time() - self.last_alert_ts.get(symbol, 0.0) < ALERT_COOLDOWN_SECONDS:
                return
            q = self.nse.get_equity_quote(symbol, include_5m_vol=True)
            if not q or abs(q.get("gap_pct", 0.0)) > GAP_CHASE_LIMIT_PCT:
                return
            if (option_type == "CE" and q["ltp"] < q["vwap"]) or (option_type == "PE" and q["ltp"] > q["vwap"]):
                return
            reasons = [f"Breaking News ({impact_score})", headline[:48]]
            score = max(80, self._compute_score(symbol, "NEWS_FASTTRACK", option_type, q, reasons))
            oc = self.nse.get_option_chain(symbol)
            if not oc:
                return
            strike_info = self._select_strike_and_levels(symbol, option_type, q, oc, "NEWS_FASTTRACK", score_hint=score)
            if not strike_info:
                return
            self._open_and_broadcast_trade(symbol, "NEWS_FASTTRACK", option_type, q, strike_info, score, reasons)
        except Exception as exc:
            logger.debug("News fasttrack error %s: %s", symbol, exc)

    # ------------------------------------------------------------------
    # Intraday Multi-Engine Scan (6-Pool Auto-Refresh + 9 Engines + Top-6 Fallback)
    # ------------------------------------------------------------------
    def run_intraday_scan(self) -> None:
        self._reset_if_new_day()
        now = datetime.now(IST)
        if not self._is_market_open_day(now):
            return
        hhmm = (now.hour, now.minute)
        if not ((9, 20) <= hhmm <= (14, 50)):
            return

        self._monitor_overnight_watchlist()
        self._monitor_pullback_watchlist()

        if len(self.active_trades) >= MAX_ACTIVE_TRADES:
            return

        self.india_vix, self.nifty_regime, self.nifty_chg_pct = self.nse.get_india_vix_and_nifty()
        self.iv_rank_pct = round(max(0.0, min(100.0, ((self.india_vix - VIX_52W_LOW) / (VIX_52W_HIGH - VIX_52W_LOW)) * 100.0)), 1)
        watchlist = self._refresh_smart_watchlist(force=False)
        self._scan_diag["scans"] = self._scan_diag.get("scans", 0) + 1

        is_exp_today = self._is_today_nifty_expiry()
        candidates: List[Tuple[int, str, str, str, Dict[str, Any], List[str]]] = []

        for sym in watchlist:
            if self.nse.is_in_ban(sym):
                continue
            if time.time() - self.last_alert_ts.get(sym, 0.0) < ALERT_COOLDOWN_SECONDS:
                continue
            sec = SECTOR_MAP.get(sym, "OTHER")
            if sum(1 for t in self.active_trades.values() if t.sector == sec) >= MAX_PER_SECTOR:
                continue

            q = self.nse.get_equity_quote(sym, include_5m_vol=True)
            if not q:
                continue
            self._scan_diag["stocks_checked"] = self._scan_diag.get("stocks_checked", 0) + 1

            ltp, pdc, vwap = q["ltp"], q["pdc"], q["vwap"]
            hi, lo, op = q["high"], q["low"], q["open"]
            pct = q["pct_change"]
            vol_r = q.get("vol_ratio", 1.0)
            pat = q.get("candle_pattern", "NONE")
            tags = self._watchlist_pool_tags.get(sym, [])
            md = self._multiday_metrics.get(sym) or {}

            matched_engine = ""
            opt_type = ""
            reasons: List[str] = []

            # Engine 1 & 2: Expiry Day Gamma / Hero-Zero (NIFTY only)
            if sym == "NIFTY" and is_exp_today:
                if (13, 30) <= hhmm <= (14, 35) and self._can_emit_public_alert(is_hero_zero=True):
                    if abs(pct) >= 0.40 and vol_r >= 1.25:
                        matched_engine = "EXPIRY_HERO_ZERO"
                        opt_type = "CE" if ltp > vwap else "PE"
                        reasons.append("Expiry 1:30–2:35 PM Gamma Spike")
                elif (10, 0) <= hhmm <= (13, 25) and abs(pct) >= 0.35:
                    matched_engine = "EXPIRY_GAMMA"
                    opt_type = "CE" if (ltp > vwap and ltp > op) else ("PE" if (ltp < vwap and ltp < op) else "")
                    if opt_type:
                        reasons.append("Expiry Intraday VWAP Trend")

            # Engine 3: Minervini VCP / 20D High Breakout (Pool E)
            if not matched_engine and md.get("high_20d", 0) > 0:
                if ltp >= md["high_20d"] * 0.990 and ltp > vwap and vol_r >= 1.25 and pct >= 0.70:
                    matched_engine = "VCP_BREAKOUT"
                    opt_type = "CE"
                    reasons.append(f"VCP 20D High Breakout (₹{md['high_20d']:,.1f})")

            # Engine 4: Multi-Day Bottom / Oversold Reversal CE (Pool C)
            if not matched_engine and ("C_BOTTOM" in tags or md.get("runup_1w_pct", 0) <= -3.5 or md.get("dd_from_20d_high", 0) <= -7.5):
                if ltp > vwap and ltp > op and pct >= 0.45 and (
                    pat in ("BULL_ENGULF", "HAMMER_REJECTION", "VWAP_RECLAIM_BULL", "BULL_MARUBOZU") or vol_r >= 1.20
                ):
                    matched_engine = "BOTTOM_REVERSAL_CE"
                    opt_type = "CE"
                    reasons.append(f"Multi-Day Bottom Bounce (1W {md.get('runup_1w_pct', 0):+.1f}%)")

            # Engine 5: Multi-Day Overbought / Exhaustion Reversal PE (Pool D)
            if not matched_engine and ("D_TOP" in tags or md.get("runup_1w_pct", 0) >= 5.0 or md.get("rally_from_20d_low", 0) >= 10.0):
                if ltp < vwap and ltp < op and pct <= -0.45 and (
                    pat in ("BEAR_ENGULF", "SHOOTING_STAR", "VWAP_REJECT_BEAR", "BEAR_MARUBOZU") or vol_r >= 1.20
                ):
                    matched_engine = "TOP_REVERSAL_PE"
                    opt_type = "PE"
                    reasons.append(f"Overbought Exhaustion Drop (1W {md.get('runup_1w_pct', 0):+.1f}%)")

            # Engine 6: O'Neil Relative Strength (RS) Divergence (Pool F)
            if not matched_engine:
                if self.nifty_chg_pct <= -0.20 and pct >= 1.00 and ltp > vwap and ltp > pdc:
                    matched_engine = "RS_DIVERGENCE"
                    opt_type = "CE"
                    reasons.append(f"RS Leader (+{pct:.1f}% vs Red Nifty)")
                elif self.nifty_chg_pct >= 0.20 and pct <= -1.00 and ltp < vwap and ltp < pdc:
                    matched_engine = "RS_DIVERGENCE"
                    opt_type = "PE"
                    reasons.append(f"RS Laggard ({pct:.1f}% vs Green Nifty)")

            # Engine 7: Classic S13 Bull Breakout (calibrated practical threshold)
            if not matched_engine and ltp > vwap and ltp > pdc and pct >= 0.85 and ltp >= hi * 0.992 and vol_r >= 1.15:
                matched_engine = "S13_BULL"
                opt_type = "CE"
                reasons.append("VWAP + Day-High Momentum")

            # Engine 8: Classic PDC Breakdown Bear (calibrated practical threshold)
            if not matched_engine and ltp < vwap and ltp < pdc and pct <= -0.85 and ltp <= lo * 1.008 and vol_r >= 1.15:
                matched_engine = "PDC_BREAKDOWN"
                opt_type = "PE"
                reasons.append("VWAP + Day-Low Breakdown")

            # Engine 9: Sideways Sweep Reversal
            if not matched_engine and self.nifty_regime == "SIDEWAYS":
                if pat in ("HAMMER_REJECTION", "VWAP_RECLAIM_BULL", "BULL_ENGULF") and ltp > vwap:
                    matched_engine = "SWEEP_SIDEWAYS"
                    opt_type = "CE"
                    reasons.append("Sideways Liquidity Sweep Up")
                elif pat in ("SHOOTING_STAR", "VWAP_REJECT_BEAR", "BEAR_ENGULF") and ltp < vwap:
                    matched_engine = "SWEEP_SIDEWAYS"
                    opt_type = "PE"
                    reasons.append("Sideways Liquidity Sweep Down")

            if not matched_engine or not opt_type:
                continue

            self._scan_diag["engine_hits"] = self._scan_diag.get("engine_hits", 0) + 1
            score = self._compute_score(sym, matched_engine, opt_type, q, reasons)
            if score > self._scan_diag.get("best_score_seen", 0):
                self._scan_diag["best_score_seen"] = score
                self._scan_diag["best_sym_seen"] = f"{sym} {opt_type} ({matched_engine})"

            if score >= SCORE_THRESHOLD:
                self._scan_diag["score_pass"] = self._scan_diag.get("score_pass", 0) + 1
                candidates.append((score, sym, matched_engine, opt_type, q, reasons))

        if not candidates:
            return

        candidates.sort(key=lambda x: x[0], reverse=True)
        for score, sym, engine, opt_type, q, reasons in candidates[:6]:
            is_hz = engine == "EXPIRY_HERO_ZERO"
            if not self._can_emit_public_alert(is_hero_zero=is_hz):
                break
            oc = self.nse.get_option_chain(sym)
            if not oc:
                self._scan_diag["top_reject"] = f"{sym}: Option chain unavailable ({self.nse.last_oc_error})"
                continue
            strike_info = self._select_strike_and_levels(sym, opt_type, q, oc, engine, score_hint=score)
            if not strike_info:
                self._scan_diag["top_reject"] = self._last_strike_reject or f"{sym}: Strike filter reject"
                continue

            vwap_dist = abs(q["ltp"] - q["vwap"]) / max(q["vwap"], 1.0) * 100.0
            if vwap_dist > 1.65 and engine not in ("EXPIRY_HERO_ZERO", "NEWS_FASTTRACK") and self.watchlist_alerts_today < MAX_WATCHLIST_ALERTS_PER_DAY:
                self._add_to_pullback_watchlist(sym, engine, opt_type, q, strike_info, score, reasons)
                return

            self._open_and_broadcast_trade(sym, engine, opt_type, q, strike_info, score, reasons)
            return

    def _add_to_pullback_watchlist(
        self, symbol: str, engine: str, option_type: str, q: Dict[str, Any],
        strike_info: Dict[str, Any], score: int, reasons: List[str],
    ) -> None:
        if symbol in self.pending_watchlist:
            return
        lv = self._compute_setup_levels(option_type, q, strike_info, engine)
        dip_high = round(strike_info["entry"] * 0.94, 2)
        dip_low = round(strike_info["entry"] * 0.88, 2)
        wid = f"PW_{symbol}_{int(time.time())}"
        self.pending_watchlist[symbol] = PendingWatchItem(
            watch_id=wid, symbol=symbol, sector=SECTOR_MAP.get(symbol, "OTHER"),
            engine=engine, option_type=option_type, strike=strike_info["strike"],
            expiry=strike_info["expiry"], lot_size=strike_info["lot_size"], lots=strike_info["lots"],
            initial_premium=strike_info["entry"], target_dip_low=dip_low, target_dip_high=dip_high,
            expected_tp1=lv["tp1"], expected_tp2=lv["tp2"], min_premium_seen=strike_info["entry"],
            initial_spot=q["ltp"], target_dip_spot=round((q["ltp"] + q["vwap"]) / 2.0, 2),
            invalidation_spot=q["vwap"], delta=strike_info["delta"], oi_wall=strike_info["oi_wall"],
            score=score, reasons=reasons, created_ts=time.time(),
        )
        self.watchlist_alerts_today += 1
        self._save_state()

    def _monitor_pullback_watchlist(self) -> None:
        now_ts = time.time()
        for sym in list(self.pending_watchlist.keys()):
            pw = self.pending_watchlist.get(sym)
            if not pw or (now_ts - pw.created_ts) > WATCHLIST_EXPIRY_MINUTES * 60:
                self.pending_watchlist.pop(sym, None)
                continue
            prem = self._fetch_single_option_ltp(sym, pw.strike, pw.option_type, pw.expiry)
            if prem is None:
                continue
            pw.min_premium_seen = min(pw.min_premium_seen, prem)
            if pw.target_dip_low <= prem <= pw.target_dip_high:
                pw.dipped_into_zone = True
            if pw.dipped_into_zone and prem > pw.min_premium_seen * 1.03 and self._can_emit_public_alert():
                q = self.nse.get_equity_quote(sym, include_5m_vol=False)
                if q:
                    s_info = {
                        "strike": pw.strike, "expiry": pw.expiry, "dte_days": self._calc_dte_days(pw.expiry),
                        "entry": prem, "lot_size": pw.lot_size, "lots": pw.lots,
                        "delta": pw.delta, "oi_wall": pw.oi_wall, "tier": "Pullback-Zone Entry",
                    }
                    self._open_and_broadcast_trade(sym, pw.engine, pw.option_type, q, s_info, pw.score, pw.reasons + ["VWAP Pullback Filled"])
                self.pending_watchlist.pop(sym, None)

    def _open_and_broadcast_trade(
        self, symbol: str, engine: str, option_type: str, q: Dict[str, Any],
        strike_info: Dict[str, Any], score: int, reasons: List[str],
    ) -> None:
        lv = self._compute_setup_levels(option_type, q, strike_info, engine)
        tid = f"TR_{symbol}_{int(time.time())}"
        tr = ActiveTrade(
            trade_id=tid, symbol=symbol, sector=SECTOR_MAP.get(symbol, "OTHER"),
            engine=engine, option_type=option_type, strike=strike_info["strike"],
            expiry=strike_info["expiry"], lot_size=strike_info["lot_size"], lots=strike_info["lots"],
            entry_premium=strike_info["entry"], current_premium=strike_info["entry"],
            sl_premium=lv["sl"], tp1_premium=lv["tp1"], tp2_premium=lv["tp2"],
            tp3_trail_mode=True, underlying_entry=q["ltp"], underlying_vwap=q["vwap"],
            score=score, opened_at_ts=time.time(), peak_premium=strike_info["entry"],
            dte_days=int(strike_info.get("dte_days", 0)), nifty_entry_chg=self.nifty_chg_pct,
        )
        self.active_trades[tid] = tr
        self.last_alert_ts[symbol] = time.time()
        self.alerts_sent_today += 1
        if engine == "EXPIRY_HERO_ZERO":
            self.hero_zero_sent_today = True
        self._save_state()

        qty = tr.lot_size * tr.lots
        cost = tr.entry_premium * qty
        dir_badge = "🟢 CALL (CE)" if option_type == "CE" else "🔴 PUT (PE)"
        tier_lbl = strike_info.get("tier", "ITM/ATM")
        reason_str = " • ".join(reasons[:4])

        msg = (
            f"🎯 <b>F&amp;O SNIPER SETUP #{self.alerts_sent_today} — {html.escape(symbol)}</b> ({dir_badge})\n"
            f"• <b>Contract:</b> <code>{html.escape(symbol)} {int(tr.strike)}{tr.option_type} ({html.escape(tr.expiry)})</code>\n"
            f"• <b>Engine:</b> <code>{html.escape(engine)}</code> | <b>Score:</b> <b>{score}/100</b>\n"
            f"• <b>Strike Tier:</b> {html.escape(tier_lbl)} | <b>DTE:</b> {tr.dte_days}d | <b>Delta:</b> {strike_info.get('delta', 0.45):.2f}\n"
            f"• <b>Spot:</b> ₹{q['ltp']:,.2f} (VWAP ₹{q['vwap']:,.2f} | {q['pct_change']:+.2f}%)\n"
            f"• <b>Entry Limit:</b> ₹{tr.entry_premium:.2f} × {qty} qty ({tr.lots} lot) = <b>₹{cost:,.0f}</b>\n"
            f"• <b>Strict SL:</b> ₹{tr.sl_premium:.2f} | <b>TP1:</b> ₹{tr.tp1_premium:.2f} | <b>TP2:</b> ₹{tr.tp2_premium:.2f}\n"
            f"• <b>Confluence:</b> {html.escape(reason_str)}\n\n"
            f"{SEBI_DISCLAIMER_HTML}"
        )
        self._broadcast_html_with_markup(msg)

    # ------------------------------------------------------------------
    # Admin 1-Tap Shock Shield & Callback Handler
    # ------------------------------------------------------------------
    def _propose_admin_shock(self, trade: ActiveTrade, shock_reason: str) -> None:
        now_ts = time.time()
        if now_ts - trade.last_shock_ts < SHOCK_ALERT_COOLDOWN_SEC:
            return
        trade.last_shock_ts = now_ts
        sid = f"{trade.symbol}_{int(now_ts)}"
        self.pending_shock_approvals[sid] = {
            "trade_id": trade.trade_id, "reason": shock_reason, "created_ts": now_ts,
        }
        main_mod = sys.modules.get("__main__")
        admin_id = getattr(main_mod, "ADMIN_CHAT_ID", None) if main_mod is not None else None
        send_fn = getattr(main_mod, "send_telegram_text", None) if main_mod is not None else None
        txt = (
            f"🚨 <b>ADMIN SHOCK SHIELD — {html.escape(trade.symbol)} {int(trade.strike)}{trade.option_type}</b>\n"
            f"• Reason: <i>{html.escape(shock_reason)}</i>\n"
            f"• Entry: ₹{trade.entry_premium:.2f} | Live: ₹{trade.current_premium:.2f}\n"
            f"• Approve 1-tap public EXIT warning?"
        )
        markup = {
            "inline_keyboard": [[
                {"text": "🚨 Send EXIT Now", "callback_data": f"fno_shock:approve:{sid}"},
                {"text": "✅ Ignore / Hold", "callback_data": f"fno_shock:ignore:{sid}"},
            ]]
        }
        if admin_id and send_fn:
            send_fn(str(admin_id), txt, reply_markup=markup)
        else:
            self.admin_notify_fn(txt)

    def on_active_trade_news_shock(self, symbol: str, headline: str, impact_score: int, is_macro: bool = False) -> None:
        if not self.active_trades:
            return
        for tr in list(self.active_trades.values()):
            if tr.status != "OPEN":
                continue
            opp_news = (tr.option_type == "CE" and impact_score <= -75) or (tr.option_type == "PE" and impact_score >= 75)
            if opp_news and (tr.symbol == symbol or is_macro):
                self._propose_admin_shock(tr, f"Opposite Breaking News ({impact_score:+d}): {headline[:70]}")

    def handle_callback(self, chat_id: Any, cb_data: str) -> None:
        if cb_data.startswith("fno_res_setup:"):
            sym = cb_data.split(":", 1)[1].strip()
            threading.Thread(target=self._handle_result_fno_setup_callback, args=(chat_id, sym), daemon=True).start()
            return
        if cb_data.startswith("fno_shock:"):
            parts = cb_data.split(":")
            if len(parts) < 3:
                return
            action, sid = parts[1], parts[2]
            item = self.pending_shock_approvals.pop(sid, None)
            if not item or (time.time() - item["created_ts"]) > SHOCK_APPROVAL_EXPIRY_SEC:
                self.admin_notify_fn("⏱️ Shock Shield request expired.")
                return
            tr = self.active_trades.get(item["trade_id"])
            if action == "approve" and tr and tr.status == "OPEN":
                self._close_trade(tr, tr.current_premium, f"SHOCK_EXIT ({item['reason'][:40]})")
            elif action == "ignore":
                self.admin_notify_fn(f"✅ Shock ignored — holding `{tr.symbol if tr else sid}`.")

    # ------------------------------------------------------------------
    # Live Trade Monitoring (SL, TP1, TP2, Trail, 3:07 PM Hard Exit)
    # ------------------------------------------------------------------
    def _fetch_single_option_ltp(self, symbol: str, strike: float, option_type: str, expiry: str) -> Optional[float]:
        oc = self.nse.get_option_chain(symbol, expiry=expiry)
        if not oc:
            return None
        for r in (oc.get("records") or {}).get("data", []):
            if abs(float(r.get("strikePrice") or 0) - strike) < 0.01:
                leg = r.get(option_type)
                if isinstance(leg, dict):
                    ltp = float(leg.get("lastPrice") or 0)
                    if ltp > 0:
                        return ltp
        return None

    def monitor_active_trades(self) -> None:
        if not self.active_trades:
            return
        now = datetime.now(IST)
        if not self._is_market_open_day(now):
            return
        hhmm = (now.hour, now.minute)
        if not ((9, 16) <= hhmm <= (15, 29)):
            return

        _, self.nifty_regime, self.nifty_chg_pct = self.nse.get_india_vix_and_nifty()
        for tid in list(self.active_trades.keys()):
            tr = self.active_trades.get(tid)
            if not tr or tr.status != "OPEN":
                continue
            ltp = self._fetch_single_option_ltp(tr.symbol, tr.strike, tr.option_type, tr.expiry)
            if ltp is None:
                continue
            tr.current_premium = ltp
            tr.peak_premium = max(tr.peak_premium, ltp)

            nifty_delta = self.nifty_chg_pct - tr.nifty_entry_chg
            if (tr.option_type == "CE" and nifty_delta <= -NIFTY_SHOCK_PCT_THRESHOLD) or (
                tr.option_type == "PE" and nifty_delta >= NIFTY_SHOCK_PCT_THRESHOLD
            ):
                self._propose_admin_shock(tr, f"Sudden Nifty Reversal ({nifty_delta:+.2f}%)")

            if ltp <= tr.sl_premium:
                self._close_trade(tr, ltp, "SL_HIT")
                continue

            if tr.trail_stage == 0 and ltp >= tr.tp1_premium:
                tr.trail_stage = 1
                tr.sl_premium = tr.entry_premium
                self._save_state()
                self._broadcast_html_with_markup(
                    f"✅ <b>TP1 HIT — {html.escape(tr.symbol)} {int(tr.strike)}{tr.option_type}</b>\n"
                    f"• Live: ₹{ltp:.2f} (Entry ₹{tr.entry_premium:.2f}) | <b>SL Trailed to Cost ₹{tr.sl_premium:.2f}</b>"
                )
            elif tr.trail_stage == 1 and ltp >= tr.tp2_premium:
                tr.trail_stage = 2
                tr.sl_premium = tr.tp1_premium
                self._save_state()
                self._broadcast_html_with_markup(
                    f"🚀 <b>TP2 HIT — {html.escape(tr.symbol)} {int(tr.strike)}{tr.option_type}</b>\n"
                    f"• Live: ₹{ltp:.2f} | <b>SL Trailed to TP1 ₹{tr.sl_premium:.2f}</b> (Runner Mode ON)"
                )

            age_min = (time.time() - tr.opened_at_ts) / 60.0
            if age_min >= STRUCTURE_TIME_STOP_MINUTES and tr.trail_stage == 0 and ltp < tr.entry_premium * 1.03:
                self._close_trade(tr, ltp, "STRUCTURE_TIME_EXIT")
                continue

            if hhmm >= HARD_EXIT_HHMM:
                pnl_pct = ((ltp - tr.entry_premium) / max(tr.entry_premium, 0.1)) * 100.0
                if tr.dte_days >= BTST_MIN_DTE_DAYS and pnl_pct >= 25.0 and tr.btst_announced_date != self.daily_date_str:
                    tr.hold_mode = "BTST"
                    tr.btst_announced_date = self.daily_date_str
                    tr.sl_premium = max(tr.sl_premium, tr.entry_premium * 1.05)
                    self._save_state()
                    self._broadcast_html_with_markup(
                        f"🌙 <b>BTST CARRY — {html.escape(tr.symbol)} {int(tr.strike)}{tr.option_type}</b>\n"
                        f"• Live: ₹{ltp:.2f} ({pnl_pct:+.1f}%) | DTE: {tr.dte_days}d | Protected SL: ₹{tr.sl_premium:.2f}"
                    )
                else:
                    self._close_trade(tr, ltp, "EOD_307PM_EXIT")

    def _close_trade(self, tr: ActiveTrade, exit_prem: float, reason: str) -> None:
        tr.status = "CLOSED"
        tr.current_premium = exit_prem
        tr.close_reason = reason
        qty = tr.lot_size * tr.lots
        tr.pnl_inr = round((exit_prem - tr.entry_premium) * qty, 2)
        tr.pnl_pct = round(((exit_prem - tr.entry_premium) / max(tr.entry_premium, 0.1)) * 100.0, 2)
        self.active_trades.pop(tr.trade_id, None)
        self._save_state()
        self.brain.record_closed_trade(tr, self.nifty_regime)
        icon = "🟢" if tr.pnl_inr >= 0 else "🔴"
        self._broadcast_html_with_markup(
            f"{icon} <b>TRADE CLOSED — {html.escape(tr.symbol)} {int(tr.strike)}{tr.option_type}</b>\n"
            f"• Reason: <code>{html.escape(reason)}</code>\n"
            f"• Entry: ₹{tr.entry_premium:.2f} → Exit: ₹{exit_prem:.2f}\n"
            f"• Est. P&amp;L: <b>{tr.pnl_pct:+.1f}% (₹{tr.pnl_inr:+,.0f})</b>"
        )

    # ------------------------------------------------------------------
    # 4:10 PM IST Admin-Only AI Brain Audit
    # ------------------------------------------------------------------
    def run_410pm_admin_brain(self) -> None:
        report = self.brain.run_daily_410pm_learning()
        self.admin_notify_fn(report)


# ---------------------------------------------------------------------------
# Modular Bot Auditor Auto-Loader & Manual /sectors Positional-Arg Guard
# ---------------------------------------------------------------------------
_ORIG_SNIPER_INIT = FnOSniper.__init__


def _sniper_init_with_auditor(self: FnOSniper, *args: Any, **kwargs: Any) -> None:
    _ORIG_SNIPER_INIT(self, *args, **kwargs)
    self.auditor = None
    main_mod = sys.modules.get("__main__")
    if main_mod is not None and hasattr(main_mod, "run_sector_wave_radar_scan"):
        cur_sw = main_mod.run_sector_wave_radar_scan
        if not getattr(cur_sw, "_manual_pos_guard", False):
            def _sw_pos_guard(*sw_args: Any, **sw_kwargs: Any) -> Any:
                if len(sw_args) >= 4 and "force_report_chat_id" not in sw_kwargs:
                    return cur_sw(*sw_args[:3], force_report_chat_id=sw_args[3], **sw_kwargs)
                return cur_sw(*sw_args, **sw_kwargs)
            _sw_pos_guard._manual_pos_guard = True  # type: ignore[attr-defined]
            main_mod.run_sector_wave_radar_scan = _sw_pos_guard
    try:
        import bot_auditor  # type: ignore
        self.auditor = bot_auditor.attach(self)
    except Exception as exc:
        logger.debug("Optional bot_auditor not loaded: %s", exc)


FnOSniper.__init__ = _sniper_init_with_auditor  # type: ignore[method-assign]