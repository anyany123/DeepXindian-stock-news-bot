"""
ipo_analyzer.py — Institutional IPO Radar v4.2 (NSE Live Official IPO API + Tavily Deep Web)
--------------------------------------------------------------------------------------------
Host target: Bot-Hosting.net (Python 3.11, 256MB RAM)
Dependencies: stdlib + requests + google-genai (already in requirements.txt)
Env Variable Required: TAVILY_API_KEY (Free 1,000 credits/month at https://app.tavily.com — no card)

v4.2 Hybrid Exchange + Deep Web Architecture (₹0 FREE, Verified HTTP 200 on Bot-Hosting.net):
1. NSE Official Live Open IPOs (`/api/ipo-current-issue`):
   - Real-time exchange-verified open IPO list. When NSE returns `200 []`, ZERO stale/closed
     buttons are ever shown (eliminates yesterday's closed IPO bug permanently).
2. NSE Official Zero-Delay Subscription Book (`/api/ipo-detail?symbol=...&series=...`):
   - Pulls exact live exchange QIB / FII / DII / NII (bNII/sNII) / Retail / Total `bidDetails`
     with ZERO indexing delay — completely solves the Day-3 2:30 PM QIB surge lag!
3. Admin NSE Block Alert (1h anti-spam cooldown):
   - If NSE blocks (HTTP 403/401/429) or fails on any IPO endpoint, sends an immediate
     Admin-only Telegram alert while seamlessly switching to Tavily + IST RSS backup.
4. Tavily Deep Web Search (4 Parallel Calls = 6 credits/IPO):
   - Extracts Anchor Book (Domestic MF names & ₹ Cr), Peak-to-Current GMP, RHP 3-Year
     Revenue/PAT/CFO/D-E/Receivables, Peer P/Es, and recent listing Twin Pattern.
5. Exact User Setup v2.0 (8 Pillars / 100 + Rule A Studds Trap -15 + Rule B Flipper-Vacuum)
   with Pillar-7 direction lock, exact sum check, and clean Indian Hinglish sanitizer.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
from urllib.parse import quote_plus, urlparse

import requests
from google import genai
from google.genai import types

logger = logging.getLogger("ipo_analyzer")
IST = timezone(timedelta(hours=5, minutes=30))

IPO_CACHE_FILE = os.getenv("IPO_CACHE_FILE", "ipo_cache.json")
IPO_BROADCAST_LOG = os.getenv("IPO_BROADCAST_LOG", "ipo_broadcast_log.json")
CACHE_VERSION = "v4.2"
CACHE_TTL_SECONDS = 5 * 3600  # 5 hours
NSE_BLOCK_ALERT_COOLDOWN_SEC = 3600  # Max 1 Admin NSE block alert per hour
TELEGRAM_SAFE_LIMIT = 3850

HTTP_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

SEBI_DISCLAIMER = (
    "⚠️ *Disclaimer:* Educational institutional research based on public RHP/market data — "
    "NOT SEBI-registered investment advice. Consult a SEBI-registered advisor before investing."
)

# ---------------------------------------------------------------------------
# Exact Verbatim User Setup v2.0 Prompt + Strict Forensic Calibration (v4.2)
# ---------------------------------------------------------------------------
EXACT_USER_IPO_V2_PROMPT = """Act as an elite Institutional IPO Analyst and Quantitative Strategist specializing in the Indian Stock Market (NSE/BSE).

I am giving you the name of an upcoming/live Indian IPO: **{ipo_name}**
Current IST Date/Time: {now_ist}

=== VERIFIED LIVE RESEARCH DOSSIER (NSE OFFICIAL EXCHANGE + TAVILY DEEP WEB) ===
{verified_dossier}
================================================================================

STRICT ANTI-HALLUCINATION & BRUTAL SCORING CALIBRATION RULES:
- Use ONLY exact verified numbers from the dossier above (Issue Price ₹, Size ₹ Cr, Fresh vs OFS %, Anchor ₹ Cr & Domestic MF names/%, Total/QIB/NII/bNII/sNII/Retail x, Latest GMP ₹ & % + Peak GMP & % crash/rise, FY24–FY26 Revenue/PAT/CFO/Debt-Equity/Receivables/RHP audit notes, Pre/Post P/E vs named Indian peers, Nifty/SmallCap move, and recent Indian IPO listing outcomes).
- EXCHANGE PRIORITY RULE (CRITICAL): If `[OFFICIAL_NSE_LIVE_SUBSCRIPTION_BOOK]` is present in the dossier, ALWAYS use its exact QIB / NII (bNII/sNII) / Retail / Total subscription figures as the 100% authoritative real-time exchange truth over any older news articles! Otherwise, if multiple subscription snapshots appear (Day 1 vs Day 2 vs Day 3 final), ALWAYS use the LATEST / HIGHEST Day-3 closing figures.
- ZERO PLACEHOLDER RULE: NEVER output raw template tokens like `<X>x`, `<Y%>`, `<Z>`, or `<A>`. If a sub-split like bNII/sNII is not disclosed in the dossier, simply omit the parentheses or write `(bNII/sNII split N/A)`.
- SCORING DIRECTION LOCK (CRITICAL): For ALL 8 pillars, a HIGHER score ALWAYS means BETTER / SAFER fundamentals and a LOWER score ALWAYS means WORSE / RISKIER.
  * For Pillar 7 (Financial Hygiene & RHP): 9–10/10 = spotless positive cash flows, low debt, clean RHP; 1–3/10 = severe red flags, negative CFO, high debt/receivables. NEVER give 7–10/10 when listing severe red flags!
  * Your `FINAL ADJUSTED SCORE` MUST equal the EXACT mathematical sum of your 8 pillar scores minus Rule A penalty (-15 if triggered). Double-check your addition before outputting!
- BRUTAL SCORING CALIBRATION (DO NOT INFLATE SCORES):
  * If QIB Ex-Anchor < 2x while NII > 10x (QIB/HNI ratio < 0.25x = pure HNI/Retail flipper trap), Pillar 2 MUST be <= 7/20.
  * If Latest GMP is < 3% of issue price OR crashed > 50% from peak GMP, Pillar 4 MUST be <= 3/10.
  * If FY26 P/E is > 2x listed peers with flat/falling revenue or PAT and no monopoly moat, Pillar 5 MUST be <= 4/10.
  * If FY26 Operating Cash Flow (CFO) is negative OR Debt/Equity > 1.5x OR RHP audit/bank-statement mismatches exist, Pillar 7 MUST be <= 3/10.
  * If Nifty/SmallCap is falling AND recent low-QIB IPOs slipped below issue price (Twin Pattern), Pillar 8 MUST be <= 2/5.
  * Final Score < 55 = STRICT AVOID. Do NOT give APPLY when QIB < 2x and GMP < 5%!
- LANGUAGE RULE: Write in sharp, brutally honest Indian **Hinglish** (Hindi + English ONLY — never use non-Hindi words like "Jangan", use "Mat apply karo" / "Bilkul avoid karo").
- NEVER write vague textbook fluff ("decent institutional participation", "moderate range", "healthy traction").
- If the IPO is **ALREADY LISTED**, use the verified Live CMP and give Issue vs Listing vs Live CMP + **Target Price 1, Target Price 2 & Strict Stop-Loss (₹)** + Deep Peer P/E & Cash Flow forensic breakdown.

Evaluate this IPO strictly on the following 8 Institutional Pillars (Base 100 Points) plus the 2 Backtested Override Rules. Do not give generic textbook advice—be brutally honest, data-backed, and flag hidden traps.

### SCORING MATRIX (100 BASE POINTS):

1. **Anchor Book Quality (20 Marks):**
   - Check the exact Anchor list. What % went to top Domestic Mutual Funds (SBI, HDFC, ICICI, Nippon, Kotak, ABSL, Bandhan, etc.) and marquee Long-only FIIs vs unknown offshore funds/AIFs?
   - If there is NO Anchor book, score 0/20.
   - Score out of 20.

2. **Live Subscription Quality & QIB/HNI Ratio (20 Marks):**
   - Fetch live/final QIB, bHNI, sHNI, and Retail subscription.
   - Check actual QIB quota size (flag optical illusions like a 1% QIB quota).
   - Check if QIB > HNI and whether Day-3 institutional surge is genuine or just an HNI/Retail trap.
   - Score out of 20.

3. **Free-Float & Supply-Demand Math (15 Marks):**
   - Calculate approximate Day-1 tradable float (Total Issue minus 30-day & 90-day Anchor lock-in).
   - Assess whether the issue size is too heavy (> ₹3,000 Cr = listing pop capped) or tight enough (< ₹300 Cr) to trigger a supply squeeze.
   - Score out of 15.

4. **GMP Trajectory & Reality Check (10 Marks):**
   - Fetch today's GMP AND the 5-day/peak-to-current GMP trend (Rising, Flat, or Falling?).
   - Calculate the exact % drop from peak GMP if it is falling. Flag if GMP is artificially inflated or collapsing despite high subscription.
   - Score out of 10.

5. **Valuation, Growth & Scarcity Premium (10 Marks):**
   - Compare P/E, EV/EBITDA, P/B, and RoNW with listed Indian peers.
   - Check if a high P/E is justified by >25–30% revenue/PAT growth or a true monopoly/scarcity moat (or if a low P/E is a value trap with shrinking profits/order book).
   - Score out of 10.

6. **Issue Structure & Promoter/PE Intent (10 Marks):**
   - Break down exact Fresh Issue % vs OFS %.
   - Check objects of the issue (Capex/Debt reduction = Positive; 100% OFS / Promoter or PE exit at peak valuation = Negative).
   - Score out of 10.

7. **Financial Hygiene & RHP Red Flags (10 Marks — Higher = Cleaner, Lower = Red Flags):**
   - Check 3-year Revenue, PAT, EBITDA margin consistency, and Operating Cash Flow (OCF).
   - Flag pre-IPO profit spikes (window dressing), negative OCF, ballooning receivables/debt, related-party buyouts, SEBI observations, or major contingent liabilities.
   - Score out of 10 (1–3/10 if severe red flags; 8–10/10 only if spotless).

8. **Market Regime & Sector Sentiment (5 Marks):**
   - Check current Nifty 50 / Nifty Midcap trend and how the last 3–5 Indian IPOs (especially in the same sector) listed.
   - Score out of 5.

---

### BACKTESTED v2.0 OVERRIDE RULES (MANDATORY CHECK):

- **Rule A — The "Studds Trap" Override (-15 Penalty):**
  If the IPO is **100% OFS (or >85% OFS)** AND **GMP has fallen >40% from its peak**, apply an automatic **-15 points penalty** to the Final Score—even if QIB subscription is 50x–150x+. Explicitly flag this as a High-Subscription Listing Trap.

- **Rule B — The "Flipper-Vacuum" Check (Secondary Market Watch):**
  If **NII/HNI subscription is < 1x**, **Fresh Issue is > 80%**, AND the company is a **mass-recall Household Consumer Brand**, DO NOT dismiss it purely on low subscription or negative P/E. Because there are virtually no leveraged HNI flippers to dump on Day 1, secondary market retail FOMO can trigger a surprise pop. Tag it as **"LISTING-DAY SECONDARY MARKET WATCH"** instead of a blind Strict Avoid.

---

### REQUIRED OUTPUT FORMAT (USE EXACT MARKERS `===PAGE1_START===` AND `===PAGE2_START===` FOR CLEAN TELEGRAM 2-PAGE SPLIT):

===PAGE1_START===
🎯 *IPO INSTITUTIONAL RADAR — {ipo_name}*
• *Stage & Dates:* Exact stage, bidding/allotment/listing dates, Issue Price ₹ & Size ₹ Cr

📌 *Live / Final Snapshot:*
• *Total:* [value]x | *QIB:* [value]x | *NII:* [value]x (bNII/sNII if disclosed) | *Retail:* [value]x
• *Latest GMP:* ₹[value] ([%]) | Implied: ₹[value] | *Trend:* Peak ₹[value] se [%] / Flat / Rising

🏆 *FINAL ADJUSTED SCORE:* **XX / 100**
• *Override Rules Check:* Rule A (Studds Trap): Triggered -15 / Not Triggered + exact reason | Rule B (Flipper-Vacuum): Triggered / Not Triggered
• *Final Verdict:* **STRONG APPLY (Listing + Hold) / APPLY (Listing Gain Only) / LISTING-DAY SECONDARY MARKET WATCH / RISKY (High-Risk Traders Only) / STRICT AVOID** — Crisp Indian Hinglish action plan + exact ₹ exit/target zone & strict ₹ Stop-Loss

📈 *Dual Prediction:*
• *Listing Day Pop Probability:* High / Medium / Flat / Negative (exact % range & ₹ range)
• *Post-Listing 4–5 Day & 1-Month Momentum:* High / Medium / Low (State if Groww/Lenskart flat-open + institutional accumulation candidate)

🚩 *Red Flags & Hidden Traps:*
• Sharp data-backed bullet 1 (e.g. Twin Pattern with recent listing)
• Sharp data-backed bullet 2 (e.g. QIB/HNI imbalance & Day-1 flipper overhang)
• Sharp data-backed bullet 3 (e.g. CFO/debt/receivables/profit spike/tariff risk)

===PAGE2_START===
📊 *1. SCORECARD — {ipo_name} (100 BASE POINTS):*
1. *Anchor Book Quality (X/20):* exact ₹ Cr, anchor count, % & names of Domestic MFs vs AIFs/FIIs
2. *Live Subscription & QIB/HNI (X/20):* exact final Total/QIB/bNII/sNII/Retail + QIB/HNI ratio
3. *Free-Float & Supply Math (X/15):* Issue minus Anchor = Day-1 float ₹ Cr + flipper vs QIB math
4. *GMP Trajectory & Reality (X/10):* Latest ₹ GMP + peak date & exact % drop/rise
5. *Valuation, Growth & Scarcity (X/10):* Pre/Post P/E vs named Indian peers with exact P/E + growth
6. *Issue Structure & Intent (X/10):* Fresh % vs OFS %, promoter holding %, capex/debt objects
7. *Financial Hygiene & RHP (X/10):* 3-yr Rev/PAT/CFO, CFO/EBITDA %, D/E, receivables, RHP notes (1–3/10 if red flags!)
8. *Market Regime & Sector (X/5):* Nifty/SmallCap move + exact last 2–3 IPO listing outcomes
"""


# ---------------------------------------------------------------------------
# IPO Analyzer Engine (v4.2 — NSE Live IPO API + Tavily Deep Web + Admin Block Alert)
# ---------------------------------------------------------------------------
class IPOAnalyzer:
    NSE_BASE = "https://www.nseindia.com"
    NSE_IPO_REFERER = "https://www.nseindia.com/market-data/all-upcoming-issues-ipo"

    def __init__(
        self,
        gemini_api_key: Optional[str] = None,
        broadcast_fn: Optional[Callable[[str, Optional[dict]], None]] = None,
        admin_notify_fn: Optional[Callable[[str], None]] = None,
        gemini_api_keys: Optional[List[str]] = None,
        models: Optional[List[str]] = None,
    ):
        keys: List[str] = []
        if gemini_api_keys:
            keys.extend(k.strip() for k in gemini_api_keys if k and k.strip())
        if gemini_api_key and gemini_api_key.strip() not in keys:
            keys.insert(0, gemini_api_key.strip())
        raw_env_keys = ",".join([
            os.getenv("GEMINI_API_KEYS", ""),
            os.getenv("GEMINI_API_KEY", ""),
            os.getenv("GEMINI_API_KEY_2", ""),
        ])
        for k in raw_env_keys.split(","):
            ks = k.strip()
            if ks and ks not in keys:
                keys.append(ks)

        self.keys: List[str] = keys
        self.clients: List[genai.Client] = [genai.Client(api_key=k) for k in keys]
        self.tavily_api_key: str = os.getenv("TAVILY_API_KEY", "").strip()

        candidate_models = [
            os.getenv("IPO_GEMINI_MODEL", ""),
            os.getenv("FALLBACK_MODEL", "gemini-3.8-flash"),
            "gemini-3.8-flash",
            os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite"),
            "gemini-3.5-flash-lite",
        ] + list(models or [])

        cleaned_models: List[str] = []
        for m in candidate_models:
            ms = (m or "").strip()
            if ms and ms not in cleaned_models and "image" not in ms.lower():
                cleaned_models.append(ms)
        self.models: List[str] = cleaned_models
        self._dead_models: Set[str] = set()

        self.broadcast = broadcast_fn
        self.admin_notify = admin_notify_fn
        self.lock = threading.Lock()
        self.cache: Dict[str, Dict[str, Any]] = self._load_json(IPO_CACHE_FILE, {})
        self.broadcast_log: Dict[str, str] = self._load_json(IPO_BROADCAST_LOG, {})
        self._live_list_cache: Tuple[float, str, List[Dict[str, str]]] = (0.0, "", [])
        self.awaiting_ipo_input: Dict[int, float] = {}

        # Dedicated thread-safe NSE session for live IPO APIs
        self._nse_lock = threading.Lock()
        self._nse_session = requests.Session()
        self._nse_session.headers.update({
            "User-Agent": HTTP_UA,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": self.NSE_IPO_REFERER,
        })
        self._nse_cookie_ts = 0.0
        self._nse_dir_cache: Tuple[float, List[Dict[str, str]]] = (0.0, [])
        self._last_nse_alert_ts = 0.0
        self.last_nse_error: str = ""

    @staticmethod
    def _load_json(path: str, default: Any) -> Any:
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                pass
        return default

    def _save_json(self, path: str, data: Any) -> None:
        with self.lock:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            os.replace(tmp, path)

    @staticmethod
    def _ipo_key(name: str) -> str:
        clean = re.sub(r"[^a-z0-9]+", "_", name.lower().strip()).strip("_")
        return hashlib.md5(clean.encode("utf-8")).hexdigest()[:10]

    def _notify_nse_block(self, path: str, reason: str) -> None:
        """Alerts Admin Telegram if NSE blocks or errors on IPO endpoints (max 1 alert/hour)."""
        now = time.time()
        with self.lock:
            if now - self._last_nse_alert_ts < NSE_BLOCK_ALERT_COOLDOWN_SEC:
                return
            self._last_nse_alert_ts = now
        logger.warning("IPO Radar NSE block/error on %s: %s", path, reason)
        if self.admin_notify:
            try:
                self.admin_notify(
                    f"⚠️ *IPO Radar NSE Block / Error Alert*\n"
                    f"• Endpoint: `{path}`\n"
                    f"• Reason: `{reason}`\n"
                    f"• Auto-Backup: Tavily Deep Web + IST RSS active hai."
                )
            except Exception:
                pass

    # ----- Official NSE Live IPO Client (Zero Delay, ₹0 Free) -----
    def _ensure_nse_cookies(self) -> None:
        now = time.time()
        with self._nse_lock:
            if now - self._nse_cookie_ts > 240:
                try:
                    self._nse_session.get(self.NSE_BASE, timeout=4.5)
                    self._nse_session.get(self.NSE_IPO_REFERER, timeout=4.5)
                    self._nse_cookie_ts = time.time()
                except Exception:
                    pass

    def _nse_get_json(self, path: str, timeout: float = 5.0) -> Optional[Any]:
        self._ensure_nse_cookies()
        url = f"{self.NSE_BASE}{path}"
        last_err = ""
        for attempt in range(2):
            try:
                with self._nse_lock:
                    r = self._nse_session.get(url, timeout=timeout)
                if r.status_code == 200:
                    self.last_nse_error = ""
                    return r.json()
                last_err = f"HTTP {r.status_code}"
                if r.status_code in (401, 403) and attempt == 0:
                    with self._nse_lock:
                        self._nse_cookie_ts = 0.0
                    self._ensure_nse_cookies()
            except Exception as exc:
                last_err = str(exc)[:100]
                logger.debug("NSE IPO fetch error %s: %s", path, exc)

        if last_err:
            self.last_nse_error = last_err
            self._notify_nse_block(path, last_err)
        return None

    @staticmethod
    def _parse_nse_date(raw: str) -> Optional[datetime]:
        s = (raw or "").strip()
        for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d %b %Y"):
            try:
                return datetime.strptime(s, fmt)
            except Exception:
                continue
        return None

    def _get_nse_ipo_directory(self) -> List[Dict[str, str]]:
        """Caches current + upcoming + past NSE IPO symbols for exact `/api/ipo-detail` lookup."""
        ts, rows = self._nse_dir_cache
        if rows and (time.time() - ts) < 900:
            return rows

        merged: List[Dict[str, str]] = []
        seen: Set[str] = set()
        for ep in (
            "/api/ipo-current-issue",
            "/api/all-upcoming-issues?category=ipo",
            "/api/ipo-past-issues",
        ):
            data = self._nse_get_json(ep, timeout=5.0)
            items = data if isinstance(data, list) else (data.get("data", []) if isinstance(data, dict) else [])
            for row in items:
                if not isinstance(row, dict):
                    continue
                sym = str(row.get("symbol") or "").strip().upper()
                if not sym or sym in seen:
                    continue
                seen.add(sym)
                merged.append({
                    "symbol": sym,
                    "series": str(row.get("series") or "EQ").strip().upper(),
                    "companyName": str(row.get("companyName") or sym).strip(),
                    "issueStartDate": str(row.get("issueStartDate") or "").strip(),
                    "issueEndDate": str(row.get("issueEndDate") or "").strip(),
                    "priceRange": str(row.get("issuePrice") or row.get("priceRange") or "").strip(),
                    "status": str(row.get("status") or "").strip(),
                })
        if merged:
            self._nse_dir_cache = (time.time(), merged)
        return merged

    def _resolve_nse_ipo_symbol(self, ipo_name: str, known_symbol: str = "", known_series: str = "EQ") -> Tuple[str, str, Dict[str, str]]:
        if known_symbol:
            return known_symbol.upper(), (known_series or "EQ").upper(), {}

        target = re.sub(r"\b(ipo|ltd|limited|india|industries|technologies|private)\b", " ", ipo_name, flags=re.I)
        target_tokens = [t for t in re.findall(r"[a-z0-9]+", target.lower()) if len(t) >= 2]
        raw_upper = ipo_name.strip().upper()

        directory = self._get_nse_ipo_directory()
        best_row: Optional[Dict[str, str]] = None
        best_score = 0
        for row in directory:
            sym = row["symbol"]
            cname = row["companyName"].lower()
            if raw_upper == sym:
                return sym, row["series"], row
            if target_tokens:
                hits = sum(1 for tok in target_tokens if tok in cname or tok == sym.lower())
                if hits > best_score and hits >= max(1, len(target_tokens) - 1):
                    best_score = hits
                    best_row = row
        if best_row:
            return best_row["symbol"], best_row["series"], best_row
        return "", "EQ", {}

    def _fetch_nse_live_subscription(self, ipo_name: str, known_symbol: str = "", known_series: str = "EQ") -> str:
        """
        Pulls ZERO-DELAY official NSE bid book (`/api/ipo-detail?symbol=...&series=...`).
        Returns formatted institutional subscription block if found on NSE, else "".
        """
        sym, series, meta_row = self._resolve_nse_ipo_symbol(ipo_name, known_symbol, known_series)
        if not sym:
            return ""

        detail = self._nse_get_json(f"/api/ipo-detail?symbol={quote_plus(sym)}&series={quote_plus(series)}", timeout=5.5)
        if not isinstance(detail, dict):
            return ""

        bid_details = detail.get("bidDetails") or []
        if not isinstance(bid_details, list) or not bid_details:
            return ""

        lines = [
            f"NSE Official Symbol: {sym} ({series}) | Company: {meta_row.get('companyName') or detail.get('companyName') or ipo_name}",
        ]
        if meta_row.get("issueStartDate") or meta_row.get("issueEndDate"):
            lines.append(
                f"Official NSE Dates: {meta_row.get('issueStartDate', '?')} to {meta_row.get('issueEndDate', '?')} | "
                f"Price Band: {meta_row.get('priceRange', 'N/A')} | Status: {meta_row.get('status', 'N/A')}"
            )

        lines.append("Official NSE Live/Final Category Subscription Book (Zero-Delay Exchange Data):")
        for row in bid_details:
            if not isinstance(row, dict):
                continue
            cat = str(row.get("category") or "").strip()
            times_raw = row.get("noOfTime")
            offered = str(row.get("noOfSharesOffered") or "").strip()
            bid = str(row.get("noOfsharesBid") or "").strip()
            if not cat:
                continue
            try:
                t_val = f"{float(times_raw):.2f}x" if times_raw not in (None, "", "-") else "N/A"
            except Exception:
                t_val = str(times_raw)
            lines.append(f"  - {cat}: {t_val} (Offered: {offered} | Bid: {bid})")

        return "\n".join(lines)

    # ----- Tavily Deep Search Client (1,000 Free Credits/Month) -----
    def _tavily_search(
        self,
        query: str,
        search_depth: str = "basic",
        max_results: int = 6,
        time_range: Optional[str] = None,
    ) -> Tuple[str, int]:
        api_key = self.tavily_api_key or os.getenv("TAVILY_API_KEY", "").strip()
        if not api_key:
            return "", 0
        payload: Dict[str, Any] = {
            "query": query,
            "search_depth": search_depth,
            "max_results": max_results,
            "include_answer": True,
        }
        if time_range:
            payload["time_range"] = time_range

        try:
            r = requests.post(
                "https://api.tavily.com/search",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                json=payload,
                timeout=12.0,
            )
            if r.status_code != 200:
                logger.warning("Tavily HTTP %s for '%s': %s", r.status_code, query[:45], r.text[:140])
                return "", 0
            data = r.json()
            lines: List[str] = []
            ans = (data.get("answer") or "").strip()
            if ans:
                lines.append(f"SUMMARY: {ans}")
            results = data.get("results") or []
            for item in results:
                title = (item.get("title") or "").strip()
                url = (item.get("url") or "").strip()
                content = re.sub(r"\s+", " ", (item.get("content") or "")).strip()
                dom = urlparse(url).netloc if url else ""
                if content:
                    lines.append(f"- [{dom}] {title} :: {content[:900]}")
            return "\n".join(lines), len(results)
        except Exception as exc:
            logger.warning("Tavily search error (%s): %s", query[:45], exc)
            return "", 0

    def _fetch_tavily_deep_dossier(self, ipo_name: str) -> Tuple[str, int]:
        """
        4 Parallel Tavily Deep Searches (total 6 credits = ~165 free full IPO reports/month):
        1. Final Day-3 Subscription (QIB/bNII/sNII/Retail) + Anchor Book (₹ Cr, Domestic MFs) [advanced = 2 cr]
        2. Live GMP, Peak GMP, 5-day trend, Issue Price/Size/Dates [basic = 1 cr]
        3. RHP 3-Year Financials (Revenue/PAT/CFO/D-E/Receivables/Audit notes) & Peer P/E [advanced = 2 cr]
        4. Recent Indian IPO listings this week (Twin Pattern check) [basic = 1 cr]
        """
        base = re.sub(r"\bipo\b", "", ipo_name, flags=re.I).strip() or ipo_name.strip()
        tasks = [
            (
                "SUBSCRIPTION_AND_ANCHOR",
                f"{base} IPO final day 3 subscription status QIB bNII sNII retail anchor investors mutual fund chittorgarh",
                "advanced",
                6,
                "month",
            ),
            (
                "GMP_AND_ISSUE_DETAILS",
                f"{base} IPO GMP today peak grey market premium issue price size fresh OFS dates investorgain",
                "basic",
                6,
                "month",
            ),
            (
                "RHP_FINANCIALS_AND_PEERS",
                f"{base} IPO RHP financials revenue PAT operating cash flow debt equity receivables PE ratio peers review",
                "advanced",
                6,
                None,
            ),
            (
                "RECENT_IPO_LISTINGS_TWIN",
                "India mainboard IPO listing today below issue price QIB NII subscription",
                "basic",
                5,
                "week",
            ),
        ]

        sections: List[str] = []
        total_results = 0
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = {
                ex.submit(self._tavily_search, q, depth, mx, tr): lbl
                for lbl, q, depth, mx, tr in tasks
            }
            for fut in as_completed(futs):
                lbl = futs[fut]
                txt, cnt = fut.result()
                if txt and cnt > 0:
                    total_results += cnt
                    sections.append(f"[TAVILY_{lbl}]\n{txt}")

        return "\n\n".join(sections), total_results

    # ----- Live Yahoo Finance Market Regime + Listed CMP (0 Credits) -----
    @staticmethod
    def _fetch_yahoo_index_snapshot() -> str:
        indices = [
            ("Nifty 50", "^NSEI"),
            ("Sensex", "^BSESN"),
            ("Nifty Midcap 100", "^CRSMID"),
            ("Nifty Smallcap 100", "^CNXSC"),
        ]
        out: List[str] = []
        for label, sym in indices:
            try:
                r = requests.get(
                    f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(sym)}?interval=1d&range=5d",
                    headers={"User-Agent": HTTP_UA},
                    timeout=4.0,
                )
                if r.status_code != 200:
                    continue
                res = (r.json().get("chart", {}).get("result") or [None])[0]
                if not res:
                    continue
                meta = res.get("meta") or {}
                p = float(meta.get("regularMarketPrice") or 0.0)
                prev = float(meta.get("chartPreviousClose") or meta.get("previousClose") or p)
                if p > 0:
                    pct = ((p - prev) / prev * 100.0) if prev else 0.0
                    out.append(f"{label}: {p:,.2f} ({pct:+.2f}%)")
            except Exception:
                continue
        return " | ".join(out)

    @staticmethod
    def _fetch_live_listed_quote(ipo_name: str) -> str:
        q = re.sub(r"\b(ipo|ltd|limited|india|industries)\b", " ", ipo_name, flags=re.I)
        q = re.sub(r"\s+", " ", q).strip() or ipo_name.strip()
        try:
            r = requests.get(
                f"https://query1.finance.yahoo.com/v1/finance/search?q={quote_plus(q)}&quotesCount=5&newsCount=0",
                headers={"User-Agent": HTTP_UA},
                timeout=4.5,
            )
            if r.status_code != 200:
                return ""
            matched_sym = ""
            matched_name = ""
            for item in r.json().get("quotes", []):
                sym = str(item.get("symbol", ""))
                if sym.endswith(".NS") or sym.endswith(".BO"):
                    matched_sym = sym
                    matched_name = str(item.get("longname") or item.get("shortname") or sym)
                    break
            if not matched_sym:
                return ""

            r2 = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{quote_plus(matched_sym)}?interval=1d&range=5d",
                headers={"User-Agent": HTTP_UA},
                timeout=4.5,
            )
            if r2.status_code != 200:
                return ""
            res = (r2.json().get("chart", {}).get("result") or [None])[0]
            if not res:
                return ""
            meta = res.get("meta") or {}
            cmp_p = float(meta.get("regularMarketPrice") or 0.0)
            if cmp_p <= 0:
                return ""
            prev_c = float(meta.get("chartPreviousClose") or meta.get("previousClose") or cmp_p)
            pct = ((cmp_p - prev_c) / prev_c * 100.0) if prev_c else 0.0
            d_hi = float(meta.get("regularMarketDayHigh") or cmp_p)
            d_lo = float(meta.get("regularMarketDayLow") or cmp_p)
            w52_hi = float(meta.get("fiftyTwoWeekHigh") or 0.0)
            w52_lo = float(meta.get("fiftyTwoWeekLow") or 0.0)
            vol = int(meta.get("regularMarketVolume") or 0)
            return (
                f"VERIFIED LIVE EXCHANGE QUOTE (use only if already listed): "
                f"{matched_name} ({matched_sym}) | Live CMP: ₹{cmp_p:,.2f} ({pct:+.2f}%) | "
                f"Day Range: ₹{d_lo:,.2f}–₹{d_hi:,.2f} | 52W Range: ₹{w52_lo:,.2f}–₹{w52_hi:,.2f} | "
                f"Volume: {vol:,}."
            )
        except Exception:
            return ""

    # ----- Backup Strict IST Calendar-Day RSS (ONLY if NSE API fails) -----
    @staticmethod
    def _fetch_fresh_rss_items(query: str, max_age_hours: int = 36, limit: int = 12) -> List[Tuple[str, datetime]]:
        url = f"https://news.google.com/rss/search?q={quote_plus(query + ' when:2d')}&hl=en-IN&gl=IN&ceid=IN:en"
        items: List[Tuple[str, datetime]] = []
        now_utc = datetime.now(timezone.utc)
        try:
            r = requests.get(url, headers={"User-Agent": HTTP_UA}, timeout=5.5)
            if r.status_code != 200:
                return []
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:limit]:
                title = (item.findtext("title") or "").strip()
                pub_raw = (item.findtext("pubDate") or "").strip()
                if not title or not pub_raw:
                    continue
                try:
                    pub_dt = parsedate_to_datetime(pub_raw)
                    if pub_dt.tzinfo is None:
                        pub_dt = pub_dt.replace(tzinfo=timezone.utc)
                    age_hrs = (now_utc - pub_dt).total_seconds() / 3600.0
                    if age_hrs > max_age_hours or age_hrs < -2:
                        continue
                    items.append((title, pub_dt.astimezone(IST)))
                except Exception:
                    continue
        except Exception:
            pass
        return items

    # ----- Single Clean Standard Gemini Scoring Call (No 429 Search Quota Burn) -----
    def _call_gemini_score(self, prompt: str, temperature: float = 0.05) -> str:
        if not self.clients:
            raise RuntimeError("GEMINI_API_KEY not configured for IPOAnalyzer.")

        cfg = types.GenerateContentConfig(temperature=temperature)
        errors: List[str] = []
        active_models = [m for m in self.models if m not in self._dead_models]

        for ci, client in enumerate(self.clients):
            for model in active_models:
                if model in self._dead_models:
                    continue
                try:
                    resp = client.models.generate_content(
                        model=model,
                        contents=prompt,
                        config=cfg,
                    )
                    txt = (getattr(resp, "text", "") or "").strip()
                    if txt:
                        return txt
                except Exception as exc:
                    err_msg = str(exc)
                    if "404" in err_msg or "NOT_FOUND" in err_msg:
                        self._dead_models.add(model)
                    err_s = f"[k{ci}/{model}]: {err_msg[:90]}"
                    errors.append(err_s)
                    logger.warning("IPO Gemini score %s", err_s)
                    continue

        raise RuntimeError("Gemini scoring failed on all keys/models: " + " | ".join(errors[:2]))

    # ----- Live Open IPO Discovery (1. NSE Official API -> 2. Fallback RSS ONLY on NSE error) -----
    def get_live_open_ipos(self, force_refresh: bool = False) -> List[Dict[str, str]]:
        now_ist = datetime.now(IST)
        today_ist = now_ist.date()
        # Cache key auto-invalidates on date change OR crossing 5:00 PM IST bidding close
        bucket_key = f"{today_ist.isoformat()}_{'post5' if now_ist.hour >= 17 else 'pre5'}"
        ts, cached_bucket, cached_items = self._live_list_cache
        if not force_refresh and cached_bucket == bucket_key and (time.time() - ts) < 600:
            return cached_items

        # 1. PRIMARY: Official NSE `/api/ipo-current-issue` (Zero Stale Buttons!)
        nse_data = self._nse_get_json("/api/ipo-current-issue", timeout=5.0)
        if isinstance(nse_data, list):
            found: List[Dict[str, str]] = []
            for row in nse_data:
                if not isinstance(row, dict):
                    continue
                series = str(row.get("series") or "EQ").strip().upper()
                if series not in ("EQ", "SME", ""):
                    continue
                status = str(row.get("status") or "").strip().lower()
                if status and status not in ("active", "open", "upcoming"):
                    continue
                sym = str(row.get("symbol") or "").strip().upper()
                cname = str(row.get("companyName") or sym).strip()
                end_raw = str(row.get("issueEndDate") or "").strip()
                end_dt = self._parse_nse_date(end_raw)

                if end_dt:
                    if end_dt.date() < today_ist:
                        continue
                    if end_dt.date() == today_ist and now_ist.hour >= 17:
                        continue
                    stage = "CLOSING_TODAY" if end_dt.date() == today_ist else "OPEN"
                    close_str = end_dt.strftime("%Y-%m-%d")
                else:
                    stage = "OPEN"
                    close_str = today_ist.strftime("%Y-%m-%d")

                label_name = f"{cname} [SME]" if series == "SME" else cname
                found.append({
                    "name": label_name,
                    "symbol": sym,
                    "series": series or "EQ",
                    "stage": stage,
                    "close_date": close_str,
                })
                if len(found) >= 6:
                    break

            self._live_list_cache = (time.time(), bucket_key, found)
            return found

        # 2. BACKUP (ONLY if NSE API itself was unreachable/blocked): Strict IST RSS
        found_rss: List[Dict[str, str]] = []
        yesterday_ist = today_ist - timedelta(days=1)
        is_weekday = now_ist.weekday() < 5
        after_bidding_close = now_ist.hour >= 17

        try:
            entries = self._fetch_fresh_rss_items(
                "India mainboard IPO subscription open Day 1 OR Day 2 OR Day 3",
                max_age_hours=36,
                limit=15,
            )
            seen: Set[str] = set()
            for title, pub_ist in entries:
                if re.search(
                    r"allotment|listed|debut|listing\s+today|closed\s+on|closes\s+with|"
                    r"subscription\s+ends|bidding\s+ends|subscribed\s+[\d.]+x\s+on\s+final\s+day|"
                    r"gmp\s+before\s+listing|ahead\s+of\s+listing",
                    title,
                    re.I,
                ):
                    continue
                m = re.search(r"^([A-Z][A-Za-z0-9&\-\s]{2,34}?)\s+IPO\b", title)
                if not m:
                    continue
                nm = m.group(1).strip(" -:|,")
                if len(nm) < 3 or nm.lower() in seen or any(
                    w in nm.lower() for w in ("upcoming", "india", "new", "best", "top", "sme", "mainboard")
                ):
                    continue

                pub_date = pub_ist.date()
                is_day3 = bool(re.search(r"day\s*3|final\s*day|last\s*day|closes\s*today|closing\s*today", title, re.I))
                is_day2 = bool(re.search(r"day\s*2", title, re.I))
                is_day1 = bool(re.search(r"day\s*1|opens\s*today|open\s*for\s*subscription", title, re.I))

                stage: Optional[str] = None
                if is_day3:
                    if pub_date == today_ist and not after_bidding_close:
                        stage = "CLOSING_TODAY"
                elif is_day2:
                    if pub_date == today_ist:
                        stage = "OPEN"
                    elif pub_date == yesterday_ist and is_weekday and not after_bidding_close:
                        stage = "CLOSING_TODAY"
                elif is_day1:
                    if pub_date == today_ist or (pub_date == yesterday_ist and is_weekday):
                        stage = "OPEN"
                elif pub_date == today_ist and not after_bidding_close:
                    stage = "OPEN"

                if not stage:
                    continue
                seen.add(nm.lower())
                found_rss.append({"name": nm, "symbol": "", "series": "EQ", "stage": stage, "close_date": today_ist.strftime("%Y-%m-%d")})
                if len(found_rss) >= 5:
                    break

            self._live_list_cache = (time.time(), bucket_key, found_rss)
            return found_rss
        except Exception as exc:
            logger.warning("Live IPO RSS fallback failed: %s", exc)
        return cached_items

    # ----- Telegram Main Menu: "🎯 IPO Radar" -----
    def build_ipo_radar_menu(self, user_id: int) -> Tuple[str, Dict[str, Any]]:
        self.awaiting_ipo_input[user_id] = time.time()
        live_ipos = self.get_live_open_ipos()

        buttons: List[List[Dict[str, str]]] = []
        for ipo in live_ipos:
            badge = "🔥" if ipo["stage"] == "CLOSING_TODAY" else "🟢"
            key = self._ipo_key(ipo["name"])
            with self.lock:
                self.cache[f"name_{key}"] = {
                    "name": ipo["name"],
                    "symbol": ipo.get("symbol", ""),
                    "series": ipo.get("series", "EQ"),
                    "ts": time.time(),
                }
            buttons.append([
                {
                    "text": f"{badge} {ipo['name']} ({ipo['stage'].replace('_', ' ')})",
                    "callback_data": f"ipo_run:{key}",
                }
            ])

        text = (
            "🎯 *IPO RADAR — Institutional Forensic Scanner (v4.2)*\n\n"
            "Aapko kis IPO ke bare mein jankari chahiye? Seedha *IPO ka naam likh kar bhej dijiye* "
            "(Open, Pre-Listing, Listing-Day, ya purana Listed IPO — sab chalega).\n\n"
            "• *Open / Pre-Listing IPO:* NSE Live Bid Book + Tavily Deep Web 8-Pillar Scorecard (/100) + Studds Trap Check\n"
            "• *Already Listed IPO:* Live CMP vs Listing + Peer P/E + Target Price & SL"
        )
        if live_ipos:
            text += "\n\n👇 Ya neeche se NSE Live Open IPO select karein:"
        else:
            text += "\n\n📌 _NSE par abhi koi IPO bidding ke liye open nahi hai — upar kisi bhi IPO ka naam likh kar scan karein._"

        reply_markup = {"inline_keyboard": buttons} if buttons else {}
        return text, reply_markup

    def is_user_awaiting_ipo_name(self, user_id: int) -> bool:
        ts = self.awaiting_ipo_input.get(user_id, 0.0)
        return (time.time() - ts) < 300

    def clear_awaiting_ipo_name(self, user_id: int) -> None:
        self.awaiting_ipo_input.pop(user_id, None)

    @staticmethod
    def _sanitize_output(text: str) -> str:
        """Removes stray template tokens (<X>x) or accidental non-Hinglish words."""
        text = re.sub(r"\(bNII\s*<[^>]+>x,\s*sNII\s*<[^>]+>x\)", "(bNII/sNII split N/A)", text, flags=re.I)
        text = re.sub(r"<[A-Za-z0-9_+%-]+>x?", "N/A", text)
        text = re.sub(r"\bJangan\b", "Bilkul mat", text, flags=re.I)
        text = text.replace("Targetapplicable", "Target applicable")
        return text

    # ----- Core NSE Live Bid Book + Tavily Deep Grounded Forensic Runner -----
    def analyze_ipo(
        self,
        ipo_name: str,
        force_refresh: bool = False,
        known_symbol: str = "",
        known_series: str = "EQ",
    ) -> Dict[str, Any]:
        key = self._ipo_key(ipo_name)
        now_ts = time.time()

        cached = self.cache.get(key)
        if (
            not force_refresh
            and cached
            and cached.get("ver") == CACHE_VERSION
            and (now_ts - cached.get("ts", 0)) < CACHE_TTL_SECONDS
        ):
            return cached

        api_key = self.tavily_api_key or os.getenv("TAVILY_API_KEY", "").strip()
        if not api_key:
            raise RuntimeError(
                "TAVILY_API_KEY missing in Bot-Hosting Variables! Add TAVILY_API_KEY to enable live forensic IPO search."
            )

        now_ist = datetime.now(IST).strftime("%Y-%m-%d %H:%M IST")
        clean_name = re.sub(r"\s*\[SME\]\s*$", "", ipo_name, flags=re.I).strip()

        # PASS 1: Parallel NSE Live Bid Book + 4 Tavily Deep Searches + Live Yahoo Indices + Live CMP
        dossier_parts: List[str] = []
        tavily_sources = 0
        nse_live_verified = False

        with ThreadPoolExecutor(max_workers=4) as ex:
            f_nse = ex.submit(self._fetch_nse_live_subscription, clean_name, known_symbol, known_series)
            f_cmp = ex.submit(self._fetch_live_listed_quote, clean_name)
            f_idx = ex.submit(self._fetch_yahoo_index_snapshot)
            f_tav = ex.submit(self._fetch_tavily_deep_dossier, clean_name)

            tav_txt, tav_cnt = f_tav.result()
            if tav_txt and tav_cnt > 0:
                tavily_sources = tav_cnt
                dossier_parts.append(tav_txt)

            idx_snap = f_idx.result()
            if idx_snap:
                dossier_parts.insert(0, f"[LIVE_INDIAN_MARKET_INDICES]\n{idx_snap}")

            live_cmp = f_cmp.result()
            if live_cmp:
                dossier_parts.insert(0, f"[LIVE_EXCHANGE_QUOTE]\n{live_cmp}")

            nse_book = f_nse.result()
            if nse_book:
                nse_live_verified = True
                dossier_parts.insert(0, f"[OFFICIAL_NSE_LIVE_SUBSCRIPTION_BOOK]\n{nse_book}")

        if not dossier_parts or (tavily_sources == 0 and not nse_live_verified):
            raise RuntimeError(
                f"Live data returned 0 results for '{clean_name}' (check TAVILY_API_KEY validity/credits)."
            )

        verified_dossier = "\n\n".join(dossier_parts)

        # PASS 2: 1 Single Clean Gemini Scoring Call (Exact Setup v2.0 + Brutal Calibration)
        final_prompt = EXACT_USER_IPO_V2_PROMPT.format(
            ipo_name=clean_name,
            now_ist=now_ist,
            verified_dossier=verified_dossier,
        )
        raw_text = self._sanitize_output(self._call_gemini_score(final_prompt, temperature=0.05))

        page1, page2 = self._split_into_pages(raw_text)
        score = self._extract_final_score(raw_text)
        src_badge = (
            f"NSE Live Bid Book + Tavily Deep Web ({tavily_sources} sources)"
            if nse_live_verified
            else f"Tavily Deep Web Verified ({tavily_sources} live sources)"
        )
        verify_footer = f"🔍 _{src_badge}_\n{SEBI_DISCLAIMER}"
        combined = f"{page1}\n\n{page2}".strip() if page2 else page1
        single_msg_fit = len(combined) + len(verify_footer) + 4 <= TELEGRAM_SAFE_LIMIT

        record = {
            "ver": CACHE_VERSION,
            "key": key,
            "name": clean_name,
            "ts": now_ts,
            "score": score,
            "sources": tavily_sources,
            "nse_live": nse_live_verified,
            "single_msg_fit": single_msg_fit,
            "full_single": f"{combined}\n\n{verify_footer}" if single_msg_fit else "",
            "page1": f"{page1[:TELEGRAM_SAFE_LIMIT - 260]}\n\n{verify_footer}",
            "page2": f"{page2[:TELEGRAM_SAFE_LIMIT - 260]}\n\n{verify_footer}" if page2 else "",
        }
        with self.lock:
            self.cache[key] = record
            if len(self.cache) > 80:
                oldest = sorted(self.cache.items(), key=lambda kv: kv[1].get("ts", 0))[:20]
                for k, _ in oldest:
                    self.cache.pop(k, None)
        self._save_json(IPO_CACHE_FILE, self.cache)
        return record

    @staticmethod
    def _split_into_pages(raw: str) -> Tuple[str, str]:
        if "===PAGE2_START===" in raw:
            parts = raw.split("===PAGE2_START===", 1)
            p1 = parts[0].replace("===PAGE1_START===", "").strip()
            p2 = parts[1].strip()
            return p1, p2
        clean = raw.replace("===PAGE1_START===", "").strip()
        if len(clean) <= TELEGRAM_SAFE_LIMIT - 260:
            return clean, ""
        cut = clean.rfind("\n\n", 1800, 3200)
        if cut == -1:
            cut = 2800
        return clean[:cut].strip(), clean[cut:].strip()

    @staticmethod
    def _extract_final_score(text: str) -> int:
        patterns = [
            r"FINAL\s+ADJUSTED\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
            r"ADJUSTED\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
            r"FINAL\s+SCORE\s*[:\-*]?\s*\**(\d{1,3})\s*/\s*100",
        ]
        for pat in patterns:
            m = re.search(pat, text, flags=re.IGNORECASE)
            if m:
                return max(0, min(100, int(m.group(1))))
        return 0

    # ----- Instant Live Progress Loader + Report Delivery -----
    def handle_user_ipo_request(
        self,
        chat_id: int,
        ipo_name: str,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
        known_symbol: str = "",
        known_series: str = "EQ",
    ) -> None:
        threading.Thread(
            target=self._run_user_request_worker,
            args=(chat_id, ipo_name, send_msg_fn, edit_msg_fn, known_symbol, known_series),
            daemon=True,
        ).start()

    def _run_user_request_worker(
        self,
        chat_id: int,
        ipo_name: str,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
        known_symbol: str = "",
        known_series: str = "EQ",
    ) -> None:
        key = self._ipo_key(ipo_name)
        cached = self.cache.get(key)
        if (
            cached
            and cached.get("ver") == CACHE_VERSION
            and (time.time() - cached.get("ts", 0)) < CACHE_TTL_SECONDS
        ):
            text, markup = self.format_page_payload(cached, page=1)
            send_msg_fn(chat_id, text, markup)
            return

        loader_id = send_msg_fn(
            chat_id,
            f"🔍 *{ipo_name}* ka NSE Live + Tavily Institutional Scan chalu hai...\n"
            f"⏳ Real-time NSE QIB/NII/Retail Bid Book, Anchor MF List, Peak-to-Now GMP & RHP Financials fetch ho rahe hain *(~10–16 sec)*.",
            None,
        )

        done_event = threading.Event()
        result_holder: Dict[str, Any] = {}

        def _fetch():
            try:
                result_holder["data"] = self.analyze_ipo(
                    ipo_name,
                    known_symbol=known_symbol,
                    known_series=known_series,
                )
            except Exception as exc:
                result_holder["error"] = str(exc)
            finally:
                done_event.set()

        threading.Thread(target=_fetch, daemon=True).start()

        stages = [
            (6, "⏳ Verified data mil gaya — Setup v2.0 8-Pillar Scorecard & Studds Trap / Flipper-Vacuum score ho raha hai..."),
            (12, "⏳ Final Hinglish Report & Targets format ho rahe hain... *(bas ready)*"),
        ]
        t_start = time.time()
        stage_idx = 0
        while not done_event.is_set():
            done_event.wait(timeout=1.5)
            elapsed = time.time() - t_start
            if not done_event.is_set() and loader_id and stage_idx < len(stages):
                sec_mark, stage_txt = stages[stage_idx]
                if elapsed >= sec_mark:
                    try:
                        edit_msg_fn(chat_id, loader_id, f"🔍 *{ipo_name}* — Institutional Scan\n{stage_txt}", None)
                    except Exception:
                        pass
                    stage_idx += 1

        if "error" in result_holder:
            raw_err = result_holder["error"]
            logger.error("IPO Radar failed for %s: %s", ipo_name, raw_err)
            if self.admin_notify:
                self.admin_notify(f"⚠️ *IPO Radar v4.2 Admin Error ({ipo_name}):*\n`{raw_err[:380]}`")
            err_msg = f"⚠️ *{ipo_name}* ka verified live data fetch nahi ho paya. Kripya thodi der baad try karein."
            if loader_id:
                edit_msg_fn(chat_id, loader_id, err_msg, None)
            else:
                send_msg_fn(chat_id, err_msg, None)
            return

        record = result_holder["data"]
        text, markup = self.format_page_payload(record, page=1)
        if loader_id:
            edit_msg_fn(chat_id, loader_id, text, markup)
        else:
            send_msg_fn(chat_id, text, markup)

    # ----- Pagination Payload Builder & Callback Handler -----
    def format_page_payload(self, record: Dict[str, Any], page: int = 1) -> Tuple[str, Optional[Dict[str, Any]]]:
        if record.get("single_msg_fit") and record.get("full_single"):
            return record["full_single"], None

        key = record["key"]
        if page == 2 and record.get("page2"):
            markup = {
                "inline_keyboard": [
                    [{"text": "⬅️ Back to Summary & Targets", "callback_data": f"ipo_p1:{key}"}]
                ]
            }
            return record["page2"], markup

        markup = None
        if record.get("page2"):
            markup = {
                "inline_keyboard": [
                    [{"text": "📄 Next Page: 8-Pillar Scorecard & Peer P/E ➡️", "callback_data": f"ipo_p2:{key}"}]
                ]
            }
        return record["page1"], markup

    def handle_callback(
        self,
        callback_data: str,
        chat_id: int,
        message_id: int,
        send_msg_fn: Callable[[int, str, Optional[dict]], Optional[int]],
        edit_msg_fn: Callable[[int, int, str, Optional[dict]], None],
    ) -> bool:
        if not callback_data.startswith("ipo_"):
            return False

        action, _, key = callback_data.partition(":")
        if action == "ipo_run":
            stub = self.cache.get(f"name_{key}") or self.cache.get(key)
            ipo_name = stub.get("name") if stub else ""
            sym = stub.get("symbol", "") if stub else ""
            ser = stub.get("series", "EQ") if stub else "EQ"
            if ipo_name:
                self.handle_user_ipo_request(
                    chat_id,
                    ipo_name,
                    send_msg_fn,
                    edit_msg_fn,
                    known_symbol=sym,
                    known_series=ser,
                )
            return True

        if action in ("ipo_p1", "ipo_p2"):
            record = self.cache.get(key)
            if not record:
                edit_msg_fn(chat_id, message_id, "⚠️ Ye report cache se expire ho gayi hai. IPO ka naam dobara bhej dein.", None)
                return True
            page_num = 2 if action == "ipo_p2" else 1
            text, markup = self.format_page_payload(record, page=page_num)
            edit_msg_fn(chat_id, message_id, text, markup)
            return True

        return False

    # ----- Day-3 2:30 PM IST Auto-Broadcast (>= 70/100 ONLY) -----
    def run_230pm_day3_autobroadcast(self) -> None:
        today_str = datetime.now(IST).strftime("%Y-%m-%d")
        live_ipos = self.get_live_open_ipos(force_refresh=True)
        closing_today = [
            ipo for ipo in live_ipos
            if ipo["stage"] == "CLOSING_TODAY" or ipo.get("close_date") == today_str
        ]

        if not closing_today:
            if self.admin_notify:
                self.admin_notify(f"ℹ️ *IPO 2:30 PM Check ({today_str}):* Aaj koi Mainboard IPO close nahi ho raha.")
            return

        for ipo in closing_today:
            name = ipo["name"]
            log_key = f"{today_str}_{self._ipo_key(name)}"
            if log_key in self.broadcast_log:
                continue

            try:
                record = self.analyze_ipo(
                    name,
                    force_refresh=True,
                    known_symbol=ipo.get("symbol", ""),
                    known_series=ipo.get("series", "EQ"),
                )
                score = record.get("score", 0)
                if score >= 70:
                    text, markup = self.format_page_payload(record, page=1)
                    header = "🚨 *LAST-DAY 2:30 PM HIGH-CONVICTION IPO ALERT (SCORE 70+)* 🚨\n\n"
                    if self.broadcast:
                        self.broadcast(header + text, markup)
                    self.broadcast_log[log_key] = f"BROADCAST_SENT ({score}/100)"
                else:
                    self.broadcast_log[log_key] = f"SILENT_LOW_SCORE ({score}/100)"
                    if self.admin_notify:
                        self.admin_notify(
                            f"🔇 *IPO 2:30 PM Admin Log:* `{name}` scored *{score}/100* (< 70) — "
                            f"Public broadcast skipped."
                        )
                self._save_json(IPO_BROADCAST_LOG, self.broadcast_log)
            except Exception as exc:
                logger.error("2:30 PM IPO check failed for %s: %s", name, exc)
                if self.admin_notify:
                    self.admin_notify(f"⚠️ *IPO 2:30 PM Scan Error ({name}):* {exc}")