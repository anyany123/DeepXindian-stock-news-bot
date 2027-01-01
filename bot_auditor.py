"""
bot_auditor.py — DeepX Bot A-to-Z Telemetry, RAM Spike & Speed Profiler (v1.1)
------------------------------------------------------------------------------
Modular, zero-RAM-bloat companion for @DeepXstocknews_bot (Python 3.11, 256MB RAM).
Auto-loaded by fno_sniper.py (zero edits needed to indian_stock_news_bot.py,
fno_sniper.py, or ipo_analyzer.py).

Features (v1.1):
1. Zero-Dependency RAM & Spike Monitor (/proc/self/status VmRSS & VmHWM):
   - Tracks Current RAM, Min, Avg, OS All-Time Peak (VmHWM), Headroom (/256 MB),
     Active Threads, Uptime, and auto-calculates `curl_cffi` OOM Safety Verdict.
   - Prints clean 1-line `[DEEPX-RAM]` updates to Bot-Hosting.net Console on every
     new peak (+3 MB) or >= 150 MB spike, and logs spike timestamps to `/audit`.
2. End-to-End Speed, Latency & Anti-Ban Profiler:
   - Tracks `BSE Direct Live`, `NSE Direct Live`, and RSS feed fetch speed (ms),
     empty/403/429 block counts, and Top-20 cap hits (overflow risk).
   - Measures `analyze_batch` duration (ms) for PDF vs Text batches and exact
     source-wise Exchange-to-Bot delivery lag (seconds) per news alert.
3. Rolling 7-Day A-to-Z Telemetry Log (`audit_telemetry.jsonl`, auto-pruned):
   - Every scored News Alert (timestamp, lag, batch ms, score, PDF_OK/NO_PDF, source)
   - Every F&O Sniper scan summary, engine hit, strike rejection, and trade P&L
   - Every Dual BSE+NSE Express F&O Result flash + Errors/Warnings
4. Admin-Only `/audit` & `/audit 7` Command + Friday 4:30 PM IST Auto-Exporter:
   - Sends crisp summary + full uncut `deepx_audit_YYYY-MM-DD_Nd.txt` via `sendDocument`.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

try:
    import resource as _resource
except Exception:
    _resource = None

logger = logging.getLogger("bot_auditor")
IST = timezone(timedelta(hours=5, minutes=30))
AUDIT_LOG_FILE = os.getenv("DEEPX_AUDIT_LOG", "audit_telemetry.jsonl")
RETENTION_DAYS = 7
MAX_LOG_LINES = 3000
RAM_LIMIT_MB = float(os.getenv("DEEPX_RAM_LIMIT_MB", "256"))
RAM_SPIKE_WARN_MB = 150.0


def _read_process_ram_mb() -> Tuple[float, float]:
    """Read (current_rss_mb, os_peak_hwm_mb) with zero external dependencies."""
    rss_mb = 0.0
    hwm_mb = 0.0
    try:
        if os.path.exists("/proc/self/status"):
            with open("/proc/self/status", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        parts = line.split()
                        if len(parts) >= 2:
                            rss_mb = int(parts[1]) / 1024.0
                    elif line.startswith("VmHWM:"):
                        parts = line.split()
                        if len(parts) >= 2:
                            hwm_mb = int(parts[1]) / 1024.0
                    if rss_mb > 0.0 and hwm_mb > 0.0:
                        break
    except Exception:
        pass
    if hwm_mb <= 0.0 and _resource is not None:
        try:
            # Linux ru_maxrss is in KB
            hwm_mb = float(_resource.getrusage(_resource.RUSAGE_SELF).ru_maxrss) / 1024.0
        except Exception:
            pass
    if rss_mb <= 0.0:
        rss_mb = hwm_mb
    if hwm_mb < rss_mb:
        hwm_mb = rss_mb
    return round(rss_mb, 1), round(hwm_mb, 1)


def _format_uptime(seconds: float) -> str:
    sec = max(0, int(seconds))
    days, rem = divmod(sec, 86400)
    hrs, rem = divmod(rem, 3600)
    mins, s = divmod(rem, 60)
    if days > 0:
        return f"{days}d {hrs}h {mins}m"
    if hrs > 0:
        return f"{hrs}h {mins}m"
    return f"{mins}m {s}s"


class BotAuditor:
    def __init__(self, sniper: Any):
        self.sniper = sniper
        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self._hooks_attached = False
        self._friday_sent_date = ""
        self._started_at = time.time()

        # In-memory RAM telemetry (tiny footprint)
        rss0, hwm0 = _read_process_ram_mb()
        self._ram_samples = 1 if rss0 > 0 else 0
        self._ram_sum = rss0
        self._ram_min = rss0 if rss0 > 0 else 9999.0
        self._ram_max_sampled = rss0
        self._ram_last_rss = rss0
        self._ram_last_hwm = hwm0
        self._ram_last_console_peak = hwm0
        self._ram_last_spike_log_ts = 0.0
        self._ram_spikes: List[Dict[str, Any]] = []

        # In-memory Speed / Anti-Ban / Latency telemetry
        self._feed_stats: Dict[str, Dict[str, Any]] = {
            "BSE_DIRECT": {"calls": 0, "empty": 0, "errors": 0, "cap20": 0, "ms_sum": 0, "ms_max": 0},
            "NSE_DIRECT": {"calls": 0, "empty": 0, "errors": 0, "cap20": 0, "ms_sum": 0, "ms_max": 0},
            "RSS_FEEDS": {"calls": 0, "empty": 0, "errors": 0, "cap20": 0, "ms_sum": 0, "ms_max": 0},
        }
        self._batch_stats: Dict[str, Any] = {
            "calls": 0, "items_sum": 0, "max_items": 0,
            "ms_sum": 0, "ms_max": 0,
            "pdf_batches": 0, "pdf_ms_sum": 0,
            "text_batches": 0, "text_ms_sum": 0,
        }
        self._source_lags: Dict[str, Dict[str, Any]] = {}

        self._attach_hooks()
        self._start_monitor_daemon()
        self._print_ram_console("STARTUP", rss0, hwm0)

    # ------------------------------------------------------------------
    # Safe Admin Chat ID & Bot Token Resolution from main.py
    # ------------------------------------------------------------------
    @staticmethod
    def _get_admin_ids() -> List[str]:
        main_mod = sys.modules.get("__main__")
        if main_mod is None:
            return []
        ids = getattr(main_mod, "ADMIN_CHAT_IDS", None)
        if ids:
            return [str(x).strip() for x in ids if str(x).strip()]
        single = getattr(main_mod, "ADMIN_CHAT_ID", None)
        return [str(single).strip()] if single else []

    @staticmethod
    def _get_bot_token() -> str:
        main_mod = sys.modules.get("__main__")
        tok = getattr(main_mod, "TELEGRAM_BOT_TOKEN", "") if main_mod is not None else ""
        return str(tok or os.getenv("TELEGRAM_BOT_TOKEN") or "").strip()

    # ------------------------------------------------------------------
    # RAM Sampling & Console Spike Reporter
    # ------------------------------------------------------------------
    def _print_ram_console(self, tag: str, rss_mb: float, hwm_mb: float) -> None:
        now_s = datetime.now(IST).strftime("%H:%M:%S IST")
        headroom = round(max(0.0, RAM_LIMIT_MB - hwm_mb), 1)
        th = threading.active_count()
        msg = (
            f"[DEEPX-RAM:{tag}] {now_s} | Now: {rss_mb:.1f} MB | "
            f"Peak(VmHWM): {hwm_mb:.1f} / {RAM_LIMIT_MB:.0f} MB | "
            f"Headroom: {headroom:.1f} MB | Threads: {th}"
        )
        try:
            print(msg, flush=True)
        except Exception:
            pass
        logger.info(msg)

    def _sample_ram(self, tag: str = "POLL") -> Tuple[float, float]:
        rss_mb, hwm_mb = _read_process_ram_mb()
        if rss_mb <= 0.0 and hwm_mb <= 0.0:
            return 0.0, 0.0
        now_ts = time.time()
        should_console = False
        should_log_spike = False
        spike_tag = tag

        with self._stats_lock:
            self._ram_last_rss = rss_mb
            self._ram_last_hwm = hwm_mb
            self._ram_samples += 1
            self._ram_sum += rss_mb
            if rss_mb < self._ram_min:
                self._ram_min = rss_mb
            if rss_mb > self._ram_max_sampled:
                self._ram_max_sampled = rss_mb

            if hwm_mb >= (self._ram_last_console_peak + 3.0):
                self._ram_last_console_peak = hwm_mb
                should_console = True
                should_log_spike = True
                spike_tag = f"NEW_PEAK({tag})"
            elif rss_mb >= RAM_SPIKE_WARN_MB and (now_ts - self._ram_last_spike_log_ts) >= 90.0:
                should_console = True
                should_log_spike = True
                spike_tag = f"HIGH_SPIKE({tag})"

            if should_log_spike:
                self._ram_last_spike_log_ts = now_ts
                rec = {
                    "ist": datetime.now(IST).strftime("%H:%M:%S"),
                    "rss": rss_mb,
                    "hwm": hwm_mb,
                    "threads": threading.active_count(),
                    "tag": spike_tag,
                }
                self._ram_spikes.append(rec)
                if len(self._ram_spikes) > 80:
                    self._ram_spikes = self._ram_spikes[-80:]

        if should_console:
            self._print_ram_console(spike_tag, rss_mb, hwm_mb)
        if should_log_spike:
            self.record("RAM_SPIKE", {
                "rss_mb": rss_mb,
                "peak_mb": hwm_mb,
                "threads": threading.active_count(),
                "tag": spike_tag,
            })
        return rss_mb, hwm_mb

    @staticmethod
    def _curl_cffi_verdict(peak_mb: float) -> str:
        if peak_mb <= 0:
            return "UNKNOWN (Wait for samples)"
        if peak_mb < 190.0:
            return f"SAFE (+15-20MB fits cleanly; {RAM_LIMIT_MB - peak_mb:.1f} MB headroom)"
        if peak_mb <= 215.0:
            return f"BORDERLINE (Add gc.collect() before testing; {RAM_LIMIT_MB - peak_mb:.1f} MB headroom)"
        return f"SKIP_OOM_RISK (Peak >215MB; use 0-RAM speed upgrades only)"

    # ------------------------------------------------------------------
    # Append-Only 7-Day Rolling JSONL Telemetry Logger
    # ------------------------------------------------------------------
    def record(self, kind: str, payload: Dict[str, Any]) -> None:
        try:
            now_ist = datetime.now(IST)
            entry = {
                "ts": int(time.time()),
                "ist": now_ist.strftime("%Y-%m-%d %H:%M:%S"),
                "date": now_ist.strftime("%Y-%m-%d"),
                "kind": kind,
                **payload,
            }
            line = json.dumps(entry, ensure_ascii=False)
            with self._lock:
                with open(AUDIT_LOG_FILE, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except Exception as exc:
            logger.debug("Audit log write error: %s", exc)

    def _prune_old_logs(self) -> None:
        if not os.path.exists(AUDIT_LOG_FILE):
            return
        try:
            cutoff = int(time.time()) - (RETENTION_DAYS * 86400)
            with self._lock:
                with open(AUDIT_LOG_FILE, "r", encoding="utf-8") as f:
                    lines = f.readlines()
                kept: List[str] = []
                for ln in lines[-MAX_LOG_LINES:]:
                    try:
                        obj = json.loads(ln)
                        if int(obj.get("ts", 0)) >= cutoff:
                            kept.append(ln)
                    except Exception:
                        continue
                tmp = AUDIT_LOG_FILE + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.writelines(kept)
                os.replace(tmp, AUDIT_LOG_FILE)
        except Exception as exc:
            logger.debug("Audit log prune error: %s", exc)

    def _read_events(self, days: int = 1) -> List[Dict[str, Any]]:
        if not os.path.exists(AUDIT_LOG_FILE):
            return []
        cutoff = int(time.time()) - (max(1, days) * 86400)
        out: List[Dict[str, Any]] = []
        try:
            with self._lock:
                with open(AUDIT_LOG_FILE, "r", encoding="utf-8") as f:
                    for ln in f:
                        try:
                            obj = json.loads(ln)
                            if int(obj.get("ts", 0)) >= cutoff:
                                out.append(obj)
                        except Exception:
                            continue
        except Exception:
            pass
        return out

    # ------------------------------------------------------------------
    # Zero-Edit Hooks on main.py (Commands, Feeds, Batch Timing, Sniper)
    # ------------------------------------------------------------------
    def _record_feed_call(self, key: str, ms: int, count: int, errored: bool = False) -> None:
        with self._stats_lock:
            st = self._feed_stats.get(key)
            if not st:
                return
            st["calls"] += 1
            st["ms_sum"] += ms
            if ms > st["ms_max"]:
                st["ms_max"] = ms
            if errored:
                st["errors"] += 1
            elif count == 0:
                st["empty"] += 1
            if count >= 20:
                st["cap20"] += 1

    def _attach_hooks(self) -> None:
        if self._hooks_attached:
            return
        main_mod = sys.modules.get("__main__")
        if main_mod is None:
            return

        aud = self

        # 1. Admin `/audit` Command Hook via process_natural_message(client, conn, chat_id, text)
        if hasattr(main_mod, "process_natural_message"):
            orig_pnm = main_mod.process_natural_message

            def _wrapped_pnm(client: Any, conn: Any, chat_id: Any, text: str) -> Any:
                txt_l = (text or "").strip().lower()
                if txt_l.startswith("/audit"):
                    if str(chat_id) in aud._get_admin_ids():
                        parts = txt_l.split()
                        days = 1
                        if len(parts) >= 2 and parts[1].isdigit():
                            days = max(1, min(7, int(parts[1])))
                        threading.Thread(
                            target=aud.export_and_send_audit,
                            args=(str(chat_id), days, "MANUAL_CMD"),
                            daemon=True,
                        ).start()
                        return None
                return orig_pnm(client, conn, chat_id, text)

            main_mod.process_natural_message = _wrapped_pnm

        # 2. Wrap BSE Direct, NSE Direct, and RSS fetchers for Speed & Block Telemetry (read-only timing)
        if hasattr(main_mod, "fetch_bse_direct_json_announcements"):
            orig_bse = main_mod.fetch_bse_direct_json_announcements

            def _timed_bse() -> List[Dict[str, Any]]:
                t0 = time.monotonic()
                try:
                    res = orig_bse()
                    aud._record_feed_call("BSE_DIRECT", int((time.monotonic() - t0) * 1000), len(res or []))
                    return res
                except Exception:
                    aud._record_feed_call("BSE_DIRECT", int((time.monotonic() - t0) * 1000), 0, errored=True)
                    raise

            main_mod.fetch_bse_direct_json_announcements = _timed_bse

        if hasattr(main_mod, "fetch_nse_direct_json_announcements"):
            orig_nse = main_mod.fetch_nse_direct_json_announcements

            def _timed_nse() -> List[Dict[str, Any]]:
                t0 = time.monotonic()
                try:
                    res = orig_nse()
                    aud._record_feed_call("NSE_DIRECT", int((time.monotonic() - t0) * 1000), len(res or []))
                    return res
                except Exception:
                    aud._record_feed_call("NSE_DIRECT", int((time.monotonic() - t0) * 1000), 0, errored=True)
                    raise

            main_mod.fetch_nse_direct_json_announcements = _timed_nse

        if hasattr(main_mod, "fetch_feed_entries"):
            orig_rss = main_mod.fetch_feed_entries

            def _timed_rss(feed: Dict[str, str], limit: int = 18) -> List[Dict[str, Any]]:
                t0 = time.monotonic()
                try:
                    res = orig_rss(feed, limit)
                    aud._record_feed_call("RSS_FEEDS", int((time.monotonic() - t0) * 1000), len(res or []))
                    return res
                except Exception:
                    aud._record_feed_call("RSS_FEEDS", int((time.monotonic() - t0) * 1000), 0, errored=True)
                    raise

            main_mod.fetch_feed_entries = _timed_rss

        # 3. Wrap analyze_batch to log News Scores + Pipeline Latency + Exchange-to-Bot Lag + Post-Batch RAM
        if hasattr(main_mod, "analyze_batch"):
            prev_ab = main_mod.analyze_batch

            def _audited_analyze_batch(client: Any, batch: List[Dict[str, Any]]) -> List[Any]:
                t0 = time.monotonic()
                res_list = prev_ab(client, batch)
                batch_ms = int((time.monotonic() - t0) * 1000)
                now_epoch = time.time()
                b_len = len(batch or [])
                has_any_pdf = any(bool(it.get("_has_pdf_data", False)) for it in (batch or []))

                with aud._stats_lock:
                    bs = aud._batch_stats
                    bs["calls"] += 1
                    bs["items_sum"] += b_len
                    if b_len > bs["max_items"]:
                        bs["max_items"] = b_len
                    bs["ms_sum"] += batch_ms
                    if batch_ms > bs["ms_max"]:
                        bs["ms_max"] = batch_ms
                    if has_any_pdf:
                        bs["pdf_batches"] += 1
                        bs["pdf_ms_sum"] += batch_ms
                    else:
                        bs["text_batches"] += 1
                        bs["text_ms_sum"] += batch_ms

                # Sample RAM right after heavy PDF/AI batch to catch instant spikes
                aud._sample_ram("POST_BATCH")

                for r in (res_list or []):
                    try:
                        idx = int(getattr(r, "item_index", -1))
                        it = batch[idx] if (0 <= idx < b_len) else {}
                        src = str(it.get("source", ""))[:32]
                        pub_ep = float(it.get("published_epoch") or 0.0)
                        lag_sec: Optional[float] = None
                        if pub_ep > 0.0:
                            diff = now_epoch - pub_ep
                            if -30.0 <= diff <= 3600.0:
                                lag_sec = round(max(0.0, diff), 1)
                                with aud._stats_lock:
                                    sl = aud._source_lags.setdefault(src or "Unknown", {"cnt": 0, "sum": 0.0, "max": 0.0})
                                    sl["cnt"] += 1
                                    sl["sum"] += lag_sec
                                    if lag_sec > sl["max"]:
                                        sl["max"] = lag_sec

                        aud.record("NEWS_SCORED", {
                            "company": str(getattr(r, "company_name", "") or "")[:45],
                            "ticker": str(getattr(r, "ticker_or_code", "") or "")[:18],
                            "mcap": str(getattr(r, "market_cap", "") or ""),
                            "cat": str(getattr(r, "category", "") or ""),
                            "score": int(getattr(r, "impact_score", 0) or 0),
                            "pdf_ok": bool(it.get("_has_pdf_data", False)),
                            "quant_filing": bool(it.get("_needs_quant_verify", False)),
                            "source": src,
                            "lag_sec": lag_sec,
                            "batch_ms": batch_ms,
                            "batch_len": b_len,
                            "title": str(it.get("title", ""))[:110],
                            "summary": str(getattr(r, "summary_hinglish", "") or "")[:150],
                        })
                    except Exception:
                        pass
                return res_list

            main_mod.analyze_batch = _audited_analyze_batch

        # 4. Wrap sniper trade open/close for complete F&O telemetry
        if hasattr(self.sniper, "_open_and_broadcast_trade"):
            orig_open = self.sniper._open_and_broadcast_trade

            def _audited_open(symbol: str, engine: str, option_type: str, q: Dict[str, Any], strike_info: Dict[str, Any], score: int, reasons: List[str]) -> Any:
                aud.record("FNO_OPEN", {
                    "symbol": symbol, "engine": engine, "opt": f"{int(strike_info.get('strike', 0))}{option_type}",
                    "expiry": strike_info.get("expiry", ""), "tier": strike_info.get("tier", ""),
                    "entry": strike_info.get("entry", 0), "score": score, "spot": q.get("ltp", 0),
                    "reasons": reasons[:4],
                })
                return orig_open(symbol, engine, option_type, q, strike_info, score, reasons)

            self.sniper._open_and_broadcast_trade = _audited_open

        if hasattr(self.sniper, "_close_trade"):
            orig_close = self.sniper._close_trade

            def _audited_close(tr: Any, exit_prem: float, reason: str) -> Any:
                ret = orig_close(tr, exit_prem, reason)
                aud.record("FNO_CLOSE", {
                    "symbol": tr.symbol, "engine": tr.engine,
                    "opt": f"{int(tr.strike)}{tr.option_type}",
                    "entry": tr.entry_premium, "exit": exit_prem,
                    "pnl_pct": tr.pnl_pct, "pnl_inr": tr.pnl_inr, "reason": reason,
                })
                return ret

            self.sniper._close_trade = _audited_close

        self._hooks_attached = True
        logger.info("BotAuditor v1.1 attached (RAM Spike + Speed Profiler + /audit + Friday 4:30 PM exporter).")

    # ------------------------------------------------------------------
    # Unified 15s RAM Monitor + 3 AM Pruner + Friday 4:30 PM Auto-Exporter
    # ------------------------------------------------------------------
    def _start_monitor_daemon(self) -> None:
        def _loop() -> None:
            tick = 0
            while True:
                try:
                    tick += 1
                    self._sample_ram("POLL")
                    # Periodic 30-min heartbeat line in Bot-Hosting.net console for clear baseline visibility
                    if tick % 120 == 0:
                        self._print_ram_console("30M_HEARTBEAT", self._ram_last_rss, self._ram_last_hwm)

                    now = datetime.now(IST)
                    today_s = now.strftime("%Y-%m-%d")
                    if now.hour == 3 and now.minute <= 5 and tick % 12 == 0:
                        self._prune_old_logs()
                    # Every Friday 4:30-4:42 PM IST -> Auto-send 7-day A-to-Z audit file to Admin
                    if now.weekday() == 4 and (16, 30) <= (now.hour, now.minute) <= (16, 42) and self._friday_sent_date != today_s:
                        self._friday_sent_date = today_s
                        for aid in self._get_admin_ids():
                            self.export_and_send_audit(aid, days=7, trigger="FRIDAY_AUTO")
                except Exception as exc:
                    logger.debug("Auditor daemon error: %s", exc)
                time.sleep(15)

        threading.Thread(target=_loop, name="deepx-bot-auditor", daemon=True).start()

    # ------------------------------------------------------------------
    # Build Full A-to-Z Audit Text Report & Send via Telegram sendDocument
    # ------------------------------------------------------------------
    def build_audit_text(self, days: int = 1) -> Tuple[str, str]:
        now_ist = datetime.now(IST)
        rss_now, hwm_now = self._sample_ram("AUDIT_CMD")
        events = self._read_events(days=days)
        news_ev = [e for e in events if e.get("kind") == "NEWS_SCORED"]
        fno_open = [e for e in events if e.get("kind") == "FNO_OPEN"]
        fno_close = [e for e in events if e.get("kind") == "FNO_CLOSE"]
        res_ev = [e for e in events if e.get("kind") == "FNO_RESULT"]
        err_ev = [e for e in events if e.get("kind") == "ERROR"]
        ram_ev = [e for e in events if e.get("kind") == "RAM_SPIKE"]

        diag = getattr(self.sniper, "_scan_diag", {}) or {}
        wl = getattr(self.sniper, "premarket_watchlist", []) or []
        brain_data = getattr(getattr(self.sniper, "brain", None), "data", {}) or {}

        main_mod = sys.modules.get("__main__")
        using_cffi = bool(getattr(main_mod, "_NSE_USING_CFFI", False)) if main_mod is not None else False
        uptime_str = _format_uptime(time.time() - self._started_at)

        with self._stats_lock:
            ram_avg = round(self._ram_sum / max(1, self._ram_samples), 1)
            ram_min = round(self._ram_min, 1) if self._ram_min < 9999.0 else rss_now
            ram_max_s = round(self._ram_max_sampled, 1)
            spikes_mem = list(self._ram_spikes[-20:])
            f_stats = {k: dict(v) for k, v in self._feed_stats.items()}
            b_stats = dict(self._batch_stats)
            s_lags = {k: dict(v) for k, v in self._source_lags.items()}

        headroom_mb = round(max(0.0, RAM_LIMIT_MB - hwm_now), 1)
        cffi_verdict = self._curl_cffi_verdict(hwm_now)

        # Pull recent digest_queue rows from main.py SQLite as backup ground truth
        db_news_rows: List[str] = []
        if main_mod is not None and hasattr(main_mod, "init_db"):
            conn = None
            try:
                cutoff_ts = int(time.time()) - (days * 86400)
                db_lock = getattr(main_mod, "DB_LOCK", None)
                sql = (
                    "SELECT published_ist, company_name, ticker, market_cap, category, score, summary_hinglish "
                    "FROM digest_queue WHERE created_at >= ? ORDER BY id DESC LIMIT 120"
                )
                if db_lock is not None:
                    with db_lock:
                        conn = main_mod.init_db()
                        rows = conn.execute(sql, (cutoff_ts,)).fetchall()
                else:
                    conn = main_mod.init_db()
                    rows = conn.execute(sql, (cutoff_ts,)).fetchall()
                for r in rows:
                    vals = [r[i] for i in range(7)]
                    db_news_rows.append(
                        f"[{vals[0]}] {vals[1]} ({vals[2]} | {vals[3]}) | Cat: {vals[4]} | Score: {int(vals[5]):+d} | {str(vals[6])[:140]}"
                    )
            except Exception as exc:
                db_news_rows.append(f"(DB read note: {exc})")
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        pdf_ok_cnt = sum(1 for e in news_ev if e.get("pdf_ok"))
        quant_cnt = sum(1 for e in news_ev if e.get("quant_filing"))
        zero_guard_cnt = sum(1 for e in news_ev if e.get("quant_filing") and e.get("score") == 0)

        # Compute overall average exchange-to-bot lag across logged news
        valid_lags = [float(e["lag_sec"]) for e in news_ev if e.get("lag_sec") is not None]
        avg_lag_all = round(sum(valid_lags) / len(valid_lags), 1) if valid_lags else 0.0
        max_lag_all = round(max(valid_lags), 1) if valid_lags else 0.0

        b_calls = max(1, b_stats["calls"])
        avg_b_ms = int(b_stats["ms_sum"] / b_calls) if b_stats["calls"] > 0 else 0
        avg_b_len = round(b_stats["items_sum"] / b_calls, 1) if b_stats["calls"] > 0 else 0.0
        avg_pdf_ms = int(b_stats["pdf_ms_sum"] / max(1, b_stats["pdf_batches"])) if b_stats["pdf_batches"] > 0 else 0
        avg_txt_ms = int(b_stats["text_ms_sum"] / max(1, b_stats["text_batches"])) if b_stats["text_batches"] > 0 else 0

        lines: List[str] = [
            "========================================================================",
            f"DEEPX BOT A-TO-Z FORENSIC AUDIT REPORT v1.1 (Last {days} Day(s))",
            f"Generated: {now_ist.strftime('%Y-%m-%d %H:%M:%S IST')} | Uptime: {uptime_str}",
            "========================================================================",
            "",
            f"[0] SYSTEM RAM, SPIKES & CONTAINER HEALTH (Plan Limit: {RAM_LIMIT_MB:.0f} MB)",
            f"- Current RAM (VmRSS): {rss_now:.1f} MB | Min: {ram_min:.1f} MB | Avg: {ram_avg:.1f} MB",
            f"- OS All-Time Peak (VmHWM): {hwm_now:.1f} MB | Sampled Max: {ram_max_s:.1f} MB | Headroom: {headroom_mb:.1f} MB",
            f"- Active Threads: {threading.active_count()} | curl_cffi Active: {using_cffi}",
            f"- curl_cffi Verdict: {cffi_verdict}",
            f"- Recorded Spikes (Session: {len(spikes_mem)} | File Window: {len(ram_ev)}):",
        ]
        if ram_ev:
            for sp in ram_ev[-20:]:
                lines.append(
                    f"    [{sp['ist']}] Now: {sp.get('rss_mb', 0):.1f} MB | Peak: {sp.get('peak_mb', 0):.1f} MB | Th: {sp.get('threads', 0)} | {sp.get('tag', '')}"
                )
        elif spikes_mem:
            for sp in spikes_mem:
                lines.append(
                    f"    [{sp['ist']}] Now: {sp['rss']:.1f} MB | Peak: {sp['hwm']:.1f} MB | Th: {sp['threads']} | {sp['tag']}"
                )
        else:
            lines.append("    (No spikes >= 150 MB or +3 MB peak jumps recorded yet)")

        lines.extend([
            "",
            "[1] SPEED, LATENCY & ANTI-BAN PROFILER (Since Last Restart)",
        ])
        for fkey, label in (("BSE_DIRECT", "BSE Direct Live"), ("NSE_DIRECT", "NSE Direct Live"), ("RSS_FEEDS", "RSS Feeds")):
            fs = f_stats[fkey]
            fc = fs["calls"]
            f_avg = int(fs["ms_sum"] / fc) if fc > 0 else 0
            lines.append(
                f"- {label}: {fc} calls | Avg {f_avg} ms (Max {fs['ms_max']} ms) | Empty/Block: {fs['empty']} | Err: {fs['errors']} | Top-20 Cap Hits: {fs['cap20']}"
            )
        lines.append(
            f"- AI+PDF Pipeline (analyze_batch): {b_stats['calls']} batches (Avg {avg_b_len} items, Max {b_stats['max_items']}) | Avg {avg_b_ms} ms (Max {b_stats['ms_max']} ms)"
        )
        lines.append(
            f"    PDF Batches ({b_stats['pdf_batches']}): Avg {avg_pdf_ms} ms | Text-Only Batches ({b_stats['text_batches']}): Avg {avg_txt_ms} ms"
        )
        lines.append(
            f"- Exchange-to-Bot Delivery Lag (Overall): Avg {avg_lag_all:.1f}s | Max {max_lag_all:.1f}s (Samples: {len(valid_lags)})"
        )
        if s_lags:
            for src_name, sl in sorted(s_lags.items()):
                s_avg = round(sl["sum"] / max(1, sl["cnt"]), 1)
                lines.append(f"    Source [{src_name}]: {sl['cnt']} alerts | Avg Lag {s_avg:.1f}s | Max Lag {sl['max']:.1f}s")

        lines.extend([
            "",
            "[2] LIVE F&O SNIPER DIAGNOSTICS (TODAY)",
            f"- Nifty Regime: {getattr(self.sniper, 'nifty_regime', 'N/A')} ({getattr(self.sniper, 'nifty_chg_pct', 0.0):+.2f}%)",
            f"- India VIX: {getattr(self.sniper, 'india_vix', 0.0):.2f} | IV Rank: {getattr(self.sniper, 'iv_rank_pct', 0.0):.1f}%",
            f"- Scans Run: {diag.get('scans', 0)} | Stocks Checked: {diag.get('stocks_checked', 0)}",
            f"- Engine Hits: {diag.get('engine_hits', 0)} | Score Pass: {diag.get('score_pass', 0)}",
            f"- Highest Score Seen: {diag.get('best_score_seen', 0)}/100 ({diag.get('best_sym_seen', 'None')})",
            f"- Top Strike Reject: {diag.get('top_reject', 'None')}",
            f"- Active 6-Pool Mix: {json.dumps(diag.get('pool_counts', {}))}",
            f"- Current Watchlist ({len(wl)}): {', '.join(wl)}",
            f"- Alerts Sent Today: {getattr(self.sniper, 'alerts_sent_today', 0)} | Active Open Trades: {len(getattr(self.sniper, 'active_trades', {}))}",
            f"- NSE Option Chain Last Error: {getattr(getattr(self.sniper, 'nse', None), 'last_oc_error', '') or 'NONE (OK)'}",
            "",
            "[3] F&O TRADES EXECUTED & CLOSED",
        ])
        if fno_open or fno_close:
            for e in fno_open:
                lines.append(f"  OPEN  [{e['ist']}] {e['symbol']} {e['opt']} ({e['engine']}) | Tier: {e['tier']} | Entry: Rs {e['entry']} | Score: {e['score']} | Reasons: {e['reasons']}")
            for e in fno_close:
                lines.append(f"  CLOSE [{e['ist']}] {e['symbol']} {e['opt']} ({e['engine']}) | {e['entry']}->{e['exit']} | PnL: {e['pnl_pct']:+.1f}% (Rs {e['pnl_inr']:+,.0f}) | {e['reason']}")
        else:
            lines.append("  (No F&O sniper trades executed in this window)")

        lines.extend([
            "",
            f"[4] NEWS, IMPACT SCORE & LAG TELEMETRY (Logged: {len(news_ev)} | Quant Filings: {quant_cnt} | PDF Verified: {pdf_ok_cnt} | Zero-Guess Blocked: {zero_guard_cnt})",
        ])
        for e in news_ev[-120:]:
            pdf_tag = "PDF_OK" if e.get("pdf_ok") else ("NO_PDF" if e.get("quant_filing") else "TEXT")
            lag_s = f"Lag:{e['lag_sec']}s" if e.get("lag_sec") is not None else "Lag:N/A"
            b_ms = f"Batch:{e.get('batch_ms', 0)}ms" if e.get("batch_ms") is not None else ""
            lines.append(
                f"  [{e['ist']}] {e['company']} ({e['ticker']} | {e['mcap']}) | Score: {int(e['score']):+d} | {pdf_tag} | {lag_s} {b_ms} | {e['cat']} | {e['source']}"
            )
            lines.append(f"      Title: {e['title']}")
            lines.append(f"      Summary: {e['summary']}")

        lines.extend(["", f"[5] MAIN BOT QUEUE SNAPSHOT ({len(db_news_rows)} items)"])
        lines.extend(f"  {row}" for row in db_news_rows)

        lines.extend([
            "",
            "[6] AI BRAIN WEIGHTS & FAILURE TAGS",
            f"  Weights: {json.dumps(brain_data.get('weights', {}))}",
            f"  Failure Tags: {json.dumps(brain_data.get('failure_tags', {}))}",
            f"  Engine Stats: {json.dumps(brain_data.get('stats', {}))}",
            f"  Consecutive Losses: {brain_data.get('consecutive_losses', 0)}",
        ])

        if res_ev:
            lines.extend(["", f"[7] EXPRESS F&O RESULTS LOG ({len(res_ev)})"])
            for e in res_ev[-40:]:
                lines.append(f"  [{e['ist']}] {e}")

        if err_ev:
            lines.extend(["", f"[8] ERRORS / WARNINGS ({len(err_ev)})"])
            for e in err_ev[-30:]:
                lines.append(f"  [{e['ist']}] {e}")

        full_text = "\n".join(lines)
        lag_summary = f"{avg_lag_all:.1f}s avg (max {max_lag_all:.1f}s)" if valid_lags else "N/A yet"
        summary_html = (
            f"📋 <b>DEEPX A-TO-Z AUDIT READY v1.1 (Last {days}d)</b>\n"
            f"• <b>RAM:</b> {rss_now:.1f} MB now | <b>Peak:</b> {hwm_now:.1f}/{RAM_LIMIT_MB:.0f} MB | <i>{cffi_verdict.split('(')[0].strip()}</i>\n"
            f"• <b>News Speed:</b> {lag_summary} | Batch: {avg_b_ms} ms avg\n"
            f"• <b>News Scored:</b> {len(news_ev)} (PDF: {pdf_ok_cnt}, Zero-Guess Blocked: {zero_guard_cnt})\n"
            f"• <b>F&amp;O Scans:</b> {diag.get('scans', 0)} | Hits: {diag.get('engine_hits', 0)} | Top Score: {diag.get('best_score_seen', 0)}/100\n"
            f"• <b>Trades:</b> {len(fno_open)} Opened / {len(fno_close)} Closed | Uptime: {uptime_str}\n\n"
            f"📎 <i>Poori A-to-Z .txt file attach hai — Gemini chat mein upload kar de full cross-verification ke liye!</i>"
        )
        return full_text, summary_html

    def export_and_send_audit(self, chat_id: str, days: int = 1, trigger: str = "MANUAL") -> None:
        full_text, summary_html = self.build_audit_text(days=days)
        fname = f"deepx_audit_{datetime.now(IST).strftime('%Y-%m-%d')}_{days}d.txt"
        tok = self._get_bot_token()
        main_mod = sys.modules.get("__main__")
        send_fn = getattr(main_mod, "send_telegram_text", None) if main_mod is not None else None

        sent_doc = False
        if tok:
            try:
                url = f"https://api.telegram.org/bot{tok}/sendDocument"
                resp = requests.post(
                    url,
                    data={"chat_id": str(chat_id), "caption": f"DeepX A-to-Z Audit v1.1 ({days}d | {trigger})"},
                    files={"document": (fname, full_text.encode("utf-8"), "text/plain")},
                    timeout=15.0,
                )
                sent_doc = resp.status_code == 200
            except Exception as exc:
                logger.debug("Audit sendDocument error: %s", exc)

        if send_fn is not None:
            send_fn(str(chat_id), summary_html)
            if not sent_doc:
                send_fn(str(chat_id), f"<pre>{full_text[:3700]}</pre>")


def attach(sniper: Any) -> BotAuditor:
    return BotAuditor(sniper)