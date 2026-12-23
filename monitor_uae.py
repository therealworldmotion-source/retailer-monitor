#!/usr/bin/env python3
"""
UAE Pokemon TCG Retailer Monitor
────────────────────────────────
Monitors Pokemon TCG availability across UAE retailers
and sends Telegram alerts for new stock and price changes.

Sites monitored:
  - Otakume, Virgin Megastore, Legends Own The Game, Colorland Toys,
    Magrudy, ZGames, Geekay, Little Things
"""

import asyncio
import json
import logging
import logging.handlers
import os
import platform
import random
import re
import time
import unicodedata
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

import httpx
from bs4 import BeautifulSoup
try:
    from patchright.async_api import BrowserContext, async_playwright
except ImportError:      # slim home install (MONITOR_ROLE=home): those checks need no browser
    BrowserContext = None
    async_playwright = None


def _default_chrome_path() -> str | None:
    """Resolve real Chrome path per OS. Returns None on Linux if Chrome isn't installed —
    callers then fall back to patchright's bundled Chromium."""
    override = os.environ.get("CHROME_PATH")
    if override:
        return override
    system = platform.system()
    if system == "Darwin":
        return "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    if system == "Windows":
        return "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"
    # Linux (Docker / Railway): prefer /usr/bin/google-chrome if present
    for candidate in ("/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"):
        if Path(candidate).exists():
            return candidate
    return None


# Real Chrome path — needed for sites that block Patchright's bundled Chromium (e.g. Geekay/Cloudflare, Smyths/Incapsula)
CHROME_PATH = _default_chrome_path()

# ─── CONFIG ───────────────────────────────────────────────────────────────────

# DATA_DIR lets Railway mount a persistent volume (e.g. /data) so state survives redeploys.
DATA_DIR    = Path(os.environ.get("DATA_DIR", "."))
CONFIG_FILE = Path("config_uae.json")
STATE_FILE  = DATA_DIR / "state_uae.json"

# Retailers switched off in code (the user's call). 29 Sep 2026: Gurps dropped
# Legends Own The Game entirely: Pokemon, One Piece and Lorcana. The checkers
# stay in the file; remove a key here to bring one back.
ALWAYS_DISABLED = {"legends_own_the_game", "legends_onepiece", "legends_lorcana"}

# PAUSED 9 Oct 2026 (Gurps' call): from ~06:00 UTC that day Shopify refused
# Railway's shared Amsterdam address with HTTP 429 on Little Things, Toybox,
# Pinca and Otakume; backing off did not clear it (Little Things completed 22
# of ~550 checks in 7 hours). He chose not to move or pay for another server
# and to keep only what works — Amazon and Kinokuniya — while he looks into
# the rest. Everything else is paused here, working retailers included, per
# his instruction "stop all them minus amazon and kino". To bring one back,
# delete its key from this set and redeploy; the checker code is untouched.
# 10 Oct: Virgin, Colorland, Magrudy, Toy Corner and Dabdoob were never
# refused — they are not Shopify-hosted — so they are back on. What stays
# paused is the five Shopify stores Shopify's edge refuses from Railway
# (probed again from a brand-new Singapore address: refused on the first
# request), plus ZGames, which was already off before this.
# 17 Oct 2026: every Shopify store was migrated to curl_cffi safari17_0 and
# unpaused — the block probe proved curl_cffi returns 200 from Railway's
# Singapore IP for littlethingsme.com, pinca.ae, toybox.ae, otakume.com and
# elctoys.com while plain httpx still 429s on the same IP. Only ZGames stays
# paused (Cloudflare blocks datacenter IPs; needs a residential proxy).
PAUSED_RETAILERS = {
    "zgames",
}
# Running: amazon_ae, amazon_onepiece, kinokuniya, kinokuniya_lorcana,
# little_things, little_things_onepiece, lt_30th, littlethings_backend,
# little_things_lorcana, otakume, otakume_onepiece, otakume_lorcana, pinca,
# toybox, elctoys, virgin_megastore, virgin_megastore_onepiece, virgin_sitemap,
# colorland_toys, magrudy, toycorner, dabdoob, and the
# Virgin/Magrudy/Colorland/ToyCorner Lorcana watchers.

# MONITOR_ROLE=home is the slim runner for a machine on a home connection (the
# spare Surface). Retired 17 Oct 2026: every Shopify store now runs on Railway
# via curl_cffi, so home has nothing left to watch. Kept for completeness; see
# home_main(). Railway ("cloud") runs everything plus the Telegram listener.
MONITOR_ROLE   = os.environ.get("MONITOR_ROLE", "cloud").strip().lower()
# Home retired 17 Oct 2026 — every Shopify store now runs on Railway via
# curl_cffi, so the home runner has nothing left to watch.
HOME_RETAILERS = set()

# Retailers the user can disable via env (comma-separated keys: geekay,otakume,...).
DISABLED_RETAILERS = {
    s.strip().lower() for s in os.environ.get("DISABLED_RETAILERS", "").split(",") if s.strip()
} | ALWAYS_DISABLED | (set() if MONITOR_ROLE == "home" else PAUSED_RETAILERS)

# ─── LORCANA GO-LIVE GATE ─────────────────────────────────────────────────────
# The Lorcana watchers stay dormant until this moment, then switch on
# automatically (checked in the monitor loop). Default: 2026-07-19 06:00 UTC
# = 07:00 BST. Override via env LORCANA_GO_LIVE_UTC (ISO, e.g. 2026-07-19T06:00:00Z).
def _parse_go_live() -> datetime:
    raw = os.environ.get("LORCANA_GO_LIVE_UTC", "").strip()
    if raw:
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
        except Exception:
            pass
    return datetime(2026, 7, 24, 0, 0, 0, tzinfo=timezone.utc)  # already past — Lorcana live immediately

LORCANA_GO_LIVE = _parse_go_live()

def lorcana_active() -> bool:
    """True once the clock passes the Lorcana go-live time (7am BST 2026-07-19)."""
    return datetime.now(timezone.utc) >= LORCANA_GO_LIVE


def _config_from_env() -> dict | None:
    """Build a config dict from environment variables (Railway / container deploys).
    Returns None if the required Telegram vars are missing."""
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat  = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat:
        return None
    cfg: dict = {
        "telegram_bot_token": token,
        "telegram_chat_id": chat,
        "intervals": {
            "otakume": 120, "virgin_megastore": 60, "virgin_megastore_onepiece": 60, "legends_own_the_game": 60,
            "colorland_toys": 180, "magrudy": 60, "zgames": 60,
            "geekay": 120, "little_things": 30, "toycorner": 180,
            "kinokuniya": 120, "kinokuniya_event": 120, "elctoys": 120, "virgin_sitemap": 600, "littlethings_backend": 600, "amazon_ae": 600, "pinca": 120, "toybox": 120, "onepiece": 180, "dabdoob": 600, "lorcana": 120, "cruncharcade": 120,
        },
        "urls": {
            "otakume": "https://otakume.com/collections/pokemon",
            "virgin_megastore": "https://www.virginmegastore.ae/en/selection/general-merchandise/pokemon-merchandise/pokemon-tcg/c/n9992162",
            "virgin_megastore_search": "https://www.virginmegastore.ae/en/search?text=pokemon+tcg",
            "virgin_megastore_accented": "https://www.virginmegastore.ae/en/search?text=Pok%C3%A9mon+tcg",
            "virgin_megastore_onepiece": "https://www.virginmegastore.ae/en/search?text=one+piece+card+game",
            # Hybris product sitemap — a product is written here when it is CREATED,
            # usually before it is searchable/purchasable. Earliest possible signal.
            "virgin_sitemap": "https://www.virginmegastore.ae/sitemap/PRODUCT-en-AED.xml",
            "littlethings_sitemap_index": "https://littlethingsme.com/sitemap.xml",
            "littlethings_collections": "https://littlethingsme.com/collections.json?limit=250",
            "amazon_ae": "https://www.amazon.ae/s?k=Pok%C3%A9mon",
            "pinca":  "https://pinca.ae/collections/pokemon-cards/products.json?limit=250",
            "toybox": "https://toybox.ae/collections/pokemon/products.json?limit=250",
            # Dabdoob: Next.js app, client-rendered search + signed API (x-hash), so we
            # use the product sitemap (new listings) + SSR product pages (JSON-LD).
            "dabdoob_sitemap": "https://dabdoob.com/_static_/sitemap/en-AE/products",   # trailing slash 308s
            # Amazon ranks by RELEVANCE, so brand-new listings sink and never
            # reach page 1-4. A newest-first pass surfaced 91 ASINs that the
            # relevance scan never saw — essential for "what comes in".
            "amazon_ae_newest": "https://www.amazon.ae/s?k=Pok%C3%A9mon&s=date-desc-rank",
            "legends_own_the_game": "https://legendsownthegame.com/products/search?keyword=pokemon&categories=176121252",
            "colorland_toys": "https://colorlandtoys.com/search?q=pokemon+tcg&options%5Bprefix%5D=last&type=product",
            "colorland_toys_accented": "https://colorlandtoys.com/search?q=Pok%C3%A9mon+tcg&options%5Bprefix%5D=last&type=product",
            # ELC Toys — Shopify. 'POKEMON TCG' returns just the TCG SKUs;
            # a broader 'pokemon' search floods with plushes/figures.
            "elctoys": "https://elctoys.com/search?q=POKEMON+TCG&options%5Bprefix%5D=last&type=product",
            "elctoys_accented": "https://elctoys.com/search?q=Pok%C3%A9mon+TCG&options%5Bprefix%5D=last&type=product",
            "magrudy": "https://www.magrudy.com/search?q=tcg",
            "zgames": "https://zgames.ae/catalogsearch/result/?q=pokemon+tcg",
            "zgames_accented": "https://zgames.ae/catalogsearch/result/?q=Pok%C3%A9mon+tcg",
            "geekay": "https://www.geekay.com/en/brand/pokemon?goodstuff_genre=571&product_list_order=new&stock=1",
            "little_things": "https://littlethingsme.com/collections/pokemon-tcg/products.json?limit=250",
            "little_things_onepiece": "https://littlethingsme.com/collections/one-piece-tcg/products.json?limit=250",
            "toycorner": "https://toycorner.ae/product-category/trading-cards-toy-corner/anime-trading-cards/pokemon-trading-cards/",
            # Kinokuniya's search is SINGLE-TOKEN: any multi-word query returns
            # "No results" (so the old "pokemon tcg" was permanently blind, and
            # would have missed launch day). "tcg" is 4 pages and every Pokemon
            # TCG title there contains "TCG"; Pokemon-filtering happens in code.
            "kinokuniya": "https://uae.kinokuniya.com/products?is_searching=true&keywords=tcg",
            "kinokuniya_accented": "",
            # Curated Pokémon drop/event page(s). Comma-separate more IDs via env if needed.
            "kinokuniya_event": "https://uae.kinokuniya.com/events/1243",
            # Lorcana search URLs (dormant until 7am BST 2026-07-19 via lorcana_active()).
            "kinokuniya_lorcana": "https://uae.kinokuniya.com/products?is_searching=true&keywords=lorcana",
            "virgin_lorcana_search": "https://www.virginmegastore.ae/en/search?text=lorcana",
            "colorland_lorcana": "https://colorlandtoys.com/search?q=lorcana&options%5Bprefix%5D=last&type=product",
            "toycorner_lorcana": "https://toycorner.ae/?s=lorcana&post_type=product",
        },
    }
    if os.environ.get("LEGENDS_AUTO_CHECKOUT", "").lower() == "true":
        cfg["legends_auto_checkout"] = {
            "enabled": True,
            "watchlist": [s.strip() for s in os.environ.get("LEGENDS_WATCHLIST", "").split(";") if s.strip()],
            "checkout_details": {
                "email":   os.environ.get("CHECKOUT_EMAIL", ""),
                "name":    os.environ.get("CHECKOUT_NAME", ""),
                "phone":   os.environ.get("CHECKOUT_PHONE", ""),
                "address": os.environ.get("CHECKOUT_ADDRESS", ""),
                "city":    os.environ.get("CHECKOUT_CITY", ""),
                "state":   os.environ.get("CHECKOUT_STATE", ""),
                "zip":     os.environ.get("CHECKOUT_ZIP", ""),
            },
        }
    if os.environ.get("LITTLETHINGS_AUTO_CART", "").lower() == "true":
        cfg["littlethings_auto_cart"] = {
            "enabled": True,
            "watchlist": [s.strip() for s in os.environ.get("LITTLETHINGS_WATCHLIST", "").split(";") if s.strip()],
        }
    return cfg


def load_config() -> dict:
    # Local file takes precedence (existing dev workflow unchanged).
    if CONFIG_FILE.exists():
        return json.loads(CONFIG_FILE.read_text())
    # Fallback: build from env (Railway / Docker / CI).
    env_cfg = _config_from_env()
    if env_cfg is not None:
        return env_cfg
    raise FileNotFoundError(
        "config_uae.json not found and TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID env vars not set."
    )


CFG                 = load_config()
TELEGRAM_BOT_TOKEN  = CFG["telegram_bot_token"]
TELEGRAM_CHAT_ID    = CFG["telegram_chat_id"]
INTERVALS           = CFG["intervals"]
URLS                = CFG["urls"]

# Optional second recipient — gets every alert N seconds after the primary chat.
# Unset both to disable. Defaults: no delayed forward.
TELEGRAM_CHAT_ID_DELAYED = os.environ.get("TELEGRAM_CHAT_ID_DELAYED", "").strip()
TELEGRAM_DELAY_SECONDS   = int(os.environ.get("TELEGRAM_DELAY_SECONDS", "120"))

TELEGRAM_ENABLED = (
    TELEGRAM_BOT_TOKEN != "YOUR_BOT_TOKEN"
    and TELEGRAM_CHAT_ID != "YOUR_CHAT_ID"
)

# ─── LOGGING ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.handlers.RotatingFileHandler(str(DATA_DIR / "monitor_uae.log") if MONITOR_ROLE == "home" else "monitor_uae.log",
                                             maxBytes=10_000_000, backupCount=3, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)

# ─── USER AGENTS (Chrome / Firefox / Safari mix) ──────────────────────────────

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
]


def get_headers(referer: str = "") -> dict:
    h = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-GB,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "same-origin" if referer else "none",
        "Cache-Control": "no-cache",
        "DNT": "1",
    }
    if referer:
        h["Referer"] = referer
    return h


def get_json_headers() -> dict:
    """Headers for Shopify JSON API calls."""
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "application/json",
        "Accept-Language": "en-GB,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
    }


# ─── STATE ────────────────────────────────────────────────────────────────────

def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            st = json.loads(STATE_FILE.read_text())
            _PRICE_LOWS.update(st.get("_price_lows") or {})
            return st
        except (json.JSONDecodeError, Exception):
            pass
    return {
        "otakume":              {},
        "virgin_megastore":     {},
        "virgin_megastore_onepiece": {},
        "legends_own_the_game": {},
        "colorland_toys":       {},
        "magrudy":              {},
        "zgames":               {},
        "geekay":               {},
        "little_things":        {},
        "toycorner":            {},
        "kinokuniya":           {},
        "kinokuniya_event":     {},
        "elctoys":              {},
        "virgin_sitemap":       {},
        "littlethings_backend": {},
        "amazon_ae":            {},
        "pinca":                {},
        "toybox":               {},
        "otakume_onepiece":     {},
        "legends_onepiece":     {},
        "amazon_onepiece":      {},
        "dabdoob":              {},
        "cruncharcade":         {},
    }


def save_state(state: dict) -> None:
    """Atomic write: a SIGKILL mid-write previously truncated state_uae.json,
    which load_state silently swallowed → every retailer re-baselined."""
    try:
        state["_price_lows"] = _PRICE_LOWS          # price-drop "new low" memory survives restarts
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2))
        os.replace(tmp, STATE_FILE)
    except Exception as exc:
        log.error("save_state failed: %s", exc)


# ─── EVENT LOG (drop-timing history) ──────────────────────────────────────────
# Append-only JSONL on the persistent volume. Railway log retention is short and
# per-deployment, so stock history is otherwise destroyed on every redeploy.
# One line per stock change → lets us learn each store's upload window.

EVENTS_FILE = DATA_DIR / "events.jsonl"


def log_event(site: str, kind: str, product: dict) -> None:
    """Record a stock change. kind: new | restock | oos.
    Never raises — telemetry must never break a check."""
    try:
        rec = {
            "ts":     datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "site":   site,
            "kind":   kind,
            "title":  (product.get("title") or "")[:120],
            "price":  product.get("price"),
            "url":    product.get("url"),
        }
        with EVENTS_FILE.open("a") as fh:
            fh.write(json.dumps(rec) + "\n")
    except Exception as exc:
        log.debug("log_event failed: %s", exc)


def log_events(site: str, kind: str, products: list) -> None:
    for p in products or []:
        log_event(site, kind, p)


# ─── HONEST HEALTH SIGNAL ─────────────────────────────────────────────────────
# Previously health was `bool(state[site])`, which stays truthy forever once a
# site has baselined — so a store blind for a week still showed ✅ with a fresh
# timestamp (exactly how Otakume's dead filter went unnoticed for hours).
# Checkers now stamp a success time; "healthy" means *succeeded recently*.

# Display names + Shopify cart hosts, shared by the status/stock commands.
RETAILER_LABELS = {
    "little_things":             "🛍️ Little Things",
    "little_things_onepiece":    "🏴\u200d☠️ Little Things (OP)",
    "elctoys":                   "🧸 ELC Toys",
    "virgin_sitemap":            "🗺️ Virgin Sitemap Watch",
    "virgin_watch":              "🔎 Virgin Hidden Listings",
    "virgin_watch_onepiece":     "🏴‍☠️ Virgin Hidden Listings (OP)",
    "littlethings_backend":      "🗺️ Little Things Backend",
    "amazon_ae":                 "📦 Amazon.ae",
    "pinca":                     "🅿️ Pinca",
    "toybox":                    "🧸 Toybox",
    "otakume_onepiece":          "🏴\u200d☠️ Otakume (OP)",
    "legends_onepiece":          "🏴\u200d☠️ Legends (OP)",
    "amazon_onepiece":           "🏴\u200d☠️ Amazon (OP)",
    "dabdoob":                   "🧸 Dabdoob",
    "cruncharcade":              "🎮 Crunch Arcade",
    "waditcg":                   "🏜️ Wadi TCG",
    "waditcg_onepiece":          "🏴\u200d☠️ Wadi TCG (OP)",
    "duneztcg":                  "🏜️ DunezTCG",
    "duneztcg_onepiece":         "🏴\u200d☠️ DunezTCG (OP)",
    "cardscapital":              "🏜️ Card Capital",
    "boredgame":                 "🎲 Bored Game Co",
    "boredgame_onepiece":        "🏴\u200d☠️ Bored Game Co (OP)",
    "colorland_toys":            "🧩 Colorland Toys",
    "toycorner":                 "🧸 Toy Corner",
    "otakume":                   "🟡 Otakume",
    "virgin_megastore":          "🇦🇪 Virgin Megastore",
    "virgin_megastore_onepiece": "🏴\u200d☠️ Virgin (OP)",
    "legends_own_the_game":      "🎴 Legends",
    "magrudy":                   "📚 Magrudy",
    "kinokuniya":                "📚 Kinokuniya",
    "kinokuniya_event":          "🎴 Kinokuniya Event",
    "zgames":                    "🕹️ ZGames",
}

# Stores where a /cart/{variant_id}:1 permalink works (Shopify).
CART_HOSTS = {
    "little_things":          "littlethingsme.com",
    "little_things_onepiece": "littlethingsme.com",
    "elctoys":                "elctoys.com",
    "littlethings_backend":   "littlethingsme.com",
    "pinca":                  "pinca.ae",
    "toybox":                 "toybox.ae",
}


def mark_ok(state: dict, site: str) -> None:
    """Called by a checker only when it actually completed and parsed products."""
    state.setdefault("_last_ok", {})[site] = time.time()


def check_is_stale(state: dict, site: str, interval: float) -> bool:
    """True if the site hasn't had a successful check in 3x its poll interval."""
    last = (state.get("_last_ok") or {}).get(site)
    if last is None:
        return False  # never succeeded yet — don't cry wolf during first pass
    return (time.time() - last) > max(3 * interval, 300)


# ─── TELEGRAM ─────────────────────────────────────────────────────────────────

MAX_TG_LENGTH = 4000  # Telegram limit is 4096, keep headroom

# Mutable heartbeat — monitor_loop writes, watchdog reads
HEARTBEAT: dict = {"last": 0.0}


async def _send_delayed_forward(original_message: str, client: httpx.AsyncClient) -> None:
    """Fire-and-forget: after N seconds, send the same message to the secondary chat.
    Wrapped in try/except so any failure (cancellation, network) never crashes the caller."""
    try:
        await asyncio.sleep(TELEGRAM_DELAY_SECONDS)
        # Re-chunk independently — original_message is the full pre-split text
        msg = original_message
        chunks = []
        while len(msg) > MAX_TG_LENGTH:
            split_at = msg.rfind("\n", 0, MAX_TG_LENGTH)
            if split_at == -1:
                split_at = MAX_TG_LENGTH
            chunks.append(msg[:split_at])
            msg = msg[split_at:].lstrip("\n")
        chunks.append(msg)
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        for chunk in chunks:
            try:
                resp = await client.post(
                    url,
                    json={
                        "chat_id": TELEGRAM_CHAT_ID_DELAYED,
                        "text": chunk,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                    },
                    timeout=15,
                )
                if resp.status_code != 200:
                    log.warning("Delayed forward error %s: %s", resp.status_code, resp.text[:160])
                else:
                    log.info("Delayed forward sent (%d chars)", len(chunk))
                await asyncio.sleep(0.5)
            except Exception as exc:
                log.warning("Delayed forward chunk failed: %s", exc)
    except asyncio.CancelledError:
        pass
    except Exception as exc:
        log.warning("Delayed forward outer error: %s", exc)


async def send_telegram(message: str, client: httpx.AsyncClient, *, forward: bool = True) -> int | None:
    """Send a Telegram message, splitting if needed. Returns message_id of first chunk.
    forward=False keeps it out of the secondary chat (monitor-health notes)."""
    if not TELEGRAM_ENABLED:
        log.info("[TELEGRAM DISABLED] %s", message[:120])
        return None

    # Schedule the delayed forward BEFORE we await the primary send, so its
    # 120s timer starts from approximately the same moment we send to the user.
    if TELEGRAM_CHAT_ID_DELAYED and forward:
        asyncio.create_task(_send_delayed_forward(message, client))

    chunks = []
    while len(message) > MAX_TG_LENGTH:
        split_at = message.rfind("\n", 0, MAX_TG_LENGTH)
        if split_at == -1:
            split_at = MAX_TG_LENGTH
        chunks.append(message[:split_at])
        message = message[split_at:].lstrip("\n")
    chunks.append(message)

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    first_id: int | None = None
    for chunk in chunks:
        try:
            resp = await client.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": chunk,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": True,
                },
                timeout=15,
            )
            if resp.status_code != 200:
                log.error("Telegram error %s: %s", resp.status_code, resp.text[:200])
            else:
                if first_id is None:
                    first_id = resp.json().get("result", {}).get("message_id")
                # Log the headline too — without it the logs only ever showed
                # "(572 chars)" and which alert fired was unknowable afterwards.
                head = re.sub(r"<[^>]+>", "", chunk.split("\n", 1)[0]).strip()[:90]
                log.info("Telegram message sent (%d chars): %s", len(chunk), head)
            await asyncio.sleep(0.5)
        except Exception as exc:
            log.error("Telegram send failed: %s", exc)
    return first_id


async def edit_telegram(message_id: int, message: str, client: httpx.AsyncClient) -> bool:
    """Edit an existing Telegram message. Returns True on success."""
    if not TELEGRAM_ENABLED:
        return True
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    try:
        resp = await client.post(
            url,
            json={
                "chat_id":                  TELEGRAM_CHAT_ID,
                "message_id":               message_id,
                "text":                     message[:MAX_TG_LENGTH],
                "parse_mode":               "HTML",
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        # 400 with "message is not modified" is fine — not a real error
        if resp.status_code == 400 and "not modified" in resp.text:
            return True
        return resp.status_code == 200
    except Exception as exc:
        log.error("Telegram edit failed: %s", exc)
        return False


async def run_watchdog(holder: dict, client: httpx.AsyncClient, respawn=None) -> None:
    """
    Runs alongside monitor_loop. holder["task"] is the live monitor task, so the
    watchdog keeps watching across self-heal restarts.

    • Heartbeat stale > 10 min → alert AND auto-restart the loop
    • Task crashes            → alert AND auto-restart the loop

    Previously it only *told* the user to send stop/start, which meant a 3am
    stall or crash left the monitor dead until a human intervened. With respawn
    supplied it now recovers itself, backing off on repeated failures.
    """
    STALE_THRESHOLD = 600   # 10 minutes
    CHECK_EVERY     = 120   # check every 2 minutes
    alert_sent      = False
    restarts        = 0
    MAX_RESTARTS    = 5     # then stop trying and leave the alert standing

    async def _self_heal(reason: str) -> bool:
        nonlocal restarts
        if respawn is None or restarts >= MAX_RESTARTS:
            return False
        restarts += 1
        old = holder.get("task")
        if old and not old.done():
            old.cancel()
            try:
                await old
            except (asyncio.CancelledError, Exception):
                pass
        HEARTBEAT["last"] = 0.0
        holder["task"] = respawn()
        log.warning("Watchdog self-heal #%d (%s) — monitor restarted", restarts, reason)
        await send_telegram(
            f"🔄 <b>Monitor auto-restarted</b> ({reason})\n\n"
            f"Recovery attempt {restarts}/{MAX_RESTARTS}. No action needed.",
            client,
        )
        return True

    # Grace period — let the loop start up before we start watching
    await asyncio.sleep(60)

    while True:
        await asyncio.sleep(CHECK_EVERY)
        task = holder.get("task")

        # ── Task died? ────────────────────────────────────────────────────
        if task is None or task.done():
            if task is not None and not task.cancelled():
                try:
                    exc = task.exception()
                except (asyncio.CancelledError, asyncio.InvalidStateError):
                    exc = None
                if exc:
                    await send_telegram(
                        f"🚨 <b>Monitor crashed!</b>\n\n"
                        f"<code>{type(exc).__name__}: {exc}</code>",
                        client,
                    )
                    if await _self_heal("crash"):
                        continue
                    await send_telegram(
                        "❗ Auto-restart limit reached. Send <code>start</code> to retry.", client
                    )
            return  # stopped deliberately, or we've given up

        # ── Heartbeat stale? ──────────────────────────────────────────────
        age = time.monotonic() - HEARTBEAT["last"]
        if HEARTBEAT["last"] > 0 and age > STALE_THRESHOLD:
            if not alert_sent:
                await send_telegram(
                    "🚨 <b>Monitor is not responding!</b>\n\n"
                    "The loop has been silent for over 10 minutes — restarting it now.",
                    client,
                )
                alert_sent = True
            if await _self_heal("stalled"):
                alert_sent = False
                continue
        else:
            if alert_sent:
                await send_telegram("✅ <b>Monitor has recovered.</b>", client)
            alert_sent = False


async def poll_telegram(offset: int, client: httpx.AsyncClient) -> list:
    """Long-poll Telegram for new messages. Blocks up to 30s."""
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    try:
        resp = await client.get(
            url,
            params={"offset": offset, "timeout": 30},
            timeout=35,
        )
        if resp.status_code == 200:
            return resp.json().get("result", [])
    except Exception as exc:
        log.error("Telegram poll error: %s", exc)
        await asyncio.sleep(5)
    return []


# ─── HELPERS ──────────────────────────────────────────────────────────────────

def strip_accents(text: str) -> str:
    """Lowercase and strip diacritics: 'Pokémon' → 'pokemon'.

    Retailers list the same product both ways ('Pokemon TCG …' and
    'Pokémon TCG …'), so every title match must normalise first or the
    accented spelling is silently dropped."""
    return "".join(
        ch for ch in unicodedata.normalize("NFD", (text or "").lower())
        if unicodedata.category(ch) != "Mn"
    )


# Brands/product lines Gurps never wants alerts for (accessories, figures,
# model kits — not sealed TCG). Matched accent-insensitively as substrings.
EXCLUDED_TITLE_WORDS = ("evoretro", "blokees", "funko", "plamo", "takara tomy")


def title_excluded(title: str) -> bool:
    """True if the title contains an excluded brand (EVORETRO cases, Blokees,
    Funko figures, Plamo model kits)."""
    t = strip_accents(title)
    return any(w in t for w in EXCLUDED_TITLE_WORDS)


def is_pokemon_title(title: str) -> bool:
    """True if a product title looks like a Pokemon product (accent-insensitive),
    excluding blocked brands (EVORETRO/Blokees/Funko/Plamo)."""
    t = strip_accents(title)
    if any(w in t for w in EXCLUDED_TITLE_WORDS):
        return False
    return "pokemon" in t or "pikachu" in t


# ─── PRICE CHANGE DETECTION ───────────────────────────────────────────────────
# Nothing tracked price before, so a listing going live near RRP and then being
# re-priced (or a scalper price falling back to RRP) was invisible. A drop is
# the buy signal; rises are logged but alerted quietly.

PRICE_ALERT_MIN_PCT = float(os.environ.get("PRICE_ALERT_MIN_PCT", "5"))


def price_value(price) -> float | None:
    """'AED 1,205.63' / 'AED 99.00' / 1205.63 -> float. None if unparseable."""
    if price is None:
        return None
    if isinstance(price, (int, float)):
        return float(price)
    m = re.search(r"[\d][\d,\s]*(?:\.\d+)?", str(price))
    if not m:
        return None
    try:
        return float(m.group(0).replace(",", "").replace(" ", ""))
    except Exception:
        return None


def detect_price_changes(prev: dict, current: dict, min_pct: float | None = None):
    """Compare prices between two product maps.

    Returns (drops, rises); each entry is (product, old_price_str, new_price_str,
    pct_change). Only moves of at least min_pct are reported, so rounding and
    VAT jitter don't spam."""
    if min_pct is None:
        min_pct = PRICE_ALERT_MIN_PCT
    drops, rises = [], []
    for k, cur in (current or {}).items():
        old = (prev or {}).get(k)
        if not isinstance(old, dict) or not isinstance(cur, dict):
            continue
        ov, nv = price_value(old.get("price")), price_value(cur.get("price"))
        if ov is None or nv is None or ov <= 0 or nv <= 0 or ov == nv:
            continue
        pct = (nv - ov) / ov * 100.0
        if abs(pct) < min_pct:
            continue
        (drops if nv < ov else rises).append((cur, old.get("price"), cur.get("price"), pct))
    return drops, rises


PRICE_LOW_WINDOW = 7 * 86400
_PRICE_LOWS: dict = {}     # state_key -> {product: [lowest price seen, when]}; persisted via state


async def alert_price_changes(state_key: str, headline: str, prev: dict, current: dict,
                              client: httpx.AsyncClient, state: dict | None = None) -> None:
    """Send a price-drop alert (loud) and a price-rise note (quiet).

    A drop only alerts when it is the lowest price seen for that product in
    PRICE_LOW_WINDOW: prices that bounce between sellers (Amazon: 199 -> 189 ->
    199 -> 189) sent a "PRICE DROP" every time they dipped back (25 Nov 2026:
    96 in 48 h)."""
    drops, rises = detect_price_changes(prev, current)
    lows = _PRICE_LOWS.setdefault(state_key, {})
    now = time.time()
    new_lows = []
    for d in drops:
        key = str(d[0].get("url") or d[0].get("title") or "")
        nv = price_value(d[0].get("price"))
        low = lows.get(key)
        if nv is not None and (low is None or now - low[1] > PRICE_LOW_WINDOW or nv < low[0] - 0.009):
            new_lows.append(d)
    for k, v in (current or {}).items():           # remember every price seen, not just alerted ones
        if not isinstance(v, dict):
            continue
        key = str(v.get("url") or v.get("title") or k)
        pv = price_value(v.get("price"))
        if pv is None or pv <= 0:
            continue
        low = lows.get(key)
        if low is None or now - low[1] > PRICE_LOW_WINDOW or pv <= low[0]:
            lows[key] = [pv, now if (low is None or pv < low[0] or now - low[1] > PRICE_LOW_WINDOW) else low[1]]
    if len(drops) != len(new_lows):
        log.info("%s: %d price drop(s) not a new 7-day low (not alerting)", state_key, len(drops) - len(new_lows))
    drops = new_lows
    if drops:
        lines = [f"<b>💰 {headline} — {len(drops)} PRICE DROP(S)!</b>"]
        for pd, oldp, newp, pct in sorted(drops, key=lambda x: x[3]):
            stock = "✅" if pd.get("available") else "❌"
            lines.append(f'  {stock} <a href="{pd.get("url","")}">{pd.get("title","")[:70]}</a>\n'
                         f'     <s>{oldp}</s> → <b>{newp}</b>  ({pct:+.0f}%)')
        await send_telegram("\n".join(lines), client)
        log_events(state_key, "price_drop", [d[0] for d in drops])
    if rises:
        log.info("%s: %d price rise(s) (largest %+.0f%%)", state_key, len(rises),
                 max(r[3] for r in rises))


def product_key(title: str) -> str:
    """Normalise a product title to a stable dictionary key."""
    return title.lower().strip().replace(" ", "-").replace("/", "-")[:80]


def fmt_product(prod: dict, status_icon: str = "") -> str:
    icon = status_icon or ("✅" if prod.get("available") else "❌")
    price = prod.get("price", "")
    price_str = f" — {price}" if price and price != "N/A" else ""
    url = prod.get("url", "")
    title = prod.get("title", "Unknown")
    if url:
        return f'  {icon} <a href="{url}">{title}</a>{price_str}'
    return f"  {icon} {title}{price_str}"


# ─── OTAKUME ──────────────────────────────────────────────────────────────────

async def check_otakume(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Otakume...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1.5, 4))

        # Otakume paginates at 16 products/page, so page 1 alone misses most of
        # the collection. Walk pages until one yields nothing new.
        # partial=True means a page failed mid-walk (Otakume 503s under our
        # cadence) — the scrape is incomplete, so downstream must NOT treat
        # missing products as gone, and must NOT baseline from it (a partial
        # baseline makes the next clean scrape re-alert everything it missed).
        product_links = []
        seen_hrefs: set[str] = set()
        partial = False
        for page_num in range(1, 8):  # safety cap
            page_url = URLS["otakume"] if page_num == 1 else f"{URLS['otakume']}?page={page_num}"

            resp = None
            for attempt in range(2):  # one retry on transient 5xx
                resp = await _shopify_get(page_url, referer="https://otakume.com/", timeout=25, label="Otakume")
                if resp.status_code == 200 or resp.status_code < 500:
                    break
                await asyncio.sleep(random.uniform(4, 7))

            if resp.status_code != 200:
                log.warning("Otakume returned HTTP %s on page %d", resp.status_code, page_num)
                if page_num == 1:
                    return state
                partial = True
                break

            if page_num == 1:
                log.info("Otakume: response %d chars, encoding=%s", len(resp.text), resp.encoding)
            soup = BeautifulSoup(resp.text, "html.parser")

            page_links = soup.select("a[href*='/products/']")
            fresh = [a for a in page_links if a.get("href", "") not in seen_hrefs]
            if not fresh:
                break
            seen_hrefs.update(a.get("href", "") for a in fresh)
            product_links.extend(fresh)
            await asyncio.sleep(random.uniform(1, 2))

        log.info("Otakume: found %d product links across %d page(s)%s",
                 len(product_links), page_num, " [PARTIAL]" if partial else "")

        for item in product_links:
            # Title from image alt attribute
            img = item.select_one("img")
            title = img.get("alt", "") if img else ""
            if not title or len(title) < 3:
                continue
            if title_excluded(title):
                continue

            # Product URL
            href = item.get("href", "")
            url = href if href.startswith("http") else f"https://otakume.com{href}"

            # Price — look for price element in or near the product item
            price_el = item.select_one("[class*='price'], .price, [data-price]")
            price_text = price_el.get_text(strip=True) if price_el else "N/A"
            price = price_text if "£" in price_text or "$" in price_text else price_text

            # Availability — check for sold out indicators
            oos_el = item.select_one(".sold-out, .out-of-stock, [class*='sold'], [class*='unavailable']")
            available = not oos_el

            product_id = title.lower().replace(" ", "-").replace("/", "-")[:70]
            current[product_id] = {
                "title":     title,
                "available": available,
                "price":     price,
                "url":       url,
            }

        if not current:
            log.warning("Otakume: no products found — page may have changed")
            return state
        mark_ok(state, "otakume")

        log.info("Otakume: products found: %s",
                 ", ".join(p["title"] for p in current.values()))

        prev = state.get("otakume", {})
        first_run = len(prev) == 0

        # Never baseline from an incomplete walk: products on the failed pages
        # would be absent from state and re-alert as "new" on the next clean
        # scrape. Wait for a complete pass instead.
        if first_run and partial:
            log.warning("Otakume: partial scrape on first run — deferring baseline until a clean pass")
            return state

        if first_run:
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]

            lines = [f"<b>🟡 OTAKUME — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>Currently In Stock:</b>")
                for p in in_stock:
                    lines.append(fmt_product(p))
            if out_stock:
                lines.append("\n❌ <b>Currently Out of Stock:</b>")
                for p in out_stock:
                    lines.append(fmt_product(p))

            await send_telegram("\n".join(lines), client)
            log.info("Otakume: baseline sent (%d products)", len(current))

        else:
            new_products = []
            restocked    = []
            went_oos     = []

            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] != prev[pid]["available"]:
                    if prod["available"]:
                        restocked.append(prod)
                    else:
                        went_oos.append(prod)

            if new_products:
                lines = [f"<b>🆕 OTAKUME — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
                log_events("otakume", "new", new_products)

            if restocked:
                lines = ["<b>🟢 OTAKUME — Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events("otakume", "restock", restocked)

            if went_oos:
                lines = ["<b>🔴 OTAKUME — Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
                log_events("otakume", "oos", went_oos)

            await alert_price_changes("otakume", "🟡 OTAKUME", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("Otakume: no changes")

        # Grace window for scrape flicker: Otakume's CDN intermittently serves
        # page variants missing a product, so a product can vanish from one
        # check and return the next. If we dropped it from state immediately,
        # every return would re-alert as "new" (observed: Pitch Black Booster
        # Bundle re-pinging all morning). Keep missing products in state for
        # OTAKUME_MISS_GRACE consecutive misses before treating them as truly
        # delisted — after that, a reappearance is a genuine relist (Otakume
        # delists on sellout, so relist = restock) and SHOULD alert.
        OTAKUME_MISS_GRACE = 30  # complete checks (~30-60 min)
        merged = dict(current)
        for pid, prod in prev.items():
            if pid in current:
                continue
            # Only age misses on a COMPLETE scrape — on a partial one the
            # product may simply be on a page that 503'd, so carry unchanged.
            misses = prod.get("_misses", 0) + (0 if partial else 1)
            if misses <= OTAKUME_MISS_GRACE:
                kept = dict(prod)
                kept["_misses"] = misses
                merged[pid] = kept
            # else: drop for real — gone long enough to be a true delist
        # Products present this check reset their miss counter implicitly
        # (fresh dicts from current have no _misses key).
        state["otakume"] = merged

    except Exception as exc:
        log.error("Otakume check failed: %s", exc)

    return state


# ─── VIRGIN MEGASTORE ─────────────────────────────────────────────────────────

async def check_virgin_megastore(
    state: dict,
    client: httpx.AsyncClient,
    *,
    url_keys: tuple = ("virgin_megastore", "virgin_megastore_search", "virgin_megastore_accented"),
    state_key: str = "virgin_megastore",
    log_name: str = "Virgin Megastore",
    headline: str = "🇦🇪 VIRGIN MEGASTORE",
    keyword_filter: str = "pok",
) -> dict:
    """Virgin Megastore — SAP Hybris, product grid is server-rendered.

    Uses curl_cffi (impersonating Chrome's TLS fingerprint) instead of httpx:
    httpx on Railway's datacenter IP gets 403 because Cloudflare can tell it's
    Python from the TLS handshake alone. curl_cffi sends a ClientHello
    indistinguishable from real Chrome, which bypasses Virgin's anti-bot layer
    from the same IP that httpx can't get through. The `client` param is
    retained for Telegram calls and compatibility with the dispatch loop.

    Fetches every URL in url_keys and merges the products (dedup by key). This
    lets one category page be augmented with plain + accented keyword searches
    (e.g. 'pokemon tcg' and 'Pokémon tcg') so accented titles aren't missed.
    Results from search-type URLs (…/search?text=…) are filtered to titles
    containing keyword_filter to strip unrelated search noise; category pages
    are kept whole. Set keyword_filter='' to disable filtering."""
    log.info("Checking %s...", log_name)

    # Lazy import — isolates the dependency and keeps the file importable even
    # if curl_cffi isn't installed yet (first Railway deploy with new reqs).
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc)
        raise

    try:
        await asyncio.sleep(random.uniform(1, 3))

        urls = [(k, URLS.get(k)) for k in url_keys]
        urls = [(k, u) for k, u in urls if u]
        current: dict[str, dict] = {}
        any_ok = False

        async with AsyncSession(impersonate="chrome") as cf:
            # Warm up cookies by hitting the homepage first; Cloudflare sets
            # session cookies on the first visit that are required on deep links.
            try:
                await cf.get("https://www.virginmegastore.ae/en/", timeout=15)
            except Exception:
                pass  # best-effort; the real request still carries what we got

            for key, page_url in urls:
                resp = await cf.get(
                    page_url,
                    headers={"Referer": "https://www.virginmegastore.ae/en/"},
                    timeout=25,
                )
                if resp.status_code != 200:
                    log.warning("%s returned HTTP %s for %s", log_name, resp.status_code, key)
                    continue
                any_ok = True
                is_search = "search?text=" in page_url

                soup = BeautifulSoup(resp.text, "html.parser")
                added = 0
                for item in soup.select(".product-item"):
                    name_el = item.select_one("a.product-list__name")
                    if not name_el:
                        continue
                    title = name_el.get_text(strip=True)
                    if not title or len(title) < 3:
                        continue
                    if title_excluded(title):
                        continue

                    # Strip search noise: on keyword-search pages keep only
                    # titles matching the filter (category pages keep all).
                    if is_search and keyword_filter and keyword_filter not in strip_accents(title):
                        continue

                    href = name_el.get("href", "")
                    url  = href if href.startswith("http") else f"https://www.virginmegastore.ae{href}"

                    currency = item.select_one(".price__currency")
                    number   = item.select_one(".gtm-price-number")
                    if currency and number:
                        price = f"{currency.get_text(strip=True)} {number.get_text(strip=True)}"
                    else:
                        price = "N/A"

                    oos_el    = item.select_one("[class*='out-of-stock'], [class*='sold-out'], [class*='unavailable']")
                    available = not oos_el

                    pkey = product_key(title)
                    current[pkey] = {"title": title, "url": url, "price": price, "available": available}
                    added += 1

                log.info("%s: %s → %d product(s) merged", log_name, key, added)
                await asyncio.sleep(random.uniform(0.5, 1.5))

        if not any_ok:
            log.warning("%s: all URLs failed — skipping state update", log_name)
            raise RuntimeError("all URLs failed")
        if not current:
            log.warning("%s: no products found — selectors may need updating", log_name)
            raise RuntimeError("no products parsed")

        log.info("%s: %d unique products across %d URL(s)", log_name, len(current), len(urls))
        mark_ok(state, state_key)

        prev      = state.get(state_key, {})
        first_run = len(prev) == 0

        if first_run:
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]
            lines = [f"<b>{headline} — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock:
                    lines.append(fmt_product(p))
            if out_stock:
                lines.append("\n❌ <b>Out of Stock:</b>")
                for p in out_stock:
                    lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
            log.info("%s: baseline sent (%d products)", log_name, len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] != prev[pid]["available"]:
                    (restocked if prod["available"] else went_oos).append(prod)

            if new_products:
                lines = [f"<b>🆕 {headline} — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
                log_events(state_key, "new", new_products)
            if restocked:
                lines = [f"<b>🟢 {headline} — Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events(state_key, "restock", restocked)
            if went_oos:
                lines = [f"<b>🔴 {headline} — Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
                log_events(state_key, "oos", went_oos)
            await alert_price_changes(state_key, headline, prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("%s: no changes", log_name)

        state[state_key] = current

    except Exception as exc:
        log.error("%s check failed: %s", log_name, exc)
        raise

    return state


async def check_virgin_megastore_onepiece(state: dict, client: httpx.AsyncClient) -> dict:
    """Virgin Megastore — One Piece Card Game search results."""
    return await check_virgin_megastore(
        state, client,
        url_keys=("virgin_megastore_onepiece",),
        state_key="virgin_megastore_onepiece",
        log_name="Virgin Megastore (OP)",
        headline="🏴‍☠️ VIRGIN MEGASTORE (OP)",
        keyword_filter="one piece",
    )


# ─── VIRGIN MEGASTORE — PRODUCT SITEMAP WATCH (earliest-signal) ───────────────

# URL-slug terms to watch. Slugs are hyphenated, so terms are matched against
# the slug with hyphens turned into spaces and accents stripped.
# Override via env: VIRGIN_SITEMAP_TERMS="pokemon,pikachu,30th anniversary"
VIRGIN_SITEMAP_TERMS = [
    t.strip().lower() for t in os.environ.get(
        "VIRGIN_SITEMAP_TERMS", "pokemon,pikachu,30th anniversary"
    ).split(",") if t.strip()
]


def _slug_title(url: str) -> str:
    """'/.../razer-kraken---pokemon-espeon-edition/p/1160211' -> 'Razer Kraken - Pokemon Espeon Edition'."""
    m = re.search(r"/([^/]+)/p/\d+", url)
    slug = m.group(1) if m else url.rstrip("/").rsplit("/", 1)[-1]
    words = re.sub(r"-{2,}", " | ", slug).replace("-", " ").replace(" | ", " - ").split()
    return " ".join(w.upper() if re.fullmatch(r"(tcg|ex|psa|\d+[a-z]?)", w) else (w if w == "-" else w.capitalize()) for w in words)


def _sitemap_term(url: str) -> str | None:
    hay = strip_accents(re.sub(r"[-_/]+", " ", url))
    for t in VIRGIN_SITEMAP_TERMS:
        if t in hay:
            return t
    return None


async def check_virgin_sitemap(state: dict, client: httpx.AsyncClient) -> dict:
    """Diff Virgin's full product sitemap (~49k URLs) for NEW URLs matching the
    watch terms. Because Hybris emits a sitemap entry when a product is created
    in the catalogue — typically before search indexing and before it goes on
    sale — this fires hours/days ahead of the regular search-based checker.

    First run baselines silently (one summary line, no product wall). After
    that, only genuinely new matching URLs alert. Removed URLs are ignored."""
    log.info("Checking Virgin product sitemap...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc)
        raise

    try:
        await asyncio.sleep(random.uniform(1, 3))
        async with AsyncSession(impersonate="chrome") as cf:
            try:
                await cf.get("https://www.virginmegastore.ae/en/", timeout=15)
            except Exception:
                pass
            resp = await cf.get(
                URLS["virgin_sitemap"],
                headers={"Referer": "https://www.virginmegastore.ae/en/"},
                timeout=60,
            )
        if resp.status_code != 200:
            log.warning("Virgin sitemap: HTTP %s", resp.status_code)
            return state

        body = resp.text
        if not body.lstrip().startswith("<"):
            try:
                import gzip
                body = gzip.decompress(resp.content).decode("utf-8", "ignore")
            except Exception:
                pass

        all_urls = re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", body)
        if len(all_urls) < 1000:
            # A real product sitemap is tens of thousands of URLs. Anything tiny
            # is a challenge page / truncated response — never diff against it,
            # or every product would re-alert as "new" on the next good fetch.
            log.warning("Virgin sitemap: only %d URLs parsed — treating as failed fetch", len(all_urls))
            return state

        matched: dict[str, dict] = {}
        for u in all_urls:
            term = _sitemap_term(u)
            if not term:
                continue
            title = _slug_title(u)
            if title_excluded(title):
                continue
            matched[u] = {"title": title, "url": u, "price": "N/A", "available": True, "term": term}

        log.info("Virgin sitemap: %d URLs total, %d match watch terms", len(all_urls), len(matched))
        mark_ok(state, "virgin_sitemap")
        # Newest product code in the catalogue: where discover_virgin_codes
        # starts looking for brand-new pages that are not in the sitemap yet.
        codes = [int(m.group(1)) for u in all_urls for m in [_VIRGIN_CODE_RE.search(u)] if m]
        if codes:
            state.setdefault("_virgin_watch_meta", {})["sitemap_max"] = max(codes)

        prev = state.get("virgin_sitemap") or {}
        if not prev:
            by_term: dict[str, int] = {}
            for v in matched.values():
                by_term[v["term"]] = by_term.get(v["term"], 0) + 1
            summary = ", ".join(f"{n} × '{t}'" for t, n in sorted(by_term.items()))
            await send_telegram(
                f"<b>🗺️ VIRGIN SITEMAP WATCH — armed</b>\n"
                f"Baselined {len(matched)} product URLs ({summary}).\n"
                f"<i>You'll be alerted when a NEW matching product page is created — "
                f"usually before it's searchable or on sale.</i>",
                client,
            )
            log.info("Virgin sitemap: baseline armed (%d URLs)", len(matched))
        else:
            new = [v for u, v in matched.items() if u not in prev]
            if new:
                lines = [f"<b>🗺️🆕 VIRGIN — {len(new)} NEW product page(s) created!</b>",
                         "<i>Spotted in the catalogue sitemap — may not be searchable or on sale yet. Check the link.</i>"]
                for v in new:
                    lines.append(f'  👀 <a href="{v["url"]}">{v["title"]}</a>  <i>({v["term"]})</i>')
                await send_telegram("\n".join(lines), client)
                log_events("virgin_sitemap", "new", new)
                log.info("Virgin sitemap: %d new matching URL(s)", len(new))
            else:
                log.info("Virgin sitemap: no new matching URLs")

        # Keep previously-seen URLs even if they drop out of the sitemap, so a
        # transient omission can't make an old product re-alert as "new".
        merged = dict(prev)
        merged.update(matched)
        state["virgin_sitemap"] = merged

    except Exception as exc:
        log.error("Virgin sitemap check failed: %s", exc)

    return state


# ─── VIRGIN MEGASTORE — PRODUCT-CODE WATCH (listings hidden from search) ──────
#
# 6 Nov 2026: Virgin put the whole ME06 Delta Reign range live (1153548-1153553)
# without adding it to search or to the product sitemap, so every other Virgin
# checker was blind and the sleeved boosters sold for hours unannounced. The ETB
# (1153551) is a product page that is still switched off.
#
# Virgin's /en/p/<code> answers a live product with a 301 to its page and a
# switched-off one with a 302 to the homepage (~40 ms, no body), so watching a
# code is cheap. Live pages carry schema.org InStock/OutOfStock.
#
# check_virgin_watch     every VIRGIN_WATCH_INTERVAL s: pinned + discovered
#                        codes (Pokemon and One Piece card products); alerts when
#                        a page goes live or comes into stock.
# discover_virgin_codes  every VIRGIN_DISCOVER_EVERY s: probes the codes next to
#                        every known card product (sets are created as a batch of
#                        consecutive codes), the codes just above the newest seen
#                        (new products), and every switched-off code on rotation,
#                        adding any Pokemon / One Piece card page to the watch.

VIRGIN_BASE = "https://www.virginmegastore.ae"


def _env_codes(name: str, default: str) -> list[str]:
    return [c.strip() for c in os.environ.get(name, default).split(",") if c.strip().isdigit()]


# Pinned codes per game. state key / meta list / alert label per game:
VIRGIN_WATCH_GAMES = {
    "pokemon": {
        "codes": _env_codes("VIRGIN_WATCH_CODES", "1153548,1153549,1153550,1153551,1153552,1153553"),
        "state_key": "virgin_watch", "label": "VIRGIN", "icon": "🔎",
    },
    "onepiece": {
        "codes": _env_codes("VIRGIN_WATCH_CODES_OP", ""),
        "state_key": "virgin_watch_onepiece", "label": "VIRGIN (ONE PIECE)", "icon": "🏴‍☠️",
    },
}
VIRGIN_WATCH_INTERVAL   = 60
VIRGIN_DISCOVER_EVERY   = 900
VIRGIN_NEIGHBOUR_RADIUS = 8
VIRGIN_FRONTIER_SPAN    = 60
VIRGIN_PROBE_BUDGET     = 200     # code probes per discovery pass (tiny redirect responses)
VIRGIN_HIDDEN_KEEP_DAYS = 90      # stop re-probing a switched-off code after this
VIRGIN_CLUSTER_MAX      = 120     # switched-off neighbours of watched codes probed every minute
_VIRGIN_CODE_RE = re.compile(r"/p/(\d{5,8})(?:[/?#]|$)")
_VIRGIN_POKEMON_HINTS = ("tcg", "booster", "elite-trainer", "blister", "bundle", "trading-card", "etb",
                         "collection-box", "premium-collection")
_VIRGIN_OP_HINTS = ("card-game", "tcg", "booster", "starter-deck", "double-pack", "trading-card",
                    "ultra-deck", "gift-collection")
_VIRGIN_OP_SET_RE = re.compile(r"(?:^|-)(?:op|eb|st|prb)-?\d{2}(?:-|$)")
# Accessories and graded singles sit in the same trading-cards category but are
# not drops (first discovery pass, 6 Nov 2026, found Ultra Pro albums and PSA slabs).
_VIRGIN_NOT_SEALED_RE = re.compile(
    r"ultra-pro|deck-protector|album|playmat|deck-box|portfolio|binder|card-sleeves|"
    r"(?:^|-)(?:psa|pas|bgs|cgc)-?\d")


def _virgin_slug_game(url: str) -> str | None:
    """'pokemon' / 'onepiece' for a Pokemon TCG or One Piece Card Game product URL."""
    s = strip_accents(url.lower())
    slug = s.rsplit("/p/", 1)[0]
    if _VIRGIN_NOT_SEALED_RE.search(slug.rsplit("/", 1)[-1]):
        return None
    if ("pokemon" in s or "pok-mon" in s) and any(h in slug for h in _VIRGIN_POKEMON_HINTS):
        return "pokemon"
    if "one-piece" in s and (any(h in slug for h in _VIRGIN_OP_HINTS)
                             or _VIRGIN_OP_SET_RE.search(slug.rsplit("/", 1)[-1])):
        return "onepiece"
    return None


def _virgin_slug_is_tcg(url: str) -> bool:
    return _virgin_slug_game(url) == "pokemon"


async def _virgin_probe(cf, code: str):
    """('live', page_url) | ('hidden', None) | (None, None) on error."""
    try:
        r = await cf.get(f"{VIRGIN_BASE}/en/p/{code}", allow_redirects=False, timeout=15,
                         headers={"Referer": f"{VIRGIN_BASE}/en/"})
    except Exception as exc:
        log.debug("Virgin watch: probe %s failed: %s", code, exc)
        return None, None
    loc = r.headers.get("location") or ""
    if r.status_code in (301, 302, 303, 307, 308):
        if "/p/" in loc:
            return "live", (loc if loc.startswith("http") else VIRGIN_BASE + loc)
        return "hidden", None
    if r.status_code == 404:
        return "hidden", None
    if r.status_code == 200:
        return "live", f"{VIRGIN_BASE}/en/p/{code}"
    return None, None


async def _virgin_product(cf, code: str, url: str) -> dict | None:
    import html as _html
    try:
        r = await cf.get(url, timeout=30, headers={"Referer": f"{VIRGIN_BASE}/en/"})
    except Exception as exc:
        log.debug("Virgin watch: page %s failed: %s", code, exc)
        return None
    if r.status_code != 200:
        return None
    h = r.text
    if "schema.org/InStock" not in h and "schema.org/OutOfStock" not in h:
        return None                                   # not a product page (challenge / error)
    m = re.search(r"<title>\s*(?:Shop for\s+)?(.*?)\s*\|\s*Virgin Megastore", h, re.S)
    title = _html.unescape(re.sub(r"\s+", " ", m.group(1))).strip() if m else _slug_title(url)
    pm = re.search(r'"price"\s*:\s*"?([\d.,]+)', h)
    price = re.sub(r"\.0+$", "", pm.group(1)) if pm else ""
    return {
        "title":     title,
        "url":       str(r.url) if "/p/" in str(r.url) else url,
        "price":     f"AED {price}" if price else "N/A",
        "available": "schema.org/InStock" in h and 'id="addToCartButton"' in h,
        "listed":    True,
        "code":      code,
    }


def _virgin_game_codes(state: dict, game: str) -> list[str]:
    found = ((state.get("_virgin_watch_meta") or {}).get("found") or {}).get(game) or []
    seen, out = set(), []
    for c in VIRGIN_WATCH_GAMES[game]["codes"] + list(found):
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


def _is_etb_title(title: str) -> bool:
    t = strip_accents(title)
    return "elite trainer" in t or bool(re.search(r"\betb\b", t))


VIRGIN_INSTOCK_RECHECK_EVERY = 3     # passes between page reads of a non-hot, non-pinned product


def _virgin_hot(title: str) -> bool:
    t = strip_accents(title)
    return (_is_etb_title(title) or "30th" in t or "booster box" in t or "sealed box" in t
            or "booster bundle" in t or "premium collection" in t)


async def check_virgin_watch(state: dict, client: httpx.AsyncClient) -> dict:
    from curl_cffi.requests import AsyncSession
    meta = state.setdefault("_virgin_watch_meta", {})
    armed = meta.setdefault("armed", {})
    if not isinstance(armed, dict):
        armed = meta["armed"] = {}
    answered = 0
    meta["pass"] = int(meta.get("pass") or 0) + 1
    full_pass = meta["pass"] % VIRGIN_INSTOCK_RECHECK_EVERY == 1
    async with AsyncSession(impersonate="chrome") as cf:
        # Switched-off codes next to a watched card product are probed every
        # minute too (a set's ETB is typically switched on next to its packs, as
        # 1153551 sits in 1153548-53), so nobody has to supply product codes.
        # A card page that switches on joins its game's watch right here and is
        # announced below as newly live.
        watched_ints = [int(c) for g in VIRGIN_WATCH_GAMES for c in _virgin_game_codes(state, g)]
        hidden = meta.get("hidden") or {}
        cluster = [c for c in list(hidden)
                   if any(abs(int(c) - w) <= VIRGIN_NEIGHBOUR_RADIUS for w in watched_ints)][:VIRGIN_CLUSTER_MAX]
        for code in cluster:
            status, url = await _virgin_probe(cf, code)
            await asyncio.sleep(random.uniform(0.1, 0.25))
            if status != "live":
                continue
            hidden.pop(code, None)
            game = _virgin_slug_game(url)
            if game:
                meta.setdefault("found", {}).setdefault(game, []).append(code)
                log.info("Virgin watch: switched-off %s code went live — %s", game, url)
            else:
                meta.setdefault("other", {})[code] = int(time.time())
        for game, cfg in VIRGIN_WATCH_GAMES.items():
            codes = _virgin_game_codes(state, game)
            if not codes:
                continue
            prev = state.get(cfg["state_key"]) or {}
            current: dict[str, dict] = {}
            for code in codes:
                was = prev.get(code)
                if (was and code not in cfg["codes"] and was.get("url")
                        and "/p/" in was["url"] and not _virgin_slug_game(was["url"])):
                    continue                              # accessory / graded single: not watched
                status, url = await _virgin_probe(cf, code)
                if status is None:
                    if was:
                        current[code] = was              # transient: keep what we knew
                    continue
                answered += 1
                if status == "hidden":
                    e = dict(was) if was else {"title": f"Virgin product {code} (switched off)",
                                               "url": f"{VIRGIN_BASE}/en/p/{code}", "price": "N/A", "code": code}
                    e.update(available=False, listed=False)
                    current[code] = e
                    continue
                # Page fetches (~1 MB each) every pass only where speed matters:
                # newly live, pinned, or a hot product (ETB / 30th / box / bundle /
                # premium collection). Other live pages are re-read every
                # VIRGIN_INSTOCK_RECHECK_EVERY passes.
                if (was and was.get("listed") and not full_pass
                        and code not in cfg["codes"] and not _virgin_hot(was.get("title", ""))):
                    current[code] = was
                    continue
                info = await _virgin_product(cf, code, url)
                if info is None:
                    if was:
                        current[code] = was
                    continue
                current[code] = info
                await asyncio.sleep(random.uniform(0.3, 0.8))
            await _virgin_watch_alerts(state, client, game, prev, current, armed)
            # discover_virgin_codes may have seeded new codes while this pass ran
            # (concurrent task): keep them, or the next pass re-announces them as
            # "newly live" (6 Nov 2026: one 40-item message).
            for c, v in (state.get(cfg["state_key"]) or {}).items():
                current.setdefault(c, v)
            state[cfg["state_key"]] = current

    if answered:
        mark_ok(state, "virgin_watch")
    else:
        log.warning("Virgin watch: no code answered — skipping pass")
    return state


async def _virgin_watch_alerts(state, client, game, prev, current, armed) -> None:
    cfg = VIRGIN_WATCH_GAMES[game]
    n_live = sum(1 for v in current.values() if v.get("listed"))
    n_in = sum(1 for v in current.values() if v.get("available"))
    log.info("Virgin watch (%s): %d code(s), %d live, %d in stock", game, len(current), n_live, n_in)
    if not armed.get(game):
        in_stock = [v for v in current.values() if v.get("available")]
        hidden = [v for v in current.values() if not v.get("listed")]
        lines = [f"<b>{cfg['icon']} {cfg['label']} HIDDEN-LISTING WATCH — armed ({len(current)} product codes)</b>",
                 "<i>Virgin sells some card products on pages that are not in its search. "
                 "These codes are now checked every minute.</i>"]
        if in_stock:
            lines.append(f"\n✅ <b>In stock now ({len(in_stock)}):</b>")
            lines += [fmt_product(v) for v in in_stock]
        if hidden:
            lines.append("\n🙈 Switched off (alert the moment they go live): "
                         + ", ".join(v["code"] for v in hidden))
        await send_telegram("\n".join(lines), client)
        armed[game] = True
        return
    live_now, restocked = [], []
    for code, v in current.items():
        p = prev.get(code)
        if v.get("listed") and (p is None or not p.get("listed")):
            live_now.append(v)
        elif v.get("available") and p and not p.get("available"):
            restocked.append(v)
    live_oos = [v for v in live_now if not v.get("available")]
    live_now = [v for v in live_now if v.get("available")]
    for group, kind in ((live_now, "live"), (restocked, "restock"), (live_oos, "live_oos")):
        if not group:
            continue
        hot = any(g.get("available") for g in group)
        etb = game == "pokemon" and any(_is_etb_title(g.get("title", "")) and g.get("available") for g in group)
        if etb:
            head = f"🚨🚨🚨 {cfg['label']} — ELITE TRAINER BOX IN STOCK"
        elif hot:
            head = f"🚨 {cfg['label']} — HIDDEN LISTING " + ("LIVE & IN STOCK" if kind == "live" else "IN STOCK")
        else:
            head = f"👀 {cfg['label']} — hidden listing now live (out of stock)"
        lines = [f"<b>{head}</b>", "<i>Not in Virgin's search — direct link only.</i>"]
        lines += [fmt_product(g) for g in group]
        await send_telegram("\n".join(lines), client)
        log_events(cfg["state_key"], kind, group)
    if not (live_now or restocked):
        log.info("Virgin watch (%s): no changes", game)


async def discover_virgin_codes(state: dict, client: httpx.AsyncClient) -> dict:
    """Find Pokemon / One Piece card product codes missing from Virgin's search.

    Each pass probes, within VIRGIN_PROBE_BUDGET: (1) every code within
    VIRGIN_NEIGHBOUR_RADIUS of a known card product code, (2) the codes just
    above the newest one seen, (3) the switched-off codes probed longest ago, so
    every hidden code is revisited on rotation until it goes live."""
    from curl_cffi.requests import AsyncSession
    meta = state.setdefault("_virgin_watch_meta", {})
    found_codes: dict = meta.setdefault("found", {})     # game -> codes added to the 1-min watch
    hidden: dict = meta.setdefault("hidden", {})         # code -> [first seen off, last probed]
    other: dict = meta.setdefault("other", {})           # code -> when seen live, not a card product
    now = time.time()

    for g, codes in found_codes.items():
        st = state.get(VIRGIN_WATCH_GAMES[g]["state_key"]) or {}
        drop = [c for c in codes if "/p/" in (st.get(c) or {}).get("url", "")
                and not _virgin_slug_game(st[c]["url"])]
        for c in drop:
            codes.remove(c)
            st.pop(c, None)
            other[c] = int(now)
    watched = {c for g in VIRGIN_WATCH_GAMES for c in _virgin_game_codes(state, g)}
    known: set[int] = {int(c) for c in watched}
    in_search: set[str] = set()      # already stock-checked by check_virgin_megastore
    for key in ("virgin_sitemap", "virgin_megastore", "virgin_megastore_onepiece"):
        for k, v in (state.get(key) or {}).items():
            u = (v.get("url", "") if isinstance(v, dict) else "") or k
            m = _VIRGIN_CODE_RE.search(u)
            if m and _virgin_slug_game(u):
                known.add(int(m.group(1)))
            if m and key != "virgin_sitemap":
                in_search.add(m.group(1))
    newest = max([int(meta.get("frontier") or 0), int(meta.get("sitemap_max") or 0)] + list(known))

    for c in [c for c, (first, _) in hidden.items() if now - float(first) > VIRGIN_HIDDEN_KEEP_DAYS * 86400]:
        del hidden[c]
    if len(other) > 20000:                               # keep the newest codes only
        for c in sorted(other, key=int)[:-20000]:
            del other[c]

    todo: list[str] = []
    seen: set[int] = set()
    def add(codes) -> None:
        for c in codes:
            if len(todo) >= VIRGIN_PROBE_BUDGET:
                return
            s = str(c)
            if c > 0 and c not in seen and s not in other and s not in watched and s not in in_search:
                seen.add(c)
                todo.append(s)
    for k in sorted(known, reverse=True):
        add(range(k - VIRGIN_NEIGHBOUR_RADIUS, k + VIRGIN_NEIGHBOUR_RADIUS + 1))
    add(range(newest + 1, newest + VIRGIN_FRONTIER_SPAN + 1))
    add(int(c) for c in sorted(hidden, key=lambda c: hidden[c][1]))   # longest-unprobed first

    found, probed = [], 0
    async with AsyncSession(impersonate="chrome") as cf:
        for code in todo:
            status, url = await _virgin_probe(cf, code)
            await asyncio.sleep(random.uniform(0.25, 0.5))
            if status is None:
                continue
            probed += 1
            if status == "hidden":
                hidden[code] = [hidden.get(code, [now])[0], now]
                continue
            hidden.pop(code, None)
            meta["frontier"] = max(int(meta.get("frontier") or 0), int(code))
            game = _virgin_slug_game(url)
            if game:
                found_codes.setdefault(game, []).append(code)
                item = {"title": _slug_title(url), "url": url, "price": "N/A",
                        "available": False, "listed": True, "code": code}
                # Seed the watch as live-but-unread: the next watch pass reads the
                # page and alerts only if it is in stock (no "now live" double-up).
                state.setdefault(VIRGIN_WATCH_GAMES[game]["state_key"], {})[code] = item
                found.append((game, item))
                log.info("Virgin discovery: %s page not in search — %s", game, url)
            else:
                other[code] = int(now)
    log.info("Virgin discovery: probed %d/%d codes (newest %d), %d switched off, %d new card code(s)",
             probed, len(todo), newest, len(hidden), len(found))
    for game in VIRGIN_WATCH_GAMES:
        items = [f for g, f in found if g == game]
        if not items:
            continue
        cfg = VIRGIN_WATCH_GAMES[game]
        log_events(cfg["state_key"], "discovered", items)
        hot = [f for f in items if _virgin_hot(f["title"])]
        if hot:
            await send_telegram(
                f"<b>{cfg['icon']} {cfg['label']} — hidden page(s) found (not in Virgin's search)</b>\n"
                "<i>Watched every minute from now; you'll get an alert the moment one is in stock.</i>\n"
                + "\n".join(f'  👀 <a href="{f["url"]}">{f["title"]}</a>' for f in hot),
                client,
            )
    return state


# ─── LITTLE THINGS — SHOPIFY CLIENT (curl_cffi, mirrors Kinokuniya) ───────────
#
# Shopify's edge refuses Railway's shared datacenter IP with HTTP 429/403 on
# plain-httpx requests — the exact reason Little Things, Toybox, Pinca and
# Otakume were paused on 9 Oct 2026 (see PAUSED_RETAILERS). Kinokuniya survives
# on the same edge because it fetches with curl_cffi impersonating a real
# browser rather than httpx. Every Little Things checker now does the same:
# a shared curl_cffi session with safari17_0 impersonation, minimal headers
# (no User-Agent override — the impersonation supplies a matching one), and a
# shared 403/429 slow-down log. Mirrors KINO_HDR / _kino_product /
# _kino_note_status.

LT_BASE = "https://littlethingsme.com"
LT_HDR  = {"Referer": f"{LT_BASE}/", "Accept-Language": "en-US,en;q=0.9"}
# Store-wide newest-published feed (mirrors KINO_FEED_URL): /products.json is
# sorted by published_at descending, so a newly published TCG product filed
# OUTSIDE the pokemon-tcg collection still lands at the top of this feed.
LT_FEED_URL = LT_BASE + "/products.json?limit=50"
LT_SLOW_INTERVAL = 60
LT_SLOW_FOR      = 600
# Impersonation profiles to rotate across. Cloudflare 403s a single fixed
# fingerprint under sustained polling from a datacenter IP, so round-robin
# four known-good profiles (newer chrome136+/firefox/safari18+ are pre-blocked).
SHOPIFY_PROFILES = ("safari17_0", "chrome124", "chrome131", "edge101")
_LT = {"slow_until": 0.0, "cf": {}, "rot": 0}


def _shopify_note_status(code: int, what: str, label: str = "Shopify") -> None:
    """Shared 403/429 slow-down log, mirroring _kino_note_status."""
    if code in (403, 429):
        if time.time() >= _LT["slow_until"]:
            log.warning("%s: HTTP %s on %s — slowing to %ds for %d min",
                        label, code, what, LT_SLOW_INTERVAL, LT_SLOW_FOR // 60)
        _LT["slow_until"] = time.time() + LT_SLOW_FOR


def _lt_slowed() -> bool:
    return time.time() < _LT["slow_until"]


def _shopify_impersonate() -> str:
    """Next profile in the round-robin rotation."""
    p = SHOPIFY_PROFILES[_LT["rot"] % len(SHOPIFY_PROFILES)]
    _LT["rot"] += 1
    return p


async def _shopify_get(url: str, *, referer: str, timeout: float = 25, label: str = "Shopify"):
    """GET through a rotation of curl_cffi impersonated sessions (mirrors
    Kinokuniya). Returns the curl_cffi Response — callers use .status_code /
    .content / .text / .json()."""
    from curl_cffi.requests import AsyncSession
    profile = _shopify_impersonate()
    cf = _LT["cf"].get(profile)
    if cf is None:
        cf = _LT["cf"][profile] = AsyncSession(impersonate=profile)
    hdr = {"Referer": referer, "Accept-Language": "en-US,en;q=0.9"}
    r = await cf.get(url, headers=hdr, timeout=timeout)
    if r.status_code in (403, 429):
        _shopify_note_status(r.status_code, url, label)
    return r


async def _lt_fetch(url: str, *, timeout: float = 25):
    """Little Things GET — Little Things referer, curl_cffi impersonated."""
    return await _shopify_get(url, referer=f"{LT_BASE}/", timeout=timeout, label="Little Things")


# Whole words only: as bare substrings "tin" matched "Dream Pain-tin-g ... Figure"
# and "card" matched "Photo Card Charm Set" (21 Dec 2026 alert).
_LT_CARD_RE = re.compile(
    r"\b(?:booster|elite trainer|etb|blister|decks?|tins?|collection box|premium collection|"
    r"trading cards?|gift box|cards?|upc|ultra premium|ex box|bundle)\b")
_LT_NOT_CARD_RE = re.compile(
    r"\b(?:figures?|figurines?|statues?|charms?|plush|keychains?|key ?rings?|puzzles?|coin set|pin set|"
    r"mugs?|notebooks?|figuarts|funko)\b")
_LT_OTHER_GAME_RE = re.compile(
    r"one[ -]piece|yu-?gi-?oh|digimon|lorcana|dragon ball|magic the gathering|my little pony|naruto|weiss")


def _lt_cardish(text: str) -> bool:
    """A card product: says TCG outright, or has a card word and no toy word."""
    t = strip_accents(text)
    if re.search(r"\btcg\b", t):
        return True
    return bool(_LT_CARD_RE.search(t)) and not _LT_NOT_CARD_RE.search(t)


def _lt_is_tcg(title: str) -> bool:
    """Pokemon TCG product found outside the pokemon-tcg collection. A "30th
    Anniversary/Celebration" card product counts even without the word Pokemon."""
    if title_excluded(title) or not _lt_cardish(title):
        return False
    if is_pokemon_title(title):
        return True
    t = strip_accents(title)
    return ("30th" in t and ("annivers" in t or "celebration" in t) and not _LT_OTHER_GAME_RE.search(t))


def _lt_is_onepiece_tcg(title: str) -> bool:
    tl = strip_accents(title)
    if "one piece" not in tl and "one-piece" not in tl:
        return False
    return not title_excluded(title) and _lt_cardish(title)


def _lt_from_feed(fp: dict) -> dict:
    """Little Things product entry shape, from a /products.json item (same field
    convention as the existing collection parser)."""
    vs = fp.get("variants") or [{}]
    av = next((v for v in vs if v.get("available")), vs[0])
    return {
        "title":      fp.get("title") or "",
        "url":        f"{LT_BASE}/products/{fp.get('handle')}",
        "price":      f"AED {vs[0].get('price', '0')}",
        "available":  any(v.get("available") for v in vs),
        "variant_id": av.get("id"),
        "src":        "feed",
        "pub":        fp.get("published_at") or "",
    }


# ─── LITTLE THINGS — BACKEND WATCH (whole store + staging collections) ────────
#
# The 30s collection checker only sees /collections/pokemon-tcg. This watches
# the rest of the Shopify backend for the earliest public signals:
#   1. collections.json — a NEW Pokemon/TCG/anniversary collection being created,
#      or a staging collection (pokemon-tcg-preorder, new-set-of-pokemon, ...)
#      going 0 -> N products. Both usually precede a drop.
#   2. product sitemap — Shopify splits it into files by ascending product-ID
#      range, so brand-new products always land in the LAST file(s). Diffing
#      just those (2 requests, not 27) catches a new product ANYWHERE in the
#      store — e.g. a 30th anniversary item filed under toys, not the TCG
#      collection. New hits are enriched via /products/{handle}.js for title,
#      price, availability and a cart permalink.
#   3. suggest.json for '30th anniversary' as a cheap cross-check.
# ~6 requests per pass. Terms: LT_BACKEND_TERMS (default pokemon,pikachu,
# 30th anniversary). pokemon/pikachu hits must also look like TCG — Little
# Things carries ~1,000 Pokemon plush/figures that would otherwise flood.

LT_BACKEND_TERMS = [t.strip().lower() for t in os.environ.get(
    "LT_BACKEND_TERMS", "pokemon,pikachu,30th anniversary").split(",") if t.strip()]
LT_TCG_HINTS = ("tcg", "booster", "elite trainer", "etb", "blister", "deck",
                "tin", "collection box", "premium collection", "trading card", "gift box", "card")
LT_STAGING_COLLECTIONS = ("pokemon-tcg-preorder", "new-set-of-pokemon", "pokemon-tcg-special-bundle",
                          "new-pokemon-tcg", "pokemon-highlight", "tcg-discount")
LT_COLLECTION_TERMS = ("pokemon", "pikachu", "tcg", "anniversar", "30th", "trading card")


def _lt_backend_term(slug: str) -> str | None:
    hay = strip_accents(re.sub(r"[-_/]+", " ", slug))
    for t in LT_BACKEND_TERMS:
        if t in hay:
            if t in ("pokemon", "pikachu") and not (any(h in hay for h in LT_TCG_HINTS) and _lt_cardish(hay)):
                continue
            return t
    return None


async def check_littlethings_backend(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Little Things backend (collections + sitemap tail)...")
    try:
        await asyncio.sleep(random.uniform(1, 3))

        # ── 1. collections.json ──────────────────────────────────────────
        cols: dict[str, dict] = {}
        page = 1
        while page <= 5:
            r = await _lt_fetch(f"{URLS['littlethings_collections']}&page={page}", timeout=25)
            if r.status_code != 200:
                log.warning("LT backend: collections HTTP %s on page %d — skipping pass", r.status_code, page)
                return state
            batch = json.loads(r.content).get("collections", [])
            for c in batch:
                h = c.get("handle", "")
                if h:
                    cols[h] = {"title": c.get("title", ""), "count": int(c.get("products_count") or 0)}
            if len(batch) < 250:
                break
            page += 1
            await asyncio.sleep(random.uniform(0.8, 1.5))

        # ── 2. product sitemap tail ──────────────────────────────────────
        r = await _lt_fetch(URLS["littlethings_sitemap_index"], timeout=30)
        if r.status_code != 200:
            log.warning("LT backend: sitemap index HTTP %s — skipping pass", r.status_code)
            return state
        files = [u.replace("&amp;", "&") for u in re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", r.text)
                 if "sitemap_products_" in u and "/en-" not in u]
        def _num(u):
            m = re.search(r"sitemap_products_(\d+)", u)
            return int(m.group(1)) if m else 0
        files.sort(key=_num)
        tail = files[-2:] if len(files) >= 2 else files
        if not tail:
            log.warning("LT backend: no product sitemaps in index — skipping pass")
            return state

        handles: dict[str, str] = {}   # handle -> product url
        for f in tail:
            await asyncio.sleep(random.uniform(0.8, 1.5))
            rr = await _lt_fetch(f, timeout=60)
            if rr.status_code != 200:
                log.warning("LT backend: sitemap %s HTTP %s — skipping pass", f[-40:], rr.status_code)
                return state
            urls = [u for u in re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", rr.text) if "/products/" in u]
            if len(urls) < 50:
                log.warning("LT backend: sitemap %s parsed only %d URLs — treating as failed", f[-40:], len(urls))
                return state
            for u in urls:
                h = u.rsplit("/products/", 1)[-1].split("?")[0].strip("/")
                if h:
                    handles[h] = u
        log.info("LT backend: %d collections, %d product URLs in sitemap tail (%s)",
                 len(cols), len(handles), ", ".join(f"#{_num(f)}" for f in tail))

        matched = {h: u for h, u in handles.items() if _lt_backend_term(h)}

        # ── 3. suggest.json cross-check for anniversary items ───────────
        try:
            await asyncio.sleep(random.uniform(0.5, 1.0))
            rs = await _lt_fetch("https://littlethingsme.com/search/suggest.json?q=30th+anniversary&resources[type]=product&resources[limit]=10",
                                 timeout=20)
            if rs.status_code == 200:
                for p in json.loads(rs.content).get("resources", {}).get("results", {}).get("products", []):
                    h = p.get("handle", "")
                    if h and _lt_backend_term(h) and h not in matched:
                        matched[h] = f"https://littlethingsme.com/products/{h}"
        except Exception as exc:
            log.debug("LT backend: suggest failed: %s", exc)

        mark_ok(state, "littlethings_backend")

        prev_prod = state.get("littlethings_backend") or {}
        prev_cols = state.get("_lt_backend_collections") or {}
        first_run = not prev_prod and not prev_cols

        # ── diff: collections ────────────────────────────────────────────
        new_cols, staged = [], []
        if prev_cols:
            for h, c in cols.items():
                is_rel = any(t in strip_accents(h + " " + c["title"]) for t in LT_COLLECTION_TERMS)
                if h not in prev_cols and is_rel:
                    new_cols.append((h, c))
                elif h in LT_STAGING_COLLECTIONS and c["count"] > prev_cols.get(h, {}).get("count", 0):
                    staged.append((h, prev_cols.get(h, {}).get("count", 0), c["count"]))

        # ── diff: products (enrich new hits) ─────────────────────────────
        new_hits = []
        if prev_prod:
            fresh = [h for h in matched if h not in prev_prod][:15]
            for h in fresh:
                # Not available until the store says so: this used to default to
                # True, so a refused product page was announced as in stock.
                info = {"title": h.replace("-", " ").title(), "url": matched[h], "price": "N/A",
                        "available": False, "variant_id": None, "term": _lt_backend_term(h)}
                try:
                    await asyncio.sleep(random.uniform(0.6, 1.2))
                    rj = await _lt_fetch(f"https://littlethingsme.com/products/{h}.js", timeout=20)
                    if rj.status_code == 200:
                        pj = json.loads(rj.content)
                        info["title"] = pj.get("title") or info["title"]
                        vs = pj.get("variants") or []
                        info["available"] = any(v.get("available") for v in vs) if vs else bool(pj.get("available"))
                        av = next((v for v in vs if v.get("available")), vs[0] if vs else {})
                        info["variant_id"] = av.get("id")
                        pr = av.get("price")
                        if pr is not None:
                            info["price"] = f"AED {int(pr) / 100:.2f}"
                except Exception as exc:
                    log.debug("LT backend: enrich %s failed: %s", h, exc)
                if title_excluded(info["title"]):
                    continue
                new_hits.append((h, info))

        # ── state ────────────────────────────────────────────────────────
        merged = dict(prev_prod)
        for h, u in matched.items():
            merged.setdefault(h, {"title": h.replace("-", " ").title(), "url": u, "price": "N/A", "available": True})
        for h, info in new_hits:
            merged[h] = {k: info[k] for k in ("title", "url", "price", "available", "variant_id")}
        state["littlethings_backend"] = merged
        state["_lt_backend_collections"] = cols

        # ── alerts ───────────────────────────────────────────────────────
        if first_run:
            rel = sum(1 for h, c in cols.items() if any(t in strip_accents(h + " " + c["title"]) for t in LT_COLLECTION_TERMS))
            stg = ", ".join(f"{h}={cols[h]['count']}" for h in LT_STAGING_COLLECTIONS if h in cols)
            await send_telegram(
                f"<b>🗺️ LITTLE THINGS BACKEND WATCH — armed</b>\n"
                f"Baselined {len(matched)} matching products in the sitemap tail, {rel} Pokémon/TCG collections.\n"
                f"Staging collections: <i>{stg or 'none'}</i>\n"
                f"<i>Alerts on: new Pokémon/TCG/anniversary collection, staging collection filling, "
                f"new matching product anywhere in the store.</i>",
                client,
            )
            log.info("LT backend: baseline armed (%d products, %d collections)", len(matched), len(cols))
            return state

        if new_cols:
            lines = [f"<b>🗂️🆕 LITTLE THINGS — {len(new_cols)} new Pokémon/TCG collection(s) created!</b>",
                     "<i>A drop is likely being staged.</i>"]
            for h, c in new_cols:
                lines.append(f'  📁 <a href="https://littlethingsme.com/collections/{h}">{c["title"]}</a> ({c["count"]} products)')
            await send_telegram("\n".join(lines), client)
        if staged:
            lines = ["<b>📦👀 LITTLE THINGS — staging collection filling up!</b>"]
            for h, a, b in staged:
                lines.append(f'  <a href="https://littlethingsme.com/collections/{h}">{h}</a>: {a} → <b>{b}</b> products')
            await send_telegram("\n".join(lines), client)
        # Only stock you can buy, and nothing the other Little Things watchers
        # already hold as in stock (they announced it).
        quiet = [h for h, i in new_hits if not i["available"]
                 or ((state.get("little_things") or {}).get(h) or {}).get("available")
                 or not _lt_cooldown_ok(state, h)]
        if quiet:
            log.info("LT backend: %d new page(s) sold out or already announced (not alerting)", len(quiet))
        new_hits = [(h, i) for h, i in new_hits if h not in quiet]
        if new_hits:
            _lt_mark_alerted(state, [h for h, _ in new_hits])
            lines = [f"<b>🗺️🆕 LITTLE THINGS — {len(new_hits)} NEW product page(s) in the store!</b>"]
            for h, info in new_hits:
                icon = "✅" if info["available"] else "👀"
                line = f'  {icon} <a href="{info["url"]}">{info["title"]}</a> — {info["price"]}  <i>({info["term"]})</i>'
                if info["available"] and info.get("variant_id"):
                    line += f'\n     <a href="https://littlethingsme.com/cart/{info["variant_id"]}:1">🛒 Tap to checkout</a>'
                lines.append(line)
            await send_telegram("\n".join(lines), client)
            log_events("littlethings_backend", "new", [i for _, i in new_hits])
        if not (new_cols or staged or new_hits):
            log.info("LT backend: no changes")

    except Exception as exc:
        log.error("Little Things backend check failed: %s", exc)
    return state


# ─── AMAZON.AE ────────────────────────────────────────────────────────────────
#
# Amazon blocks plain httpx (503). curl_cffi with chrome120 / safari17_0 gets
# through reliably (6/6 in testing); "chrome" and firefox impersonations 503,
# so only the two known-good profiles are used, alternating per pass.
#
# The broad "Pokémon" search is ~48 results/page of mostly noise (plush, books,
# stickers, stationery), so results are filtered to genuine sealed TCG plus
# anything anniversary-related. Alerts on NEW listings and restocks.

AMAZON_IMPERSONATIONS = ("chrome120", "safari17_0")
# Max seconds to wait between attempts after repeated failures. Override via
# env AMAZON_BACKOFF_CAP (seconds). See the fail-streak comment in
# check_amazon_ae for why 30 min rather than the original 4 h.
AMAZON_BACKOFF_CAP = int(os.environ.get("AMAZON_BACKOFF_CAP", "1800"))

AMAZON_TCG_HINTS = (
    "tcg", "elite trainer", "etb", "booster bundle", "booster box", "booster pack",
    "booster display", "blister", "trading card", "premium collection", "ultra premium",
    "card game", "expansion pack", "sleeved booster", "build & battle", "build and battle",
    "league battle deck", "surprise box", "tin",
)
AMAZON_ANNIV_HINTS = ("30th", "anniversary")
# Explicit junk cuts — these slip past the hints above.
AMAZON_JUNK = ("sticker", "pencil case", "colouring", "coloring", "guide to", "handbook",
               "psa graded", "graded and authenticated", "single card", "sleeve protector",
               # accessories that would otherwise pass on the word "tcg"
               "deck box", "deck buddies", "card sleeve", "sleeves", "binder", "portfolio",
               "playmat", "play mat", "toploader", "top loader", "card case", "storage box",
               "backpack", "plush", "funko", "figure", "keychain", "lunch", "water bottle",
               # graded/among singles
               "illustration rare", "double rare", "/159", "/159 ")


# 30th Anniversary items on Amazon count only near retail price (Gurps, 3 Dec
# 2026: "only show 30th products on amazon if its around rrp not dumb pricing").
# Max AED by product type, from what UAE/Saudi shops charge (Kinokuniya, Card
# Capital, Wadi, Dunez, Crunch): first match wins. Above the cap the listing is
# treated as not buyable: no new/restock/price alert and no ETB alarm.
AMAZON_30TH_RRP_CAPS = (
    (r"ultra premium", 700),
    (r"booster (?:box|display)|display box|36[\s-]?pack", 950),
    (r"elite trainer|\betb\b", 330),
    (r"booster bundle", 180),
    (r"mini tins?", 110),
    (r"\btins?\b", 210),
    (r"blister", 95),
    (r"battle deck", 125),
    (r"poster", 160),
    (r"ex box|ex collection", 220),
    (r"premium collection|collection", 300),
    (r"booster|sleeved", 35),
)
AMAZON_30TH_DEFAULT_CAP = 350


def _amazon_30th_cap(title: str) -> float:
    t = strip_accents(title)
    for pat, cap in AMAZON_30TH_RRP_CAPS:
        if re.search(pat, t):
            return float(cap)
    return float(AMAZON_30TH_DEFAULT_CAP)


def _amazon_relevant(title: str) -> str | None:
    t = strip_accents(title)
    if any(j in t for j in AMAZON_JUNK):
        return None
    if any(h in t for h in AMAZON_ANNIV_HINTS):
        return "30th anniversary"
    if "pokemon" not in t and "pikachu" not in t:
        return None
    if any(h in t for h in AMAZON_TCG_HINTS):
        return "pokemon tcg"
    return None


async def check_amazon_ae(state: dict, client: httpx.AsyncClient) -> dict:
    """Amazon.ae — broad 'Pokémon' search, filtered to sealed TCG + anniversary.

    Tracked by ASIN. Alerts on new listings appearing and on out-of-stock ->
    in-stock transitions."""
    until = float(state.get("_amazon_backoff_until", 0) or 0)
    if until and time.time() < until:
        log.info("Amazon.ae: in backoff for another %d min — skipping", int((until - time.time()) // 60) + 1)
        return state

    log.info("Checking Amazon.ae...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc)
        raise

    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        imps = list(AMAZON_IMPERSONATIONS)
        random.shuffle(imps)
        any_ok = False

        # (label, base url, pages). Relevance gives the established catalogue;
        # newest-first is what actually catches brand-new listings.
        searches = [("relevance", URLS["amazon_ae"], 4)]
        if URLS.get("amazon_ae_newest"):
            searches.append(("newest", URLS["amazon_ae_newest"], 2))

        async def _fetch_page(base_url: str, page_num: int):
            """Fetch one results page, retrying with the alternate impersonation
            profile — Amazon intermittently serves an empty/503 shell."""
            url = base_url + (f"&page={page_num}" if page_num > 1 else "")
            for attempt, prof in enumerate(imps):
                async with AsyncSession(impersonate=prof) as cf:
                    r = await cf.get(
                        url,
                        headers={"Accept-Language": "en-AE,en;q=0.9",
                                 "Referer": "https://www.amazon.ae/"},
                        timeout=30,
                    )
                if r.status_code == 200:
                    sp = BeautifulSoup(r.text, "html.parser")
                    it = sp.select('div[data-component-type="s-search-result"]')
                    if not it:
                        it = [d for d in sp.select("div[data-asin]") if d.get("data-asin")]
                    if it:
                        return it
                log.warning("Amazon.ae: page %d empty/HTTP %s via %s%s",
                            page_num, r.status_code, prof,
                            " — retrying with alternate profile" if attempt == 0 else "")
                await asyncio.sleep(random.uniform(8, 14))
            return None

        partial = False
        for label, base_url, n_pages in searches:
            for page_num in range(1, n_pages + 1):
                items = await _fetch_page(base_url, page_num)
                if not items:
                    # A page we expected did not come back (Amazon throttling).
                    # The walk is incomplete — must not be used as a baseline.
                    partial = True
                    break
                any_ok = True

                kept = 0
                for it in items:
                    asin = it.get("data-asin", "")
                    if not asin:
                        continue
                    h = it.select_one("h2 a span") or it.select_one("h2 span") or it.select_one("h2")
                    title = h.get_text(" ", strip=True) if h else ""
                    if not title or len(title) < 5:
                        continue
                    if title_excluded(title):
                        continue
                    term = _amazon_relevant(title)
                    if not term:
                        continue

                    a = it.select_one("h2 a") or it.select_one("a.a-link-normal[href*='/dp/']")
                    href = a.get("href", "") if a else ""
                    prod_url = (href if href.startswith("http")
                                else f"https://www.amazon.ae{href}") if href else f"https://www.amazon.ae/dp/{asin}"

                    whole = it.select_one(".a-price .a-price-whole")
                    frac  = it.select_one(".a-price .a-price-fraction")
                    if whole:
                        price = "AED " + whole.get_text(strip=True).rstrip(".")
                        if frac:
                            price += "." + frac.get_text(strip=True)
                    else:
                        price = "N/A"

                    blob = it.get_text(" ", strip=True).lower()
                    available = not ("currently unavailable" in blob or "out of stock" in blob)

                    current[asin] = {"title": title, "url": prod_url, "price": price,
                                     "available": available, "term": term}
                    kept += 1
                log.info("Amazon.ae [%s]: page %d — %d results, %d relevant",
                         label, page_num, len(items), kept)
                # Railway's datacenter IP is throttled harder than residential:
                # pages 2+ 503 at short spacing, so pace the walk generously.
                await asyncio.sleep(random.uniform(8, 14))

        if not any_ok:
            # Amazon throttles Railway's IP INTERMITTENTLY, not permanently: two
            # weeks of logs show ~65-80% of attempts succeed 12:00-15:00 GST and
            # even overnight attempts succeed ~55-70% of the time. The old ladder
            # (10m->20m->40m->80m->160m, capped at 4h) turned a single evening
            # 503 into a 9-10 hour sleep, so "this morning it's dead" was mostly
            # us not retrying: 169 of 335 monitored hours were spent in backoff.
            # A failed attempt costs one fast 503, so probing every 30 min is
            # cheap and catches the short reachable windows the 4h cap missed.
            fails = int(state.get("_amazon_fail_streak", 0)) + 1
            state["_amazon_fail_streak"] = fails
            base = INTERVALS.get("amazon_ae", 600)
            backoff = min(base * (2 ** min(fails - 1, 5)), AMAZON_BACKOFF_CAP)
            state["_amazon_backoff_until"] = time.time() + backoff
            log.warning("Amazon.ae: no page fetched (fail streak %d) — backing off %d min "
                        "(intermittent throttle)", fails, backoff // 60)
            return state
        if not current:
            log.warning("Amazon.ae: 0 relevant products parsed — filters or layout may have changed")
            return state

        overpriced = 0
        for v in current.values():
            if v.get("term") != "30th anniversary":
                continue
            pv = price_value(v.get("price"))
            if pv is not None and pv > _amazon_30th_cap(v.get("title", "")):
                overpriced += bool(v.get("available"))
                v["available"] = False          # scalper price: not a buy, never alerted
                v["overpriced"] = True
        if overpriced:
            log.info("Amazon.ae: %d 30th listing(s) in stock but above RRP (ignored)", overpriced)
        log.info("Amazon.ae: %d relevant product(s)%s", len(current), " [PARTIAL]" if partial else "")
        if state.get("_amazon_fail_streak"):
            log.info("Amazon.ae: recovered after %s failed pass(es)", state["_amazon_fail_streak"])
        state["_amazon_fail_streak"] = 0
        state.pop("_amazon_backoff_until", None)
        mark_ok(state, "amazon_ae")

        prev = state.get("amazon_ae") or {}

        # A partial walk must not become a naive baseline (the pages we missed
        # would all re-alert as "new"). Defer a few times to try for a clean
        # walk — but Amazon throttles Railway's IP persistently, so never defer
        # forever or Amazon would never arm at all. After MAX_DEFER attempts,
        # baseline on what we have and set a flag: the next walk that reveals
        # more products absorbs them silently instead of alerting.
        MAX_DEFER = 3
        if not prev and partial:
            n = int(state.get("_amazon_deferrals", 0)) + 1
            state["_amazon_deferrals"] = n
            if n <= MAX_DEFER:
                log.warning("Amazon.ae: partial walk on first run (%d products) — deferring baseline "
                            "(%d/%d)", len(current), n, MAX_DEFER)
                return state
            log.warning("Amazon.ae: still partial after %d attempts — baselining on %d products "
                        "and absorbing the rest silently", n, len(current))
            state["_amazon_partial_baseline"] = True

        # Absorb-mode: baseline was partial, so products newly visible now are
        # almost certainly ones we simply could not see, not genuine arrivals.
        if prev and state.get("_amazon_partial_baseline"):
            unseen = [a for a in current if a not in prev]
            if unseen:
                log.info("Amazon.ae: absorbing %d previously-unreachable product(s) silently "
                         "(partial baseline)", len(unseen))
            if not partial:
                state["_amazon_partial_baseline"] = False
                log.info("Amazon.ae: first complete walk — normal alerting resumes")
            merged = dict(prev)
            merged.update(current)
            state["amazon_ae"] = merged
            return state

        if not prev:
            state["_amazon_deferrals"] = 0
            in_stock = [v for v in current.values() if v["available"]]
            anniv    = [v for v in current.values() if v["term"] == "30th anniversary"]
            lines = [f"<b>📦 AMAZON.AE — Monitoring Started ({len(current)} relevant products)</b>"]
            if anniv:
                lines.append(f"\n🎂 <b>Anniversary items ({len(anniv)}):</b>")
                for v in anniv[:10]:
                    lines.append(fmt_product(v))
            lines.append(f"\n✅ <b>In stock ({len(in_stock)}):</b>")
            for v in in_stock[:20]:
                lines.append(fmt_product(v))
            if len(in_stock) > 20:
                lines.append(f"  ...and {len(in_stock) - 20} more")
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            log.info("Amazon.ae: baseline sent (%d products)", len(current))
        else:
            # Same rule as every store: only stock you can buy (a sold-out or
            # above-RRP new listing is remembered silently and alerts once it is
            # buyable).
            new_products, restocked = [], []
            for asin, prod in current.items():
                if asin not in prev:
                    if prod["available"]:
                        new_products.append(prod)
                elif prod["available"] and not prev[asin].get("available"):
                    restocked.append(prod)
            if new_products:
                lines = [f"<b>🆕 AMAZON.AE — {len(new_products)} New In-Stock Listing(s)!</b>"]
                for v in new_products:
                    tag = " 🎂" if v["term"] == "30th anniversary" else ""
                    lines.append(fmt_product(v) + tag)
                await send_telegram("\n".join(lines), client)
                log_events("amazon_ae", "new", new_products)
            if restocked:
                lines = [f"<b>🟢 AMAZON.AE — {len(restocked)} Back In Stock!</b>"]
                for v in restocked:
                    lines.append(fmt_product(v, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events("amazon_ae", "restock", restocked)
            await alert_price_changes("amazon_ae", "📦 AMAZON.AE", prev,
                                      {k: v for k, v in current.items() if not v.get("overpriced")}, client)
            if not (new_products or restocked):
                log.info("Amazon.ae: no changes")

        merged = dict(prev)
        merged.update(current)
        state["amazon_ae"] = merged

    except Exception as exc:
        log.error("Amazon.ae check failed: %s", exc)
    return state


# ─── GENERIC SHOPIFY COLLECTION CHECKER ───────────────────────────────────────
#
# Pinca and Toybox are both plain Shopify stores exposing a Pokemon collection
# via products.json, so one parametrised checker serves both rather than a
# third and fourth near-identical copy. Variant IDs give cart permalinks.

SHOPIFY_TCG_HINTS = ("tcg", "booster", "elite trainer", "etb", "blister", "deck",
                     "tin", "collection box", "premium collection", "trading card",
                     "gift box", "bundle", "card game", "portfolio w/booster")


# ─── 30th ELITE TRAINER BOX ALARM ────────────────────────────────────────────
#
# 2 Oct 2026: Kinokuniya's 30th ETB was in stock for 2 h+ from 02:23 UK time and
# the single alert sat unread; ELC's lasted 17 min and was noticed after 19. One
# alert is not enough for the one product that matters most. While a 30th
# Anniversary / Celebration Elite Trainer Box is in stock at any retailer, the
# alarm re-sends every ETB_ALARM_EVERY s (every ETB_ALARM_SLOW_EVERY s after the
# first ETB_ALARM_FAST_FOR s) until the user replies "ok" or it sells out. A
# later restock re-arms it. Scans retailer state, so it covers every checker.

ETB_ALARM_EVERY      = 60
ETB_ALARM_FAST_FOR   = 1800
ETB_ALARM_SLOW_EVERY = 300
# Above this it is a reseller listing (retail is AED 279-299), not a drop.
ETB_ALARM_MAX_PRICE  = float(os.environ.get("ETB_ALARM_MAX_PRICE", "400"))
# Shopify stores: availability is re-checked on the product's own .js before
# each alarm, because a search page can show a deleted product as in stock for
# ~20 minutes (ELC did), and /cart/<variant>:1 opens checkout directly.
ETB_ALARM_SHOPIFY_HOSTS = ("kinokuniya.ae", "pinca.ae", "elctoys.com", "littlethingsme.com",
                           "toybox.ae", "otakume.com")
ETB_ALARM_ACK_WORDS = ("ok", "okay", "k", "got it", "gotit", "ack", "done", "👍")
_ETB_ALARM = {"ack_at": 0.0}
# Below this it is an accessory, not an ETB (retail 30th ETB: AED 279-299 / SAR 295).
ETB_ALARM_MIN_PRICE  = float(os.environ.get("ETB_ALARM_MIN_PRICE", "150"))
# A listing that blinks out of stock and back within this long keeps its alarm
# state (an "ok" sticks); only a longer absence re-arms it as a fresh restock.
ETB_ALARM_REARM_AFTER = 1800
# Accessories whose titles mention the 30th ETB ("Acrylic Case ... Not for
# ETB/TTB incl 30th ETB" on Amazon fired the alarm 472 times, 30 Nov-2 Dec 2026).
_ETB_ACCESSORY_RE = re.compile(
    r"\b(?:acrylic|case|cases|protector|protectors|sleeve|sleeves|display|holder|stand|storage|"
    r"organi[sz]er|magnetic|cover|covers|deck box|playmat|insert|divider|frame|not for|for etb|"
    r"fits|compatible)\b")


def _is_30th_etb(title: str) -> bool:
    t = strip_accents(title)
    return ("30th" in t and ("elite trainer" in t or bool(re.search(r"\betb\b", t)))
            and not _ETB_ACCESSORY_RE.search(t)
            and not title_excluded(title))


def _etb_host(url: str) -> str:
    host = urllib.parse.urlparse(url).netloc.lower()
    return host[4:] if host.startswith("www.") else host


def _etb_candidates(state: dict) -> dict[str, tuple[str, dict]]:
    """In-stock 30th ETBs across every retailer's state, keyed by product URL."""
    out: dict[str, tuple[str, dict]] = {}
    for site, prods in state.items():
        if (site.startswith("_") or not isinstance(prods, dict) or site in DISABLED_RETAILERS
                or site.endswith(("_lorcana", "_onepiece"))):
            continue
        for v in prods.values():
            if not isinstance(v, dict) or not v.get("available") or not v.get("url"):
                continue
            if not _is_30th_etb(v.get("title", "")):
                continue
            pv = price_value(v.get("price"))
            if pv is not None and (pv > ETB_ALARM_MAX_PRICE or pv < ETB_ALARM_MIN_PRICE):
                continue
            out.setdefault(str(v["url"]).split("?")[0].rstrip("/"), (site, v))
    return out


async def _etb_still_live(client: httpx.AsyncClient, url: str):
    """True/False from the store's own product data; None if it can't be checked."""
    if _etb_host(url) not in ETB_ALARM_SHOPIFY_HOSTS or "/products/" not in url:
        return None
    try:
        r = await _shopify_get(url + ".js", referer=f"https://{_etb_host(url)}/", timeout=15, label="ETB alarm")
    except Exception:
        return None
    if r.status_code == 404:
        return False
    if r.status_code != 200:
        return None
    try:
        return bool(json.loads(r.content).get("available"))
    except Exception:
        return None


async def etb_alarm_tick(state: dict, client: httpx.AsyncClient, max_count: int = 0) -> bool:
    """Send or repeat the 30th ETB alarm. Returns True if state changed."""
    alarms = state.setdefault("_etb_alarm", {})
    cands = _etb_candidates(state)
    now = time.time()
    changed = False
    for url in [u for u in alarms if u not in cands]:
        a = alarms[url]
        if not a.get("gone_at"):
            a["gone_at"] = now              # blinked out: keep its state for a while
            changed = True
        elif now - float(a["gone_at"]) > ETB_ALARM_REARM_AFTER:
            del alarms[url]                 # really gone: a later restock re-arms it
            changed = True
    for url, (site, v) in cands.items():
        a = alarms.get(url)
        if a is None:
            a = alarms[url] = {"first": now, "last": 0.0, "count": 0, "acked": False}
            changed = True
        elif a.get("gone_at"):
            a.pop("gone_at", None)          # back within the grace period: same alarm, "ok" sticks
            changed = True
        if not a["acked"] and _ETB_ALARM["ack_at"] >= a["first"]:
            a["acked"] = True
            changed = True
            log.info("ETB alarm acknowledged: %s", v.get("title"))
        if a["acked"] or (max_count and a["count"] >= max_count):
            continue
        every = ETB_ALARM_EVERY if now - a["first"] < ETB_ALARM_FAST_FOR else ETB_ALARM_SLOW_EVERY
        if now - a["last"] < every:
            continue
        a["last"] = now
        changed = True
        if await _etb_still_live(client, url) is False:
            log.info("ETB alarm: store says not buyable, skipping — %s", v.get("title"))
            continue
        a["count"] += 1
        host = _etb_host(url)
        buy = (f"https://{urllib.parse.urlparse(url).netloc}/cart/{v['variant_id']}:1"
               if v.get("variant_id") and host in ETB_ALARM_SHOPIFY_HOSTS else url)
        label = RETAILER_LABELS.get(site) or RETAILER_LABELS.get("little_things" if site == "lt_30th" else site, site)
        mins = int((now - a["first"]) // 60)
        await send_telegram(
            f"<b>🚨🚨🚨 30th ELITE TRAINER BOX IN STOCK — {label} 🚨🚨🚨</b>\n\n"
            f"{v.get('title', '')} — <b>{v.get('price', '')}</b>\n\n"
            f'👉 <a href="{buy}"><b>CHECKOUT NOW</b></a>\n'
            f'<a href="{url}">product page</a>\n\n'
            f"<i>Alert {a['count']}, in stock for {mins} min. "
            + (f"Stops by itself after {max_count} alerts.</i>" if max_count else "Reply <code>ok</code> to stop these.</i>"),
            client,
        )
        log.info("ETB alarm #%d sent: %s (%s)", a["count"], v.get("title"), site)
    return changed


def _age_missing(prev: dict, current: dict, misses: int = 2) -> tuple[dict, list]:
    """New state for checkers that MERGE: keep products missing from this pass,
    but once one has been missing `misses` passes in a row mark it unlisted and
    unavailable. Returns (state, products that were in stock when they vanished).

    Plain merging kept a vanished product at its last-known availability. On
    2 Oct 2026 ELC listed six 30th Anniversary products, they went in stock,
    and ELC deleted them 17 minutes later; state still said "in stock", so a
    relist in stock would have matched state and sent NO alert. Two misses are
    required because search pages flicker."""
    merged: dict = {}
    removed: list = []
    for h, old in prev.items():
        if h in current:
            continue
        e = dict(old)
        e["_miss"] = int(old.get("_miss", 0) or 0) + 1
        if e["_miss"] >= misses and e.get("listed", True):
            if e.get("available"):
                removed.append(dict(old))
            e["available"] = False
            e["listed"] = False
        merged[h] = e
    merged.update(current)
    return merged, removed


def _is_30th(prods) -> bool:
    return any("30th" in strip_accents(v.get("title", "")) for v in prods)


async def check_shopify_collection(
    state: dict,
    client: httpx.AsyncClient,
    *,
    key: str,
    host: str,
    headline: str,
    log_name: str,
) -> dict:
    """Poll a Shopify collection's products.json, keep Pokemon TCG only, and
    alert on new products and restocks with a tap-to-checkout cart link."""
    log.info("Checking %s...", log_name)
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        base = URLS[key]
        page = 1
        while page <= 5:
            url = base if page == 1 else f"{base}&page={page}"
            resp = await _shopify_get(url, referer=f"https://{host}/", timeout=25, label=log_name)
            if resp.status_code != 200:
                log.warning("%s: HTTP %s on page %d — skipping state update",
                            log_name, resp.status_code, page)
                return state
            products = json.loads(resp.content).get("products", [])
            if not products:
                break
            for pr in products:
                handle = pr.get("handle", "")
                title  = pr.get("title", "")
                if not handle or not title or len(title) < 3:
                    continue
                if title_excluded(title):
                    continue
                # Pokemon TCG only — these collections also carry Funko, Monopoly
                # and other brands' TCG (e.g. MetaZoo).
                if not is_pokemon_title(title):
                    continue
                if not any(h in strip_accents(title) for h in SHOPIFY_TCG_HINTS):
                    continue
                variants   = pr.get("variants") or [{}]
                v          = variants[0]
                available  = any(x.get("available") for x in variants)
                avail_var  = next((x for x in variants if x.get("available")), v)
                variant_id = avail_var.get("id") or v.get("id")
                current[handle] = {
                    "title": title,
                    "url": f"https://{host}/products/{handle}",
                    "price": f"AED {v.get('price', '0')}",
                    "available": available,
                    "variant_id": variant_id,
                }
            if len(products) < 250:
                break
            page += 1
            await asyncio.sleep(random.uniform(1, 2))

        if not current:
            log.warning("%s: no Pokemon TCG products parsed", log_name)
            return state

        log.info("%s: %d Pokemon TCG product(s), %d in stock",
                 log_name, len(current), sum(1 for v in current.values() if v["available"]))
        mark_ok(state, key)

        def _cart(pd: dict) -> str:
            if pd.get("available") and pd.get("variant_id"):
                return f'\n     <a href="https://{host}/cart/{pd["variant_id"]}:1">🛒 Tap to checkout</a>'
            return ""

        prev = state.get(key) or {}
        if not prev:
            in_stock  = [v for v in current.values() if v["available"]]
            lines = [f"<b>{headline} — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                for v in in_stock[:20]:
                    lines.append(fmt_product(v) + _cart(v))
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            log.info("%s: baseline sent (%d products)", log_name, len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for h, pd in current.items():
                if h not in prev:
                    new_products.append(pd)
                elif pd["available"] != prev[h].get("available"):
                    (restocked if pd["available"] else went_oos).append(pd)
            if new_products:
                new_products.sort(key=lambda v: not v["available"])      # buyable ones first
                live = sum(1 for v in new_products if v["available"])
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(new_products) else ""
                lines = [f"<b>{tag}🆕 {headline} — {len(new_products)} New Product(s), {live} IN STOCK!</b>"]
                for v in new_products:
                    lines.append(fmt_product(v) + _cart(v))
                await send_telegram("\n".join(lines), client)
                log_events(key, "new", new_products)
            if restocked:
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(restocked) else ""
                lines = [f"<b>{tag}🟢 {headline} — {len(restocked)} Back In Stock!</b>"]
                for v in restocked:
                    lines.append(fmt_product(v, "✅") + _cart(v))
                await send_telegram("\n".join(lines), client)
                log_events(key, "restock", restocked)
            if went_oos:
                lines = [f"<b>🔴 {headline} — Out of Stock</b>"]
                for v in went_oos:
                    lines.append(fmt_product(v, "❌"))
                await send_telegram("\n".join(lines), client)
            await alert_price_changes(key, headline, prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("%s: no changes", log_name)

        merged, removed = _age_missing(prev, current)
        if removed:
            lines = [f"<b>🔴 {headline} — {len(removed)} No Longer Listed</b>",
                     "<i>Removed from the site while in stock. Links to them are dead; you'll be alerted if they return in stock.</i>"]
            for v in removed:
                lines.append(fmt_product(v, "❌"))
            await send_telegram("\n".join(lines), client)
            log.info("%s: %d product(s) no longer listed", log_name, len(removed))
        state[key] = merged
    except Exception as exc:
        log.error("%s check failed: %s", log_name, exc)
    return state


async def check_pinca(state: dict, client: httpx.AsyncClient) -> dict:
    return await check_shopify_collection(state, client, key="pinca", host="pinca.ae",
                                          headline="🅿️ PINCA", log_name="Pinca")


async def check_toybox(state: dict, client: httpx.AsyncClient) -> dict:
    """Toybox — Shopify. Its "pokemon" collection now holds only a MetaZoo box;
    the handful of Pokemon TCG listings (currently out of stock) are only
    reachable via search. Watch them through suggest.json and alert on restocks."""
    log.info("Checking Toybox...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        for q in ("pokemon", "pokémon", "tcg"):
            url = f"https://toybox.ae/search/suggest.json?q={q}&resources[type]=product&resources[limit]=20"
            r = await _shopify_get(url, referer="https://toybox.ae/", timeout=20, label="Toybox")
            if r.status_code != 200:
                log.warning("Toybox: search q=%s HTTP %s", q, r.status_code)
                continue
            try:
                prods = r.json().get("resources", {}).get("results", {}).get("products", [])
            except Exception:
                continue
            for p in prods:
                title = p.get("title", "")
                handle = p.get("handle", "")
                if not handle or not is_pokemon_title(title) or title_excluded(title):
                    continue
                current[handle] = {
                    "title": title,
                    "url": f"https://toybox.ae/products/{handle}",
                    "price": f"AED {p.get('price', '0')}",
                    "available": bool(p.get("available")),
                    "variant_id": None,   # suggest.json omits variants
                }

        if not current:
            log.warning("Toybox: no Pokemon TCG products found via search")
            return state

        mark_ok(state, "toybox")
        log.info("Toybox: %d Pokemon TCG product(s), %d in stock",
                 len(current), sum(1 for v in current.values() if v["available"]))

        prev = state.get("toybox") or {}
        first_run = not prev
        if first_run:
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>🧸 TOYBOX — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                lines += [fmt_product(v) for v in in_stock[:20]]
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            log.info("Toybox: baseline sent (%d products)", len(current))
        else:
            new_products = [p for h, p in current.items() if h not in prev]
            restocked = [p for h, p in current.items() if h in prev and p["available"] and not prev[h].get("available")]
            went_oos = [p for h, p in current.items() if h in prev and not p["available"] and prev[h].get("available")]
            if new_products:
                lines = [f"<b>🆕 TOYBOX — {len(new_products)} New Product(s)!</b>"]
                lines += [fmt_product(p) for p in new_products]
                await send_telegram("\n".join(lines), client)
                log_events("toybox", "new", new_products)
            if restocked:
                lines = ["<b>🟢 TOYBOX — Back In Stock!</b>"]
                lines += [fmt_product(p, "✅") for p in restocked]
                await send_telegram("\n".join(lines), client)
                log_events("toybox", "restock", restocked)
            if went_oos:
                log.info("Toybox: %d went OOS (not alerting)", len(went_oos))
            await alert_price_changes("toybox", "🧸 TOYBOX", prev, current, client)
            if not (new_products or restocked):
                log.info("Toybox: no changes")

        state["toybox"] = current
    except Exception as exc:
        log.error("Toybox check failed: %s", exc)
    return state


# ─── ONE PIECE TCG WATCHERS ───────────────────────────────────────────────────
#
# One Piece was only covered at Virgin and Little Things. A survey of all 14
# retailers found three more that genuinely stock One Piece CARD GAME product:
#   Amazon.ae (~41), Legends (~25), Otakume (~6, all in stock).
# The rest carry only Banpresto figures / Ultimate Guard sleeves, so adding
# watchers there would be pure noise.

ONEPIECE_ACCESSORY_WORDS = ("sleeve", "binder", "folio", "toploader", "top loader",
                            "deck box", "playmat", "play mat", "card case", "xenoskin",
                            "ultimate guard", "protector", "figure", "plush", "keychain",
                            "key chain", "banpresto", "statue", "chogokin")
ONEPIECE_TCG_HINTS = ("card game", "booster", "starter deck", "tcg", "blister",
                      "premium booster", "op-0", "op-1", "eb-0", "prb-0", "st-3", "st-2")


def _is_onepiece_product(title: str) -> bool:
    t = strip_accents(title)
    if "one piece" not in t:
        return False
    if any(w in t for w in ONEPIECE_ACCESSORY_WORDS):
        return False
    return any(h in t for h in ONEPIECE_TCG_HINTS)


async def _onepiece_diff_and_alert(state: dict, client: httpx.AsyncClient,
                                   state_key: str, headline: str, current: dict,
                                   merge: bool = False, max_new: int | None = None) -> None:
    """Shared baseline + new/restock/OOS alerting for the One Piece watchers.
    Mirrors the Lorcana helper, including the armed-but-empty case.

    merge   — keep products that are missing from this pass in state. Needed for
              sources whose result set is unstable (Amazon search): with plain
              replace, a pass that loses page 2 to throttling erases page 2 from
              memory and the next full pass re-announces all of it as "new"
              (19 Sep 2026: 45 + 9 + 1 false "new" alerts in 35 min).
    max_new — more "new" products than this in one pass is a reshuffle or a
              recovered page, not a drop: absorb them silently.
    """
    started_key = f"_{state_key}_started"
    prev = state.get(state_key, {})

    if not state.get(started_key):
        if current:
            in_stock = [p for p in current.values() if p.get("available")]
            lines = [f"<b>{headline} — Monitoring Started ({len(current)} product{'s' if len(current)!=1 else ''})</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            log.info("%s: baseline sent (%d products)", state_key, len(current))
        else:
            log.info("%s: armed — 0 One Piece products yet", state_key)
        state[started_key] = True
    else:
        new_products = [p for k, p in current.items() if k not in prev]
        restocked    = [p for k, p in current.items() if k in prev and p.get("available") and not prev[k].get("available")]
        went_oos     = [p for k, p in current.items() if k in prev and not p.get("available") and prev[k].get("available")]
        if max_new is not None and len(new_products) > max_new:
            log.warning("%s: %d 'new' products in one pass (cap %d) — absorbing silently",
                        state_key, len(new_products), max_new)
            new_products = []
        if new_products:
            lines = [f"<b>🆕 {headline} — {len(new_products)} New One Piece Product(s)!</b>"]
            for p in new_products:
                lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
            log_events(state_key, "new", new_products)
        if restocked:
            lines = [f"<b>🟢 {headline} — Back In Stock!</b>"]
            for p in restocked:
                lines.append(fmt_product(p, "✅"))
            await send_telegram("\n".join(lines), client)
            log_events(state_key, "restock", restocked)
        if went_oos:
            lines = [f"<b>🔴 {headline} — Out of Stock</b>"]
            for p in went_oos:
                lines.append(fmt_product(p, "❌"))
            await send_telegram("\n".join(lines), client)
        await alert_price_changes(state_key, headline, prev, current, client)
        if not (new_products or restocked or went_oos):
            log.info("%s: no changes (%d products)", state_key, len(current))
    state[state_key] = {**prev, **current} if merge else current


async def check_otakume_onepiece(state: dict, client: httpx.AsyncClient) -> dict:
    """Otakume — dedicated /collections/one-piece (Shopify JSON)."""
    log.info("Checking Otakume (One Piece)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        page = 1
        while page <= 3:
            url = f"https://otakume.com/collections/one-piece/products.json?limit=250&page={page}"
            r = await _shopify_get(url, referer="https://otakume.com/", timeout=25, label="Otakume OP")
            if r.status_code != 200:
                log.warning("Otakume One Piece: HTTP %s", r.status_code)
                if page == 1:
                    return state
                break
            prods = json.loads(r.content).get("products", [])
            if not prods:
                break
            for pr in prods:
                title = pr.get("title", "")
                if not _is_onepiece_product(title) or title_excluded(title):
                    continue
                vs = pr.get("variants") or [{}]
                v  = vs[0]
                current[pr.get("handle", title)] = {
                    "title": title,
                    "url": f"https://otakume.com/products/{pr.get('handle','')}",
                    "price": f"AED {v.get('price','0')}",
                    "available": any(x.get("available") for x in vs),
                }
            if len(prods) < 250:
                break
            page += 1
            await asyncio.sleep(random.uniform(1, 2))
        mark_ok(state, "otakume_onepiece")
        await _onepiece_diff_and_alert(state, client, "otakume_onepiece", "🏴‍☠️ OTAKUME (OP)", current)
    except Exception as exc:
        log.error("Otakume One Piece check failed: %s", exc)
    return state


async def check_legends_onepiece(state: dict, client: httpx.AsyncClient) -> dict:
    """Legends Own The Game — Ecwid API keyword search."""
    log.info("Checking Legends (One Piece)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        offset = 0
        while True:
            api = (f"https://app.ecwid.com/api/v3/{ECWID_STORE_ID}/products"
                   f"?keyword=one%20piece&enabled=true&limit=100&offset={offset}&lang=en")
            r = await client.get(api, headers={"Authorization": f"Bearer {ECWID_TOKEN}",
                                               "Accept": "application/json",
                                               "User-Agent": random.choice(USER_AGENTS)}, timeout=25)
            if r.status_code != 200:
                log.warning("Legends One Piece: HTTP %s", r.status_code)
                if offset == 0:
                    return state
                break
            data  = r.json()
            items = data.get("items", [])
            total = data.get("total", 0)
            for it in items:
                name = it.get("name", "")
                if not _is_onepiece_product(name) or title_excluded(name):
                    continue
                current[product_key(name)] = {
                    "title": name, "url": it.get("url", ""),
                    "price": it.get("defaultDisplayedPriceFormatted", "N/A"),
                    "available": bool(it.get("inStock", False)),
                }
            offset += len(items)
            if not items or offset >= total:
                break
        mark_ok(state, "legends_onepiece")
        await _onepiece_diff_and_alert(state, client, "legends_onepiece", "🏴‍☠️ LEGENDS (OP)", current)
    except Exception as exc:
        log.error("Legends One Piece check failed: %s", exc)
    return state


AMAZON_OP_MAX_NEW = 10   # real One Piece drops are a handful of listings, never dozens


async def check_amazon_onepiece(state: dict, client: httpx.AsyncClient) -> dict:
    """Amazon.ae — 'one piece card game' search. Shares Amazon's backoff window,
    since a block applies to the whole domain, not one query."""
    until = float(state.get("_amazon_backoff_until", 0) or 0)
    if until and time.time() < until:
        log.info("Amazon One Piece: in Amazon backoff — skipping")
        return state
    log.info("Checking Amazon (One Piece)...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError:
        return state
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        imps = list(AMAZON_IMPERSONATIONS); random.shuffle(imps)
        got = False
        for page_num in (1, 2):
            url = "https://www.amazon.ae/s?k=one+piece+card+game" + (f"&page={page_num}" if page_num > 1 else "")
            items = None
            for prof in imps:
                async with AsyncSession(impersonate=prof) as cf:
                    r = await cf.get(url, headers={"Accept-Language": "en-AE,en;q=0.9",
                                                   "Referer": "https://www.amazon.ae/"}, timeout=30)
                if r.status_code == 200:
                    sp = BeautifulSoup(r.text, "html.parser")
                    cand = sp.select('div[data-component-type="s-search-result"]')
                    if cand:
                        items = cand
                        break
                await asyncio.sleep(random.uniform(8, 14))
            if not items:
                log.warning("Amazon One Piece: page %d unavailable", page_num)
                break
            got = True
            for it in items:
                asin = it.get("data-asin", "")
                h = it.select_one("h2 a span") or it.select_one("h2 span")
                title = h.get_text(" ", strip=True) if h else ""
                if not asin or not title or not _is_onepiece_product(title) or title_excluded(title):
                    continue
                a = it.select_one("h2 a")
                href = a.get("href", "") if a else ""
                whole = it.select_one(".a-price .a-price-whole")
                frac  = it.select_one(".a-price .a-price-fraction")
                price = ("AED " + whole.get_text(strip=True).rstrip(".") + ("." + frac.get_text(strip=True) if frac else "")) if whole else "N/A"
                blob = it.get_text(" ", strip=True).lower()
                current[asin] = {
                    "title": title,
                    "url": (href if href.startswith("http") else f"https://www.amazon.ae{href}") if href else f"https://www.amazon.ae/dp/{asin}",
                    "price": price,
                    "available": not ("currently unavailable" in blob or "out of stock" in blob),
                }
            await asyncio.sleep(random.uniform(8, 14))
        if not got:
            log.warning("Amazon One Piece: no page fetched — skipping state update")
            return state
        mark_ok(state, "amazon_onepiece")
        await _onepiece_diff_and_alert(state, client, "amazon_onepiece", "🏴‍☠️ AMAZON (OP)", current,
                                       merge=True, max_new=AMAZON_OP_MAX_NEW)
    except Exception as exc:
        log.error("Amazon One Piece check failed: %s", exc)
    return state


# ─── DABDOOB ──────────────────────────────────────────────────────────────────
#
# dabdoob.com/en-AE is a Next.js app: search results are client-rendered and
# the backend (api.primary.dabdoob.net) rejects unsigned calls ("Hash not right
# (x-hash)"), so neither is scrape-able cheaply. Two things ARE plain HTTP:
#   1. /_static_/sitemap/en-AE/products/  — ~30k product URLs, numeric ids
#      ascending, so brand-new listings are detectable by diff (early signal).
#   2. /en-AE/product/<slug>-<id>/        — server-rendered with a JSON-LD
#      Product block: name, price, availability (InStock / OutOfStock).
# Each pass diffs the sitemap for new Pokemon TCG URLs, then reads every
# tracked TCG product page (~15) for price/stock. Cloudflare fronts the site
# but does not challenge plain requests.

DABDOOB_EXCLUDE = ("construx", "building", "figure", "plush", "pieces", "clip-n-go",
                   "bandolier", "backpack", "back-pack", "lunch", "costume", "puzzle",
                   "monopoly", "funko", "keychain", "squishmallow", "vinyl", "playset",
                   "poke-ball-belt", "pencil", "stationery", "art-set", "briefcase",
                   "bottle", "bag-", "-bag")
DABDOOB_TCG_SUBSTR = ("tcg", "booster", "blister", "elite-trainer", "collection", "ex-box",
                      "v-union", "vstar", "bundle", "sleeved", "trainer-box", "premium")
# Bare "pack"/"box" matched pencil packs and backpacks; every real TCG slug is
# already caught by a stronger token above, so only tin/deck remain here.
DABDOOB_TCG_WORDS  = ("tin", "deck")
DABDOOB_MAX_PAGES       = 30   # product pages per pass, safety cap
DABDOOB_CONCURRENCY     = 3    # parallel product-page fetches
DABDOOB_PAGE_TIMEOUT    = 15   # hard wall-clock cap per product page (s); healthy pages take ~2 s
DABDOOB_PAGES_BUDGET    = 45   # hard wall-clock cap for the whole page phase (s)
DABDOOB_SITEMAP_TIMEOUT = 60
DABDOOB_MAX_BODY        = 1_500_000   # chars to read before giving up on JSON-LD
_DABDOOB_LD_RE = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.S)


def _dabdoob_is_tcg(url: str) -> bool:
    slug = url.rstrip("/").rsplit("/", 1)[-1].lower()
    if "pokemon" not in slug:
        return False
    if any(x in slug for x in DABDOOB_EXCLUDE):
        return False
    if any(x in slug for x in DABDOOB_TCG_SUBSTR):
        return True
    words = set(slug.split("-"))
    return any(w in words for w in DABDOOB_TCG_WORDS)


def _dabdoob_pid(url: str) -> str:
    m = re.search(r"-(\d+)/?$", url)
    return m.group(1) if m else url


def _dabdoob_product_ld(html: str) -> dict | None:
    """First JSON-LD block whose @type is Product, or None."""
    for m in _DABDOOB_LD_RE.finditer(html):
        try:
            d = json.loads(m.group(1))
        except Exception:
            continue
        typ = d.get("@type")
        if typ == "Product" or (isinstance(typ, list) and "Product" in typ):
            return d
    return None


def _dabdoob_parse_product(html: str, url: str) -> dict | None:
    """JSON-LD Product first; fall back to page text for stock."""
    title = price = None; available = None
    d = _dabdoob_product_ld(html)
    if d:
        title = d.get("name") or title
        off = d.get("offers") or {}
        if isinstance(off, list):
            off = off[0] if off else {}
        if off.get("price") is not None:
            try:
                price = f"AED {float(off['price']):.2f}"
            except Exception:
                price = f"AED {off['price']}"
        av = str(off.get("availability") or "")
        if av:
            available = "InStock" in av or "LimitedAvailability" in av or "PreOrder" in av
    if not title:
        h1 = re.search(r"<h1[^>]*>(.*?)</h1>", html, re.S)
        title = re.sub(r"<[^>]+>", "", h1.group(1)).strip() if h1 else None
    if available is None:
        low = html.lower()
        available = not ("out of stock" in low or "sold out" in low or "notify me" in low)
    if not title:
        return None
    return {"title": title, "url": url, "price": price or "N/A", "available": bool(available)}


async def _dabdoob_fetch_page(client: httpx.AsyncClient, url: str, hdr: dict) -> tuple[str, str | None]:
    """Stream a product page and stop as soon as its Product JSON-LD has arrived.

    Dabdoob's Next.js SSR streams the body and can hold the connection open
    for many minutes after the useful part was sent (a live test saw 14 pages
    take 85 min one pass and 80 s the next). A read-timeout never fires while
    bytes trickle in, so the caller also wraps this in a wall-clock deadline.
    Returns (status, html) with status one of ok / gone / http.
    """
    buf: list[str] = []
    size = 0
    # Sitemap URLs carry a trailing slash that 308-redirects to the bare
    # path; fetch the bare path directly and save a round trip per page.
    async with client.stream("GET", url.rstrip("/"), headers=hdr, timeout=DABDOOB_PAGE_TIMEOUT) as r:
        if r.status_code in (404, 410):
            return "gone", None
        if r.status_code != 200:
            return "http", None
        async for chunk in r.aiter_text():
            buf.append(chunk)
            size += len(chunk)
            html = "".join(buf)
            if "ld+json" in html and _dabdoob_product_ld(html):
                return "ok", html
            if size >= DABDOOB_MAX_BODY:
                return "ok", html
    return "ok", "".join(buf)


async def check_dabdoob(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Dabdoob...")
    hdr = get_headers("https://dabdoob.com/en-AE")
    try:
        await asyncio.sleep(random.uniform(1, 3))

        # ── 1. sitemap: which Pokemon TCG product URLs exist right now ────
        r = await asyncio.wait_for(
            client.get(URLS["dabdoob_sitemap"], headers=hdr, timeout=DABDOOB_SITEMAP_TIMEOUT),
            DABDOOB_SITEMAP_TIMEOUT + 5,
        )
        if r.status_code != 200:
            log.warning("Dabdoob: sitemap HTTP %s — skipping pass", r.status_code)
            return state
        all_urls = re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", r.text)
        if len(all_urls) < 1000:
            log.warning("Dabdoob: sitemap parsed only %d URLs — treating as failed", len(all_urls))
            return state
        tcg_urls = {_dabdoob_pid(u): u for u in all_urls if "/product/" in u and _dabdoob_is_tcg(u)}
        log.info("Dabdoob: %d sitemap URLs, %d Pokemon TCG", len(all_urls), len(tcg_urls))
        if not tcg_urls:
            log.warning("Dabdoob: 0 TCG URLs matched — slug filter may need updating")
            return state

        prev = state.get("dabdoob") or {}
        first_run = not prev
        # A sitemap pid is a "new listing" candidate until its page has
        # actually been read. That keeps two failure modes apart: a page that
        # times out today still alerts when it finally loads, and a page that
        # was never read during the baseline cannot masquerade as new later.
        seen = set(state.get("dabdoob_seen") or [])
        if not first_run and not seen:
            seen = set(prev)                    # state written before dabdoob_seen existed
        candidates = [pid for pid in tcg_urls if pid not in seen]

        # ── 2. product pages: price + stock, bounded by wall-clock ────────
        sem = asyncio.Semaphore(DABDOOB_CONCURRENCY)

        async def _one(pid: str, url: str):
            async with sem:
                await asyncio.sleep(random.uniform(0.2, 0.9))
                try:
                    status, html = await asyncio.wait_for(
                        _dabdoob_fetch_page(client, url, hdr), DABDOOB_PAGE_TIMEOUT)
                except asyncio.TimeoutError:
                    return pid, "timeout", None
                except Exception as exc:
                    log.debug("Dabdoob: fetch %s failed: %s: %s", pid, type(exc).__name__, exc)
                    return pid, "error", None
                return pid, status, html

        targets = list(tcg_urls.items())[:DABDOOB_MAX_PAGES]
        tasks = [asyncio.create_task(_one(pid, url)) for pid, url in targets]
        done, pending = await asyncio.wait(tasks, timeout=DABDOOB_PAGES_BUDGET)
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        current: dict[str, dict] = {}
        outcomes: dict[str, int] = {}
        read = 0
        for t in done:
            pid, status, html = t.result()
            if status != "ok":
                outcomes[status] = outcomes.get(status, 0) + 1
                continue
            read += 1
            seen.add(pid)                       # page read → no longer a candidate
            info = _dabdoob_parse_product(html, tcg_urls[pid])
            if not info or title_excluded(info["title"]) or not is_pokemon_title(info["title"]):
                continue
            current[pid] = info
        if pending:
            outcomes["over budget"] = len(pending)
        problems = ", ".join(f"{v} {k}" for k, v in outcomes.items())

        if not current:
            log.warning("Dabdoob: no product pages parsed (%s) — skipping state update",
                        problems or "no usable pages")
            return state
        log.info("Dabdoob: %d/%d product page(s) read%s, %d in stock", read, len(targets),
                 f" ({problems})" if problems else "",
                 sum(1 for v in current.values() if v["available"]))
        mark_ok(state, "dabdoob")

        # ── 3. alerts ─────────────────────────────────────────────────────
        if first_run:
            seen.update(tcg_urls)               # everything listed today is the baseline
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>🧸 DABDOOB — Monitoring Started ({len(current)} Pokemon TCG products)</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                for v in in_stock[:20]:
                    lines.append(fmt_product(v))
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            log.info("Dabdoob: baseline sent (%d products)", len(current))
        else:
            new_products = [current[p] for p in candidates if p in current]
            restocked    = [v for p, v in current.items() if p in prev and v["available"] and not prev[p].get("available")]
            went_oos     = [v for p, v in current.items() if p in prev and not v["available"] and prev[p].get("available")]
            if new_products:
                lines = [f"<b>🆕 DABDOOB — {len(new_products)} New Pokemon TCG Listing(s)!</b>",
                         "<i>Spotted in the product sitemap.</i>"]
                for v in new_products:
                    lines.append(fmt_product(v))
                await send_telegram("\n".join(lines), client)
                log_events("dabdoob", "new", new_products)
            if restocked:
                lines = [f"<b>🟢 DABDOOB — {len(restocked)} Back In Stock!</b>"]
                for v in restocked:
                    lines.append(fmt_product(v, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events("dabdoob", "restock", restocked)
            if went_oos:
                lines = ["<b>🔴 DABDOOB — Out of Stock</b>"]
                for v in went_oos:
                    lines.append(fmt_product(v, "❌"))
                await send_telegram("\n".join(lines), client)
            await alert_price_changes("dabdoob", "🧸 DABDOOB", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("Dabdoob: no changes")

        merged = dict(prev)
        merged.update(current)
        state["dabdoob"] = merged
        state["dabdoob_seen"] = sorted(seen)
    except Exception as exc:
        log.error("Dabdoob check failed: %s: %s", type(exc).__name__, exc)
    return state

# ─── LEGENDS OWN THE GAME ─────────────────────────────────────────────────────

ECWID_STORE_ID = "111644017"
ECWID_TOKEN    = "public_vfBW4FXuDaLUE2LLuBcU8ZLUAgZ5pKV5"


async def legends_auto_add_to_cart(products: list[dict], client: httpx.AsyncClient) -> None:
    """Open a headed browser, navigate to Legends, and add watchlist products to cart via Ecwid API.
    Then send Telegram alert to go checkout."""
    auto_cfg = CFG.get("legends_auto_checkout", {})
    if not auto_cfg.get("enabled"):
        return

    ecwid_ids = [p["ecwid_id"] for p in products if p.get("ecwid_id")]
    if not ecwid_ids:
        log.warning("Legends auto-cart: no Ecwid IDs to add")
        return

    log.info("Legends auto-cart: adding %d product(s) to cart...", len(ecwid_ids))

    try:
        from patchright.async_api import async_playwright as pw_launch
        async with pw_launch() as pw:
            browser = await pw.chromium.launch(
                headless=False,
                args=["--no-sandbox", "--disable-blink-features=AutomationControlled"],
            )
            page = await browser.new_page()
            await page.goto("https://legendsownthegame.com", wait_until="domcontentloaded", timeout=35_000)
            await page.wait_for_timeout(4000)

            # Add each product via Ecwid JS API
            for ecwid_id in ecwid_ids:
                result = await page.evaluate(f"""
                    new Promise((resolve) => {{
                        if (typeof Ecwid !== 'undefined' && Ecwid.Cart) {{
                            Ecwid.Cart.addProduct({{id: {ecwid_id}, quantity: 1, callback: function(success, product) {{
                                resolve(success ? 'added' : 'failed');
                            }}}});
                        }} else {{
                            resolve('no_ecwid');
                        }}
                    }})
                """)
                log.info("Legends auto-cart: product %s → %s", ecwid_id, result)
                await page.wait_for_timeout(1500)

            # Navigate to cart
            await page.goto("https://legendsownthegame.com/products/cart", wait_until="domcontentloaded", timeout=20_000)
            await page.wait_for_timeout(2000)

            # Send Telegram alert
            names = "\n".join(f"  🛒 {p['title']} — {p['price']}" for p in products)
            await send_telegram(
                f"<b>🚨 LEGENDS — ITEMS ADDED TO CART!</b>\n\n"
                f"{names}\n\n"
                f"<b>👉 Cart is open on your laptop — GO CHECKOUT NOW!</b>\n\n"
                f'<a href="https://legendsownthegame.com/products/cart">Open Cart</a>',
                client,
            )
            log.info("Legends auto-cart: cart open, alert sent")

            # Keep browser open for user to checkout
            await page.wait_for_timeout(300_000)  # 5 minutes
            await browser.close()

    except Exception as exc:
        log.error("Legends auto-cart failed: %s", exc)
        await send_telegram(
            f"⚠️ <b>Legends auto-cart failed!</b>\n\n"
            f"Error: {exc}\n\n"
            f"Add manually: https://legendsownthegame.com/products/cart",
            client,
        )


async def check_legends_own_the_game(state: dict, client: httpx.AsyncClient) -> dict:
    """Legends Own The Game runs on Ecwid — uses their public JSON API directly.
    No browser needed; paginate through all enabled Pokemon products."""
    log.info("Checking Legends Own The Game...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))

        # Paginate through all results (Ecwid API max 100 per page).
        # Search both the plain and accented spellings; merge by product key.
        limit = 100
        for kw in ("pokemon", "Pok%C3%A9mon"):  # plain + accented (Pokémon)
            offset = 0
            while True:
                api_url = (
                    f"https://app.ecwid.com/api/v3/{ECWID_STORE_ID}/products"
                    f"?keyword={kw}&category=176121252&enabled=true&limit={limit}&offset={offset}&lang=en"
                )
                resp = await client.get(
                    api_url,
                    headers={
                        "Authorization": f"Bearer {ECWID_TOKEN}",
                        "Accept":        "application/json",
                        "User-Agent":    random.choice(USER_AGENTS),
                    },
                    timeout=25,
                )

                if resp.status_code != 200:
                    log.warning("Legends Own The Game: API returned HTTP %s (keyword=%s)", resp.status_code, kw)
                    break  # skip this keyword; keep whatever the other term returned

                data  = resp.json()
                items = data.get("items", [])
                total = data.get("total", 0)
                log.info("Legends Own The Game: fetched %d/%d products (keyword=%s offset=%d)",
                         len(items), total, kw, offset)

                for item in items:
                    name = item.get("name", "")
                    if not name or len(name) < 3:
                        continue
                    price      = item.get("defaultDisplayedPriceFormatted", "N/A")
                    in_stock   = bool(item.get("inStock", False))
                    prod_url   = item.get("url", "")
                    ecwid_id   = item.get("id")
                    key        = product_key(name)
                    current[key] = {
                        "title":     name,
                        "url":       prod_url,
                        "price":     price,
                        "available": in_stock,
                        "ecwid_id":  ecwid_id,
                    }

                offset += len(items)
                if not items or offset >= total:
                    break
            await asyncio.sleep(random.uniform(0.5, 1.5))

        if not current:
            # Do NOT wipe the baseline: a transient empty 200 (Ecwid hiccup /
            # rate limit) previously reset state, so the next good pass
            # re-baselined ~100 products as a spam wall that buried real alerts.
            log.warning("Legends Own The Game: no Pokemon products returned by API — keeping previous state")
            return state

        log.info("Legends Own The Game: %d products found", len(current))

        mark_ok(state, "legends_own_the_game")

        prev      = state.get("legends_own_the_game", {})
        first_run = len(prev) == 0

        if first_run:
            in_stock_list  = [v for v in current.values() if v["available"]]
            out_stock_list = [v for v in current.values() if not v["available"]]
            lines = [f"<b>🎴 LEGENDS OWN THE GAME — Monitoring Started ({len(current)} products)</b>"]
            if in_stock_list:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock_list[:20]:
                    lines.append(fmt_product(p))
                if len(in_stock_list) > 20:
                    lines.append(f"  ...and {len(in_stock_list) - 20} more in stock")
            if out_stock_list:
                lines.append("\n❌ <b>Out of Stock:</b>")
                for p in out_stock_list[:10]:
                    lines.append(fmt_product(p))
                if len(out_stock_list) > 10:
                    lines.append(f"  ...and {len(out_stock_list) - 10} more out of stock")
            await send_telegram("\n".join(lines), client)
            log.info("Legends Own The Game: baseline sent (%d products)", len(current))

        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] != prev[pid]["available"]:
                    (restocked if prod["available"] else went_oos).append(prod)

            if new_products:
                lines = [f"<b>🆕 LEGENDS OWN THE GAME — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
            if restocked:
                lines = ["<b>🟢 LEGENDS OWN THE GAME — Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
            if went_oos:
                lines = ["<b>🔴 LEGENDS OWN THE GAME — Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
            await alert_price_changes("legends_own_the_game", "🎴 LEGENDS", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("Legends Own The Game: no changes")

            # ── Auto-cart: check if any new/restocked products match the watchlist ──
            auto_cfg = CFG.get("legends_auto_checkout", {})
            if auto_cfg.get("enabled"):
                watchlist = [w.lower() for w in auto_cfg.get("watchlist", [])]
                cart_candidates = []
                for p in (new_products + restocked):
                    if p.get("available") and any(w in p["title"].lower() for w in watchlist):
                        cart_candidates.append(p)
                if cart_candidates:
                    log.info("Legends auto-cart: %d watchlist product(s) matched!", len(cart_candidates))
                    # Fire and forget — don't block the monitor loop
                    asyncio.create_task(legends_auto_add_to_cart(cart_candidates, client))

        state["legends_own_the_game"] = current

    except Exception as exc:
        log.error("Legends Own The Game check failed: %s", exc)

    return state


# ─── COLORLAND TOYS (Shopify SSR) ─────────────────────────────────────────────

COLORLAND_BLOCKLIST = {
    # flap in/out of stock constantly, or aren't Pokemon TCG
    "pokemon-my-partner-pikachu-pkw0030",
    "vtech-paw-patrol-learning-watch-chase-80-551603",
    "vtech-paw-patrol-learning-watch-marshall-80-551663",
    "uno-dos-refresh-card-game-hnn01",
    "uno-dos-card-game-frm36",
}


def _colorland_parse_cards(html: str) -> list[dict]:
    """Colorland's new (Oct 2026) card layout: article[data-h] with data-vid
    (variant), data-max (stock), a.name (title), .price strong. Returns dicts
    with title/url/price/available/variant_id/stock."""
    soup = BeautifulSoup(html, "html.parser")
    out = []
    for art in soup.select("article[data-h]"):
        handle = (art.get("data-h") or "").strip()
        if not handle:
            continue
        vid = (art.get("data-vid") or "").strip() or None
        stock = None
        raw = art.get("data-max")
        if raw not in (None, ""):
            try:
                stock = int(raw)
            except Exception:
                stock = None
        title_el = art.select_one("a.name")
        title = title_el.get_text(strip=True) if title_el else handle.replace("-", " ").title()
        if not title or len(title) < 3:
            continue
        price_el = art.select_one(".price strong") or art.select_one(".price")
        price = price_el.get_text(strip=True) if price_el else "N/A"
        out.append({
            "title": title,
            "url": f"https://colorlandtoys.com/products/{handle}",
            "price": price,
            "available": (stock is None) or (stock > 0),
            "variant_id": vid,
            "stock": stock,
        })
    return out


def _colorland_alert_line(prod: dict, status_icon: str = "") -> str:
    line = fmt_product(prod, status_icon)
    if prod.get("stock") is not None:
        line += f"  <i>({prod['stock']} left)</i>"
    if prod.get("variant_id"):
        line += f'\n     🛒 <a href="https://colorlandtoys.com/cart/add?id={prod["variant_id"]}&amp;quantity=1">ADD TO BASKET</a>'
    return line


async def check_colorland_toys(state: dict, client: httpx.AsyncClient) -> dict:
    """Colorland Toys — Shopify SSR. New card layout: article[data-h] with
    data-vid / data-max, a.name, .price strong. Sold-out items are dropped from
    search, so the two-miss rule treats a vanish as sold-out and a return as a
    restock."""
    log.info("Checking Colorland Toys...")

    # One-time re-baseline after the reader changed: discard old-format state so
    # the first check sends one summary, not a diff flood against stale entries.
    if not state.get("_colorland_card_reader_v2"):
        state["_colorland_card_reader_v2"] = True
        state["colorland_toys"] = {}
        state["_colorland_startup_sent"] = False

    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))
        # Search both plain and accented spellings; merge by handle.
        colorland_bases = [URLS["colorland_toys"], URLS.get("colorland_toys_accented")]
        colorland_bases = [b for b in colorland_bases if b]
        total_pages = 0
        for base in colorland_bases:
            page_num = 1
            while page_num <= 15:  # safety cap
                url = base if page_num == 1 else f"{base}&page={page_num}"
                resp = await client.get(url, headers=get_headers("https://colorlandtoys.com/"), timeout=25)
                if resp.status_code == 429:
                    log.warning("Colorland Toys: rate limited on page %d — waiting 30s and retrying", page_num)
                    await asyncio.sleep(30)
                    resp = await client.get(url, headers=get_headers("https://colorlandtoys.com/"), timeout=25)
                if resp.status_code != 200:
                    log.warning("Colorland Toys: HTTP %s on page %d — stopping this search", resp.status_code, page_num)
                    break
                items = _colorland_parse_cards(resp.text)
                if not items:
                    break
                for it in items:
                    h = it["url"].rsplit("/products/", 1)[-1]
                    if h in COLORLAND_BLOCKLIST:
                        continue
                    if not is_pokemon_title(it["title"]):
                        continue
                    current[h] = it
                total_pages += 1
                page_num += 1
                await asyncio.sleep(random.uniform(3, 6))
            await asyncio.sleep(random.uniform(2, 4))

        if not current:
            log.warning("Colorland Toys: no products found — selectors may have changed")
            return state

        log.info("Colorland Toys: %d products found across %d page(s)", len(current), total_pages)

        mark_ok(state, "colorland_toys")

        prev      = state.get("colorland_toys", {})
        first_run = len(prev) == 0

        # One-shot summary (Started/Resumed) — no per-product alert flood.
        if first_run or not state.get("_colorland_startup_sent"):
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>🧩 COLORLAND TOYS — Monitoring {'Started' if first_run else 'Resumed'} ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock[:25]:
                    lines.append(_colorland_alert_line(p))
                if len(in_stock) > 25:
                    lines.append(f"  ...and {len(in_stock) - 25} more in stock")
            await send_telegram("\n".join(lines), client)
            state["_colorland_startup_sent"] = True
            log.info("Colorland Toys: baseline sent (%d products)", len(current))
        else:
            new_products, restocked = [], []
            for h, pd in current.items():
                if h not in prev:
                    new_products.append(pd)
                elif pd["available"] and not prev[h].get("available"):
                    restocked.append(pd)
            if new_products:
                new_products.sort(key=lambda v: not v["available"])
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(new_products) else ""
                lines = [f"<b>{tag}🆕 COLORLAND TOYS — {len(new_products)} New Product(s)!</b>"]
                lines += [_colorland_alert_line(v) for v in new_products]
                await send_telegram("\n".join(lines), client)
                log_events("colorland_toys", "new", new_products)
            if restocked:
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(restocked) else ""
                lines = [f"<b>{tag}🟢 COLORLAND TOYS — {len(restocked)} Back In Stock!</b>"]
                lines += [_colorland_alert_line(v, "✅") for v in restocked]
                await send_telegram("\n".join(lines), client)
                log_events("colorland_toys", "restock", restocked)
            await alert_price_changes("colorland_toys", "🧩 COLORLAND TOYS", prev, current, client)
            if not (new_products or restocked):
                log.info("Colorland Toys: no changes")

        # Two-miss rule: an item that vanishes from search (sold out) is kept one
        # extra pass before being marked unavailable, so a flicker won't re-alert
        # and a real return still shows as a restock.
        merged, _ = _age_missing(prev, current)
        state["colorland_toys"] = merged

    except Exception as exc:
        log.error("Colorland Toys check failed: %s", exc)

    return state


# ─── TOY CORNER ───────────────────────────────────────────────────────────────

async def check_toycorner(state: dict, client: httpx.AsyncClient) -> dict:
    """Toy Corner — WooCommerce store, server-rendered HTML.
    Parses the Pokemon trading cards category page; paginates via /page/N/."""
    log.info("Checking Toy Corner...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))
        base_url    = URLS["toycorner"]
        page_num    = 1
        fetch_error = False
        max_pages   = 12  # safety cap
        while page_num <= max_pages:
            url = base_url if page_num == 1 else f"{base_url.rstrip('/')}/page/{page_num}/"
            resp = await client.get(
                url,
                headers=get_headers("https://toycorner.ae/"),
                timeout=25,
                follow_redirects=True,
            )
            if resp.status_code == 404 and page_num > 1:
                break  # past last page
            if resp.status_code == 429:
                log.warning("Toy Corner: rate limited on page %d — waiting 30s and retrying", page_num)
                await asyncio.sleep(30)
                resp = await client.get(url, headers=get_headers("https://toycorner.ae/"), timeout=25, follow_redirects=True)
            if resp.status_code != 200:
                log.warning("Toy Corner: HTTP %s on page %d — skipping state update", resp.status_code, page_num)
                fetch_error = True
                break

            soup  = BeautifulSoup(resp.text, "html.parser")
            items = soup.find_all(attrs={"class": lambda c: c and "type-product" in c})
            log.info("Toy Corner: page %d — %d items", page_num, len(items))

            if not items:
                break

            for item in items:
                classes = " ".join(item.get("class", []))
                pid_m   = re.search(r"post-(\d+)", classes)
                if not pid_m:
                    continue
                pid       = pid_m.group(1)
                available = ("instock" in classes) and ("outofstock" not in classes)

                # Title
                title_el = item.select_one(".product-title") or item.select_one("h2") or item.select_one("h3")
                title    = title_el.get_text(strip=True) if title_el else ""
                if not title:
                    img = item.find("img")
                    title = (img.get("alt") if img else "") or ""
                if not title or len(title) < 3:
                    continue
                if title_excluded(title):
                    continue

                # URL
                a = item.find("a", href=re.compile(r"/product/"))
                prod_url = a["href"] if a else f"https://toycorner.ae/?p={pid}"

                # Price — prefer <ins> (sale price), else first .woocommerce-Price-amount
                pr_el  = item.select_one(".price")
                price  = "N/A"
                if pr_el:
                    target  = pr_el.find("ins") or pr_el
                    amt_el  = target.select_one(".woocommerce-Price-amount bdi") or target.select_one(".woocommerce-Price-amount")
                    if amt_el:
                        price = f"AED {amt_el.get_text(strip=True)}"

                current[pid] = {"title": title, "url": prod_url, "price": price, "available": available}

            if len(items) < 12:
                break  # last page (default WooCommerce page size)
            page_num += 1
            await asyncio.sleep(random.uniform(3, 6))

        if fetch_error:
            log.warning("Toy Corner: pagination error — state not updated")
            return state

        if not current:
            log.warning("Toy Corner: no products found — selectors may have changed")
            return state

        log.info("Toy Corner: %d products found across %d page(s)", len(current), page_num)

        mark_ok(state, "toycorner")

        prev      = state.get("toycorner", {})
        first_run = len(prev) == 0

        # Send startup summary on first check of each session
        if first_run or not state.get("_toycorner_startup_sent"):
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]
            lines = [f"<b>🧸 TOY CORNER — Monitoring {'Started' if first_run else 'Resumed'} ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
                if len(in_stock) > 20:
                    lines.append(f"  ...and {len(in_stock) - 20} more in stock")
            if out_stock:
                lines.append(f"\n❌ <b>Out of Stock:</b> {len(out_stock)} product(s)")
            await send_telegram("\n".join(lines), client)
            state["_toycorner_startup_sent"] = True
            log.info("Toy Corner: baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] != prev[pid]["available"]:
                    (restocked if prod["available"] else went_oos).append(prod)

            if new_products:
                lines = [f"<b>🆕 TOY CORNER — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
                log_events("toycorner", "new", new_products)
            if restocked:
                lines = ["<b>🟢 TOY CORNER — Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events("toycorner", "restock", restocked)
            if went_oos:
                lines = ["<b>🔴 TOY CORNER — Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
                log_events("toycorner", "oos", went_oos)
            await alert_price_changes("toycorner", "🧸 TOY CORNER", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("Toy Corner: no changes")

        # Merge so transient pagination flickers don't re-alert
        merged = state.get("toycorner", {})
        merged.update(current)
        state["toycorner"] = merged

    except Exception as exc:
        log.error("Toy Corner check failed: %s", exc)

    return state


# ─── KINOKUNIYA UAE ───────────────────────────────────────────────────────────

# ─── KINOKUNIYA (kinokuniya.ae — Shopify) ─────────────────────────────────────
#
# Late Sep 2026 Kinokuniya moved from uae.kinokuniya.com (custom site, /bw/
# barcodes, /events pages) to kinokuniya.ae (Shopify, kinokuniya-ae.myshopify
# .com). Every old URL now redirects to the new homepage, so the old checkers
# read a page with 0 products — which they treated as the normal resting state
# and so never flagged. Event pages don't exist on the new site.
#
# On the new site:
#   • Cards are type "book", vendor "Books Kinokuniya UAE", inside the ~14k
#     product toys-collectibles collection — no TCG collection/tag to filter on.
#   • Pokemon TCG titles often omit "Pokemon": "Mega Evolutions (ME-05) Pitch
#     Black Booster". Set names/codes must match too.
#   • /search and /collections render server-side; titles come off the cards.
# Each pass reads the 50 most recently published products store-wide from
# /products.json (JSON; the HTML collection page got 403-blocked from Railway),
# so a new listing is caught under any name; every KINO_FULL_SEARCH_EVERY s it
# also walks a full keyword search. Tracked TCG products not in the feed are
# read from /products/<handle>.js for stock, price and variant id.

KINO_BASE              = "https://kinokuniya.ae"
KINO_HDR               = {"Referer": "https://kinokuniya.ae/", "Accept-Language": "en-US,en;q=0.9"}
KINO_SEARCH_TERMS      = ("tcg", "mega evolutions", "pokemon", "pokémon", "30th anniversary")
KINO_SEARCH_MAX_PAGES  = 12
# Newest-published products across the whole store, as JSON. /products.json is
# sorted by published_at descending, so a newly published TCG product is at the
# top. Replaced the newest-first toys-collectibles HTML page on 30 Sep 2026:
# polled once a minute from Railway, that page drew HTTP 403 from about an hour
# after go-live and ~96% of the time after that; the JSON feed is not blocked.
KINO_FEED_URL          = KINO_BASE + "/products.json?limit=50"
KINO_INTERVAL          = 30     # seconds, on its own loop (see monitor_loop)
# Pacing (1 Oct 2026). A 30th Anniversary listing was live for about a minute,
# so stock flips on watched products are checked every 30 s. To keep the load
# low, only the fast passes' single-product /products/<handle>.js reads run that
# often, and only for products not currently in stock; the store-wide feed and
# the in-stock products are still read every KINO_FEED_EVERY s. Any 403/429
# from the store drops the whole loop to KINO_SLOW_INTERVAL for KINO_SLOW_FOR s
# (the once-a-minute HTML page got this loop blocked on 29-30 Sep).
KINO_FEED_EVERY        = 60
KINO_SLOW_INTERVAL     = 60
KINO_SLOW_FOR          = 600
_KINO = {"slow_until": 0.0}


def _kino_note_status(code: int, what: str) -> None:
    if code in (403, 429):
        if time.time() >= _KINO["slow_until"]:
            log.warning("Kinokuniya: HTTP %s on %s — slowing to %ds for %d min",
                        code, what, KINO_SLOW_INTERVAL, KINO_SLOW_FOR // 60)
        _KINO["slow_until"] = time.time() + KINO_SLOW_FOR


def _kino_interval() -> int:
    return KINO_SLOW_INTERVAL if time.time() < _KINO["slow_until"] else KINO_INTERVAL
KINO_FULL_SEARCH_EVERY = 1800   # full walk takes ~60-90 s; new listings are caught every pass by the newest-first scan
KINO_NEW_MAX_AGE_DAYS  = 7    # an older TCG listing first seen via search is a baseline gap, not news
# Kinokuniya publishes a listing (out of stock), pulls it minutes later and
# republishes it, over and over (1 Oct 2026: three "new listing" alerts in 20
# min for products that were never buyable). A pulled product is therefore
# remembered as unlisted and still polled every pass: its return is silent
# unless it is actually in stock. Forgotten after this many days unlisted.
KINO_UNLISTED_KEEP_DAYS = 14
KINO_NOT_TCG = ("sticker", "handbook", "book", "guide", "how to draw", "colouring", "coloring", "annual",
                "manga", "puzzle", "encyclopedia", "adventures", "vol.", "graphic novel", "reader",
                "atlas", "trivia", "word games", "pop!", "funko", "mug", "plush", "figure", "capsule",
                "pendant", "keychain", "charm", "t-shirt", "notebook", "calendar", "box set")
KINO_TCG_HINTS = ("tcg", "trading card", "card game", "booster", "blister", "elite trainer",
                  "premium collection", "collection box", "ex box", "bundle", "binder",
                  "poster collection", "special collection")
_KINO_TCG_WORDS = re.compile(r"\b(?:tins?|decks?|etb|upc)\b")     # whole words: "tin" must not match "Tina"/"Tintin"
_KINO_LINK_RE = re.compile(r"/products/([^?#/\"]+)")


class _KinoSkipFeed(Exception):
    """Internal: this pass does not read the store-wide feed."""


def _kino_is_pokemon_tcg(title: str) -> bool:
    t = strip_accents(title)
    if not t or title_excluded(title) or any(w in t for w in KINO_NOT_TCG):
        return False
    if re.search(r"mega evolutions?\b|\((?:me|sv|swsh)-?\d", t):
        return True
    tcg_shaped = any(h in t for h in KINO_TCG_HINTS) or bool(_KINO_TCG_WORDS.search(t))
    # 30th Anniversary is the priority line and Kinokuniya drops "Pokemon" from
    # card titles, so "30th Anniversary Elite Trainer Box" must match on its own.
    # Books ("... 30th Anniversary Edition") have no card-product word and stay out.
    if "30th" in t and tcg_shaped:
        return True
    return "pokemon" in t and tcg_shaped


# Kinokuniya's product handle IS the barcode, and The Pokemon Company's products
# share a GS1 prefix. Across the whole 184k-product catalogue (1 Oct 2026) exactly
# three handles carried it — the three TCG products — so a handle match is a
# title-independent catch for anything Kinokuniya names oddly (e.g. a 30th
# Anniversary product listed without "Pokemon" or any card word).
KINO_POKEMON_BARCODES = ("0196214", "196214", "0820650", "820650")


def _kino_match(handle: str, title: str) -> bool:
    if title_excluded(title):
        return False
    return (handle or "").startswith(KINO_POKEMON_BARCODES) or _kino_is_pokemon_tcg(title)


def _kino_is_30th(prods) -> bool:
    return any("30th" in strip_accents(v.get("title", "")) for v in prods)


def _kino_parse_cards(page_html: str) -> list[tuple[str, str, bool]]:
    """(handle, title, available) for each product card, in page order."""
    soup = BeautifulSoup(page_html, "html.parser")
    out, seen = [], set()
    for li in soup.select("li.product-item"):
        a = li.select_one("a.product-item__title")
        m = _KINO_LINK_RE.search(a.get("href", "")) if a else None
        if not m or m.group(1) in seen:
            continue
        for lab in a.select(".product-item__image-wrapper"):
            lab.decompose()                      # drops "Best Seller" style labels
        title = re.sub(r"\s+", " ", a.get_text(" ", strip=True))
        if not title:
            continue
        available = not re.search(r"sold out|out of stock", li.get_text(" ", strip=True), re.I)
        seen.add(m.group(1))
        out.append((m.group(1), title, available))
    return out


async def _kino_product(cf, handle: str):
    """Product details from /products/<handle>.js; "gone" on 404, None on error."""
    import html as _html
    try:
        r = await cf.get(f"{KINO_BASE}/products/{handle}.js", headers=KINO_HDR, timeout=20)
    except Exception as exc:
        log.debug("Kinokuniya: %s.js failed: %s", handle, exc)
        return None
    if r.status_code == 404:
        return "gone"
    if r.status_code != 200 or "kinokuniya.ae" not in str(r.url):
        _kino_note_status(r.status_code, "a product page")
        return None
    try:
        p = r.json()
    except Exception:
        return None
    vs = p.get("variants") or [{}]
    av = next((v for v in vs if v.get("available")), vs[0])
    return {
        "title":      _html.unescape(p.get("title") or ""),
        "url":        f"{KINO_BASE}/products/{handle}",
        "price":      f"AED {int(p.get('price') or 0) / 100:.2f}",
        "available":  any(v.get("available") for v in vs),
        "variant_id":   av.get("id"),
        "created_at":   p.get("created_at") or "",
        "published_at": p.get("published_at") or "",
    }


def _kino_from_feed(fp: dict) -> dict:
    """Same shape as _kino_product, from a /products.json entry."""
    vs = fp.get("variants") or [{}]
    av = next((v for v in vs if v.get("available")), vs[0])
    try:
        price = f"AED {float(vs[0].get('price') or 0):.2f}"
    except Exception:
        price = "N/A"
    return {
        "title":        fp.get("title") or "",
        "url":          f"{KINO_BASE}/products/{fp.get('handle')}",
        "price":        price,
        "available":    any(v.get("available") for v in vs),
        "variant_id":   av.get("id"),
        "created_at":   fp.get("created_at") or "",
        "published_at": fp.get("published_at") or "",
    }


def _kino_alert_line(prod: dict, status_icon: str = "") -> str:
    line = fmt_product(prod, status_icon)
    if prod.get("variant_id") and prod.get("available"):
        line += (f'\n     🛒 <a href="{KINO_BASE}/cart/add?id={prod["variant_id"]}&amp;quantity=1">'
                 f"ADD TO BASKET</a>")
    return line


async def check_kinokuniya(state: dict, client: httpx.AsyncClient) -> dict:
    """Kinokuniya UAE on kinokuniya.ae — Pokemon TCG incl. Mega Evolutions sets."""
    log.info("Checking Kinokuniya (kinokuniya.ae)...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc)
        raise

    started  = bool(state.get("_kino_ae_started"))
    prev     = (state.get("kinokuniya") or {}) if started else {}   # old-site keys are meaningless now
    now      = time.time()
    full_due = (not started) or now - float(state.get("_kino_full_at", 0) or 0) >= KINO_FULL_SEARCH_EVERY
    feed_due = full_due or now - float(state.get("_kino_feed_at", 0) or 0) >= KINO_FEED_EVERY - 5

    try:
        await asyncio.sleep(random.uniform(1, 3))
        async with AsyncSession(impersonate=_shopify_impersonate()) as cf:
            async def cards(url: str):
                try:
                    r = await cf.get(url, headers=KINO_HDR, timeout=30)
                except Exception as exc:
                    log.warning("Kinokuniya: %s for %s", type(exc).__name__, url)
                    return None
                if r.status_code != 200 or "kinokuniya.ae" not in str(r.url):
                    log.warning("Kinokuniya: HTTP %s for %s", r.status_code, url)
                    return None
                return _kino_parse_cards(r.text)

            found: dict[str, str] = {}          # handle -> title (Pokemon TCG only)
            newest: set[str] = set()             # handles in the newest-published feed
            feed: dict[str, dict] = {}           # full details for TCG products in the feed
            newest_ok = False
            try:
                if not feed_due:
                    raise _KinoSkipFeed()
                r = await cf.get(KINO_FEED_URL, headers=KINO_HDR, timeout=30)
                if r.status_code == 200 and "kinokuniya.ae" in str(r.url):
                    for fp in r.json().get("products", []):
                        h, t = fp.get("handle"), fp.get("title") or ""
                        if not h:
                            continue
                        newest.add(h)
                        if _kino_match(h, t):
                            found[h] = t
                            feed[h] = _kino_from_feed(fp)
                    newest_ok = True
                    state["_kino_feed_at"] = now
                else:
                    _kino_note_status(r.status_code, "the products feed")
                    log.warning("Kinokuniya: HTTP %s for the products feed", r.status_code)
            except _KinoSkipFeed:
                pass                                # fast pass: product pages only
            except Exception as exc:
                log.warning("Kinokuniya: products feed failed: %s: %s", type(exc).__name__, exc)

            search_ok = False
            if full_due:
                search_ok = True
                for term in KINO_SEARCH_TERMS:
                    term_ok = False
                    for pg in range(1, KINO_SEARCH_MAX_PAGES + 1):
                        cs = await cards(f"{KINO_BASE}/search?q={urllib.parse.quote_plus(term)}&type=product&page={pg}")
                        if cs is None:
                            break
                        term_ok = True
                        if not cs:
                            break
                        for h, t, _a in cs:
                            if _kino_match(h, t):
                                found[h] = t
                        await asyncio.sleep(random.uniform(0.4, 0.9))
                    search_ok = search_ok and term_ok
                # Always advance the full-search timer. Retrying every pass (30 s)
                # on failure hammers the store with 5x403 a minute and drags the
                # shared IP's reputation down (the 3-4 Nov 2026 regression). A
                # failed search just waits for the next 30-min slot.
                state["_kino_full_at"] = now

            # A partial baseline would re-announce everything it missed later.
            if not started and not (newest_ok and search_ok):
                log.warning("Kinokuniya: baseline needs every page — retrying next pass")
                return state
            if feed_due and not newest_ok and not search_ok:
                log.warning("Kinokuniya: all pages failed — skipping pass")
                return state

            current: dict[str, dict] = {}
            answered = 0                         # product pages that gave a real answer
            for h in dict.fromkeys(list(prev) + list(found)):
                was = prev.get(h)
                if not feed_due and was and was.get("available"):
                    current[h] = was             # fast pass: only chase what we're waiting on
                    continue
                info = feed.get(h)
                if info is None:
                    info = await _kino_product(cf, h)
                    await asyncio.sleep(random.uniform(0.3, 0.8))
                    answered += info is not None
                if info == "gone":
                    if was:
                        since = float(was.get("unlisted_at") or now)
                        if now - since > KINO_UNLISTED_KEEP_DAYS * 86400:
                            log.info("Kinokuniya: forgetting long-unlisted %s", was.get("title"))
                            continue
                        if was.get("listed", True):
                            log.info("Kinokuniya: unlisted — %s", was.get("title"))
                        current[h] = {**was, "available": False, "listed": False, "unlisted_at": since}
                    continue
                if info is None:
                    if was:
                        current[h] = was                # transient error: keep what we knew
                    continue
                info["listed"] = True
                if was and not was.get("listed", True):
                    log.info("Kinokuniya: relisted (%s) — %s",
                             "IN STOCK" if info["available"] else "still out of stock", info["title"])
                current[h] = info

            waiting = sum(1 for v in prev.values() if not v.get("available"))
            if not feed_due and waiting and not answered:
                log.warning("Kinokuniya: fast pass got no answers — skipping pass")
                return state

        mark_ok(state, "kinokuniya")
        listed_n = sum(1 for v in current.values() if v.get("listed", True))
        log.info("Kinokuniya: %d Pokemon TCG product(s) listed, %d in stock, %d unlisted but watched%s",
                 listed_n, sum(1 for v in current.values() if v["available"]),
                 len(current) - listed_n,
                 " (full search)" if full_due else ("" if feed_due else " (fast pass)"))

        if not started:
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>📚 KINOKUNIYA — now watching kinokuniya.ae ({len(current)} Pokemon TCG product{'s' if len(current) != 1 else ''})</b>",
                     "<i>Kinokuniya moved to a new website; the old one redirects to it.</i>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                lines += [_kino_alert_line(v) for v in in_stock[:20]]
            oos = len(current) - len(in_stock)
            if oos:
                lines.append(f"\n❌ Out of stock: {oos}")
            await send_telegram("\n".join(lines), client)
            state["_kino_ae_started"] = True
            log.info("Kinokuniya: kinokuniya.ae baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for h, v in current.items():
                if h not in prev:
                    fresh = True
                    stamp = v.get("published_at") or v.get("created_at")
                    if h not in newest and stamp:
                        try:
                            age = datetime.now(timezone.utc) - datetime.fromisoformat(stamp)
                            fresh = age.days <= KINO_NEW_MAX_AGE_DAYS
                        except Exception:
                            pass
                    # An older listing first seen now is usually a baseline gap,
                    # BUT one that is in stock is always announced: on 4 Nov 2026
                    # the monitor was stopped while the Delta Reign ETB went live,
                    # and on restart this rule absorbed it silently.
                    if fresh or v["available"]:
                        new_products.append(v)
                        log.info("Kinokuniya: NEW (%s) — %s",
                                 "in stock" if v["available"] else "out of stock", v["title"])
                    else:
                        log.info("Kinokuniya: absorbing older listing first seen now: %s", v["title"])
                elif v["available"] and not prev[h].get("available"):
                    restocked.append(v)
                elif not v["available"] and prev[h].get("available"):
                    went_oos.append(v)
            if new_products:
                tag = "🚨🎉 30th ANNIVERSARY — " if _kino_is_30th(new_products) else ""
                lines = [f"<b>{tag}🆕 KINOKUNIYA — {len(new_products)} New Pokemon TCG Listing(s)!</b>"]
                lines += [_kino_alert_line(v) for v in new_products]
                await send_telegram("\n".join(lines), client)
                log_events("kinokuniya", "new", new_products)
            if restocked:
                tag = "🚨🎉 30th ANNIVERSARY — " if _kino_is_30th(restocked) else ""
                lines = [f"<b>{tag}🟢 KINOKUNIYA — {len(restocked)} IN STOCK NOW!</b>"]
                lines += [_kino_alert_line(v, "✅") for v in restocked]
                await send_telegram("\n".join(lines), client)
                log_events("kinokuniya", "restock", restocked)
            if went_oos:
                log.info("Kinokuniya: %d went out of stock", len(went_oos))
            await alert_price_changes("kinokuniya", "📚 KINOKUNIYA", prev, current, client)
            if not (new_products or restocked):
                log.info("Kinokuniya: no changes")

        state["kinokuniya"] = current
    except Exception as exc:
        log.error("Kinokuniya check failed: %s: %s", type(exc).__name__, exc)
    return state


# ── RETIRED (Sep 2026): uae.kinokuniya.com event pages. The site moved to
# kinokuniya.ae, which has no /events pages; the event checker and discovery
# below are no longer scheduled. New listings are caught by check_kinokuniya's
# newest-listings scan instead.
# Pinned Kinokuniya event page(s). 1243 (Pitch Black) stays pinned even after it
# drains, so a restock on it is still caught. Override/extend via env:
#   KINOKUNIYA_EVENT_URLS="https://uae.kinokuniya.com/events/1243,https://.../events/1300"
KINOKUNIYA_EVENT_URLS = [
    u.strip() for u in os.environ.get(
        "KINOKUNIYA_EVENT_URLS",
        "https://uae.kinokuniya.com/events/1243",
    ).split(",") if u.strip()
]

# How often to rescan the /events index for brand-new Pokemon event pages.
KINO_DISCOVERY_INTERVAL = int(os.environ.get("KINOKUNIYA_DISCOVERY_INTERVAL", "1800"))


def _parse_kino_event(soup, current: dict, event_name: str) -> None:
    """Extract products from one Kinokuniya event page into `current`.
    Products are <a href='/bw/{barcode}'> links (image + text variants) with an
    adjacent AED price; merged by barcode."""
    for a in soup.select("a[href*='/bw/']"):
        href = a.get("href", "")
        m = re.search(r"/bw/(\d+)", href)
        if not m:
            continue
        barcode = m.group(1)

        txt = a.get_text(" ", strip=True)
        img = a.select_one("img")
        title = txt or (img.get("alt", "") if img else "")
        if title and title_excluded(title):
            continue

        price = "N/A"
        node = a
        for _ in range(4):
            node = node.parent
            if not node:
                break
            pm = re.search(r"AED\s*[\d.,]+", node.get_text(" ", strip=True))
            if pm:
                price = pm.group(0)
                break

        prod_url = href if href.startswith("http") else f"https://uae.kinokuniya.com{href}"
        existing = current.get(barcode)
        if existing and not title:
            continue
        current[barcode] = {
            "title":     title or (existing or {}).get("title", "") or f"Product {barcode}",
            "url":       prod_url,
            "price":     price if price != "N/A" else (existing or {}).get("price", "N/A"),
            "available": True,
            "event":     event_name,
        }


async def discover_kinokuniya_events(state: dict, client: httpx.AsyncClient) -> dict:
    """Scan /events for NEW Pokemon-themed event pages.

    The index only lists currently-promoted events and its labels are image
    alt-text, so each unseen event id must be opened to read its real title
    (h2.eventDetTitle). Classified ids are cached in state so each event is
    only ever fetched once. Finding a new Pokemon event is itself an early
    drop signal, so it alerts."""
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError:
        return state

    try:
        seen  = set(state.get("_kino_seen_events") or [])
        found = list(state.get("_kino_discovered_events") or [])
        newly = []

        async with AsyncSession(impersonate="safari17_0") as cf:
            try:
                await cf.get("https://uae.kinokuniya.com/", timeout=15)
            except Exception:
                pass

            idx = await cf.get(
                "https://uae.kinokuniya.com/events",
                headers={"Referer": "https://uae.kinokuniya.com/", "Accept-Language": "en-US,en;q=0.9"},
                timeout=25,
            )
            if idx.status_code != 200:
                log.warning("Kinokuniya discovery: index HTTP %s", idx.status_code)
                return state

            ids = sorted(set(re.findall(r"/events/(\d+)", idx.text)), key=int, reverse=True)
            unseen = [i for i in ids if i not in seen][:12]  # cap work per pass
            log.info("Kinokuniya discovery: %d event(s) on index, %d unclassified", len(ids), len(unseen))

            for eid in unseen:
                url = f"https://uae.kinokuniya.com/events/{eid}"
                try:
                    r = await cf.get(
                        url,
                        headers={"Referer": "https://uae.kinokuniya.com/events", "Accept-Language": "en-US,en;q=0.9"},
                        timeout=25,
                    )
                    if r.status_code != 200:
                        continue
                    soup = BeautifulSoup(r.text, "html.parser")
                    t_el = soup.select_one("h2.eventDetTitle")
                    title = t_el.get_text(strip=True) if t_el else ""
                    body  = strip_accents(title + " " + (soup.get_text(" ", strip=True)[:4000]))
                    seen.add(eid)
                    if "pokemon" in strip_accents(title) or "pokemon tcg" in body:
                        if url not in found:
                            found.append(url)
                            newly.append((eid, title or "(untitled)"))
                            log.info("Kinokuniya discovery: NEW Pokemon event /events/%s — %r", eid, title)
                except Exception as exc:
                    log.debug("Kinokuniya discovery: %s failed: %s", eid, exc)
                await asyncio.sleep(random.uniform(0.8, 1.6))

        state["_kino_seen_events"]       = sorted(seen, key=lambda x: int(x))
        state["_kino_discovered_events"] = found

        if newly:
            lines = ["<b>🆕 KINOKUNIYA — New Pokémon event page(s) found!</b>",
                     "<i>A new drop page just went up — products may follow.</i>", ""]
            for eid, title in newly:
                lines.append(f'  🎴 <a href="https://uae.kinokuniya.com/events/{eid}">{title}</a>')
            await send_telegram("\n".join(lines), client)

    except Exception as exc:
        log.error("Kinokuniya discovery failed: %s", exc)

    return state


async def check_kinokuniya_event(state: dict, client: httpx.AsyncClient) -> dict:
    """Kinokuniya UAE — curated Pokémon drop/event page (e.g. /events/1243).

    These pages list a small hand-picked set of Pokemon TCG products for a
    drop. Products are <a href='/bw/{barcode}'> links with an adjacent AED
    price. We track them by barcode and alert on:
      • a NEW product appearing on the event page (the drop expanding / going live)
      • a PRICE change on an existing product (catches any discount)
    """
    log.info("Checking Kinokuniya event page...")

    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc)
        raise

    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))

        # Pinned event URL(s) + any Pokemon events auto-discovered from /events.
        # The pinned 1243 stays even after it drains, so a restock there is still
        # caught; discovery picks up the NEXT drop's brand-new event id.
        event_urls = list(KINOKUNIYA_EVENT_URLS)
        for u in (state.get("_kino_discovered_events") or []):
            if u not in event_urls:
                event_urls.append(u)

        event_name = "Kinokuniya Event"
        any_ok = False

        async with AsyncSession(impersonate="safari17_0") as cf:
            try:
                await cf.get("https://uae.kinokuniya.com/", timeout=15)
            except Exception:
                pass

            for ev_url in event_urls:
                resp = await cf.get(
                    ev_url,
                    headers={"Referer": "https://uae.kinokuniya.com/", "Accept-Language": "en-US,en;q=0.9"},
                    timeout=25,
                )
                if resp.status_code != 200:
                    log.warning("Kinokuniya event: HTTP %s for %s", resp.status_code, ev_url)
                    continue
                any_ok = True
                soup = BeautifulSoup(resp.text, "html.parser")
                t_el = soup.select_one("h2.eventDetTitle") or soup.select_one("title")
                this_name = t_el.get_text(strip=True) if t_el else "Kinokuniya Event"
                event_name = this_name
                before = len(current)
                _parse_kino_event(soup, current, this_name)
                log.info("Kinokuniya event %s (%r): +%d product(s)",
                         ev_url.rsplit("/", 1)[-1], this_name[:40], len(current) - before)
                await asyncio.sleep(random.uniform(0.5, 1.5))

        if not any_ok:
            log.warning("Kinokuniya event: no event page fetched successfully")
            return state

        # An event page that fetched fine but lists nothing is a VALID state —
        # the pinned Pitch Black event has sold through. Treat it as healthy
        # (so it doesn't fire a false FAILING alert) and keep state empty, so
        # that when a drop does land the products alert as new.
        if not current:
            log.info("Kinokuniya event: fetched OK, 0 products listed (event drained / not yet live)")
            mark_ok(state, "kinokuniya_event")
            state["kinokuniya_event"] = {}
            return state

        log.info("Kinokuniya event '%s': %d product(s)", event_name, len(current))

        mark_ok(state, "kinokuniya_event")

        prev      = state.get("kinokuniya_event", {})
        first_run = len(prev) == 0

        if first_run:
            lines = [f"<b>🎴 KINOKUNIYA EVENT — {event_name} ({len(current)} product{'s' if len(current)!=1 else ''})</b>"]
            for p in current.values():
                lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
            log.info("Kinokuniya event: baseline sent (%d products)", len(current))
        else:
            new_products = [p for bid, p in current.items() if bid not in prev]
            price_drops, price_changes = [], []
            for bid, p in current.items():
                if bid in prev and p["price"] != prev[bid].get("price") and p["price"] != "N/A" and prev[bid].get("price") not in (None, "N/A"):
                    (price_drops if _aed_val(p["price"]) < _aed_val(prev[bid]["price"]) else price_changes).append((prev[bid], p))

            if new_products:
                lines = [f"<b>🆕 KINOKUNIYA EVENT — {len(new_products)} New on '{event_name}'!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
            if price_drops:
                lines = [f"<b>💰 KINOKUNIYA EVENT — Price Drop!</b>"]
                for old, new in price_drops:
                    lines.append(f"  🔻 {new['title']}: <s>{old['price']}</s> → <b>{new['price']}</b>\n  {new['url']}")
                await send_telegram("\n".join(lines), client)
            if price_changes:
                lines = [f"<b>🔺 KINOKUNIYA EVENT — Price Changed</b>"]
                for old, new in price_changes:
                    lines.append(f"  {new['title']}: {old['price']} → {new['price']}\n  {new['url']}")
                await send_telegram("\n".join(lines), client)
            if not (new_products or price_drops or price_changes):
                log.info("Kinokuniya event: no changes")

        state["kinokuniya_event"] = current

    except Exception as exc:
        log.error("Kinokuniya event check failed: %s", exc)

    return state


def _aed_val(price: str) -> float:
    """Parse 'AED 279.00' → 279.0; returns inf on failure so it never counts as a drop."""
    m = re.search(r"[\d.,]+", price or "")
    try:
        return float(m.group(0).replace(",", "")) if m else float("inf")
    except Exception:
        return float("inf")


# ─── LORCANA WATCHERS (all retailers, armed for a drop) ───────────────────────
# Each retailer runs its own search for 'lorcana', filtered to titles containing
# 'lorcana' (kills Disney-toy / sleeve noise), tracked in a separate state key.
# Dormant until lorcana_active() (7am BST 2026-07-19), then armed: baseline once,
# then alert on NEW products (a drop appearing) + restocks. A store showing 0 now
# simply stays silent until real Lorcana shows up.

LORCANA_ACCESSORY_WORDS = ("sleeve", "binder", "folio", "toploader", "top loader",
                           "deck box", "playmat", "play mat", "card case")

def _is_lorcana_product(title: str) -> bool:
    tl = strip_accents(title)
    if "lorcana" not in tl:
        return False
    if any(w in tl for w in LORCANA_ACCESSORY_WORDS):
        return False
    return True


async def _lorcana_diff_and_alert(state: dict, client: httpx.AsyncClient,
                                  state_key: str, headline: str, current: dict) -> None:
    """Shared baseline + new/restock/OOS alerting for every Lorcana watcher.
    Handles the empty-but-armed case (0 products) without spamming failures."""
    started_key = f"_{state_key}_started"
    prev = state.get(state_key, {})

    if not state.get(started_key):
        if current:
            lines = [f"<b>{headline} — Monitoring Started ({len(current)} product{'s' if len(current)!=1 else ''})</b>"]
            for p in current.values():
                lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
            log.info("%s: baseline sent (%d products)", state_key, len(current))
        else:
            log.info("%s: armed — 0 Lorcana products yet", state_key)
        state[started_key] = True
    else:
        new_products = [p for k, p in current.items() if k not in prev]
        restocked    = [p for k, p in current.items() if k in prev and p.get("available") and not prev[k].get("available")]
        went_oos     = [p for k, p in current.items() if k in prev and not p.get("available") and prev[k].get("available")]

        if new_products:
            lines = [f"<b>🆕 {headline} — {len(new_products)} New Lorcana Product(s)!</b>"]
            for p in new_products:
                lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
        if restocked:
            lines = [f"<b>🟢 {headline} — Back In Stock!</b>"]
            for p in restocked:
                lines.append(fmt_product(p, "✅"))
            await send_telegram("\n".join(lines), client)
        if went_oos:
            lines = [f"<b>🔴 {headline} — Out of Stock</b>"]
            for p in went_oos:
                lines.append(fmt_product(p, "❌"))
            await send_telegram("\n".join(lines), client)
        await alert_price_changes(state_key, headline, prev, current, client)
        if not (new_products or restocked or went_oos):
            log.info("%s: no changes (%d products)", state_key, len(current))

    state[state_key] = current


async def check_kinokuniya_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    """Lorcana on kinokuniya.ae (search 'lorcana'; availability from the card)."""
    if not lorcana_active():
        return state
    log.info("Checking Kinokuniya (Lorcana)...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc); raise
    # Old-site state (barcodes from /bw/ links, emptied while the old site
    # redirected) must not make every new-site product look "new": re-baseline once.
    if not state.get("_kino_ae_lorcana_migrated"):
        state.pop("_kinokuniya_lorcana_started", None)
        state["kinokuniya_lorcana"] = {}
        state["_kino_ae_lorcana_migrated"] = True
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        ok = False
        async with AsyncSession(impersonate=_shopify_impersonate()) as cf:
            for pg in range(1, 6):
                r = await cf.get(f"{KINO_BASE}/search?q=lorcana&type=product&page={pg}", headers=KINO_HDR, timeout=30)
                if r.status_code != 200 or "kinokuniya.ae" not in str(r.url):
                    log.warning("Kinokuniya Lorcana: HTTP %s", r.status_code)
                    break
                ok = True
                cs = _kino_parse_cards(r.text)
                if not cs:
                    break
                for h, t, avail in cs:
                    if _is_lorcana_product(t):
                        current[h] = {"title": t, "url": f"{KINO_BASE}/products/{h}", "price": "N/A", "available": avail}
                await asyncio.sleep(random.uniform(0.8, 1.6))
        if not ok:
            return state
        await _lorcana_diff_and_alert(state, client, "kinokuniya_lorcana", "🃏 KINOKUNIYA (LORCANA)", current)
    except Exception as exc:
        log.error("Kinokuniya Lorcana check failed: %s", exc)
    return state


async def check_virgin_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    if not lorcana_active():
        return state
    log.info("Checking Virgin (Lorcana)...")
    try:
        from curl_cffi.requests import AsyncSession
    except ImportError as exc:
        log.error("curl_cffi not available: %s", exc); raise
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        async with AsyncSession(impersonate="chrome") as cf:
            try:
                await cf.get("https://www.virginmegastore.ae/en/", timeout=15)
            except Exception:
                pass
            resp = await cf.get(URLS["virgin_lorcana_search"],
                                headers={"Referer": "https://www.virginmegastore.ae/en/"}, timeout=25)
        if resp.status_code != 200:
            log.warning("Virgin Lorcana: HTTP %s", resp.status_code); return state
        soup = BeautifulSoup(resp.text, "html.parser")
        for item in soup.select(".product-item"):
            ne = item.select_one("a.product-list__name")
            if not ne:
                continue
            title = ne.get_text(strip=True)
            if not _is_lorcana_product(title):
                continue
            href = ne.get("href", "")
            url  = href if href.startswith("http") else f"https://www.virginmegastore.ae{href}"
            cur  = item.select_one(".price__currency")
            num  = item.select_one(".gtm-price-number")
            price = f"{cur.get_text(strip=True)} {num.get_text(strip=True)}" if cur and num else "N/A"
            oos  = item.select_one("[class*='out-of-stock'], [class*='sold-out'], [class*='unavailable']")
            current[product_key(title)] = {"title": title, "url": url, "price": price, "available": not oos}
        await _lorcana_diff_and_alert(state, client, "virgin_lorcana", "🃏 VIRGIN (LORCANA)", current)
    except Exception as exc:
        log.error("Virgin Lorcana check failed: %s", exc)
    return state


async def check_magrudy_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    if not lorcana_active():
        return state
    log.info("Checking Magrudy (Lorcana)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        resp = await client.post(
            "https://www.magrudy.com/api/search/do-search",
            json={"q": "lorcana", "stype": "item", "pagenum": 1, "pagesize": 80, "appliedFilters": {}, "sortOption": ""},
            headers={"User-Agent": random.choice(USER_AGENTS), "Content-Type": "application/json",
                     "Accept": "application/json", "Referer": "https://www.magrudy.com/search?q=lorcana",
                     "Origin": "https://www.magrudy.com"},
            timeout=25,
        )
        if resp.status_code != 200:
            log.warning("Magrudy Lorcana: HTTP %s", resp.status_code); return state
        for item in resp.json().get("data", []):
            title = (item.get("title", "") or "").strip()
            if not _is_lorcana_product(title):
                continue
            isbn = item.get("isbn", "")
            pv   = item.get("unitPriceInclVAT", 0)
            price = f"AED {pv:.0f}" if pv else "N/A"
            url   = f"https://www.magrudy.com/product/{isbn}" if isbn else "https://www.magrudy.com/search?q=lorcana"
            current[product_key(title)] = {"title": title, "url": url, "price": price, "available": True}
        await _lorcana_diff_and_alert(state, client, "magrudy_lorcana", "🃏 MAGRUDY (LORCANA)", current)
    except Exception as exc:
        log.error("Magrudy Lorcana check failed: %s", exc)
    return state


async def check_legends_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    if not lorcana_active():
        return state
    log.info("Checking Legends (Lorcana)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        offset = 0
        while True:
            api = (f"https://app.ecwid.com/api/v3/{ECWID_STORE_ID}/products"
                   f"?keyword=lorcana&enabled=true&limit=100&offset={offset}&lang=en")
            resp = await client.get(api, headers={"Authorization": f"Bearer {ECWID_TOKEN}",
                                                  "Accept": "application/json",
                                                  "User-Agent": random.choice(USER_AGENTS)}, timeout=25)
            if resp.status_code != 200:
                log.warning("Legends Lorcana: HTTP %s", resp.status_code)
                if offset == 0:
                    return state
                break
            data  = resp.json()
            items = data.get("items", [])
            total = data.get("total", 0)
            for it in items:
                name = it.get("name", "")
                if not _is_lorcana_product(name):
                    continue
                current[product_key(name)] = {
                    "title": name, "url": it.get("url", ""),
                    "price": it.get("defaultDisplayedPriceFormatted", "N/A"),
                    "available": bool(it.get("inStock", False)),
                }
            offset += len(items)
            if not items or offset >= total:
                break
        await _lorcana_diff_and_alert(state, client, "legends_lorcana", "🃏 LEGENDS (LORCANA)", current)
    except Exception as exc:
        log.error("Legends Lorcana check failed: %s", exc)
    return state


async def check_shopify_suggest_lorcana(state: dict, client: httpx.AsyncClient, *,
                                        domain: str, state_key: str, headline: str) -> dict:
    """Generic Shopify search-suggest Lorcana watcher (Little Things, Otakume)."""
    if not lorcana_active():
        return state
    log.info("Checking %s (Lorcana)...", state_key)
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        url = f"https://{domain}/search/suggest.json?q=lorcana&resources[type]=product&resources[limit]=10"
        resp = await _shopify_get(url, referer=f"https://{domain}/", timeout=20)
        if resp.status_code != 200:
            log.warning("%s Lorcana: HTTP %s", state_key, resp.status_code); return state
        prods = (json.loads(resp.content).get("resources", {}).get("results", {}).get("products", []))
        for p in prods:
            title  = p.get("title", "")
            handle = p.get("handle", "")
            if not handle or not _is_lorcana_product(title):
                continue
            current[handle] = {
                "title": title, "url": f"https://{domain}/products/{handle}",
                "price": f"AED {p.get('price', '0')}", "available": bool(p.get("available")),
            }
        await _lorcana_diff_and_alert(state, client, state_key, headline, current)
    except Exception as exc:
        log.error("%s Lorcana check failed: %s", state_key, exc)
    return state


async def check_little_things_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    return await check_shopify_suggest_lorcana(
        state, client, domain="littlethingsme.com",
        state_key="little_things_lorcana", headline="🃏 LITTLE THINGS (LORCANA)")


async def check_otakume_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    return await check_shopify_suggest_lorcana(
        state, client, domain="otakume.com",
        state_key="otakume_lorcana", headline="🃏 OTAKUME (LORCANA)")


async def check_colorland_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    if not lorcana_active():
        return state
    log.info("Checking Colorland (Lorcana)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        for page in range(1, 4):
            url = URLS["colorland_lorcana"] if page == 1 else f"{URLS['colorland_lorcana']}&page={page}"
            resp = await client.get(url, headers=get_headers("https://colorlandtoys.com/"), timeout=25)
            if resp.status_code != 200:
                log.warning("Colorland Lorcana: HTTP %s on page %d", resp.status_code, page)
                break
            items = _colorland_parse_cards(resp.text)
            if not items:
                break
            for it in items:
                if not _is_lorcana_product(it["title"]):
                    continue
                h = it["url"].rsplit("/products/", 1)[-1]
                current[h] = it
            await asyncio.sleep(random.uniform(1, 2))
        await _lorcana_diff_and_alert(state, client, "colorland_lorcana", "🃏 COLORLAND (LORCANA)", current)
    except Exception as exc:
        log.error("Colorland Lorcana check failed: %s", exc)
    return state


async def check_toycorner_lorcana(state: dict, client: httpx.AsyncClient) -> dict:
    if not lorcana_active():
        return state
    log.info("Checking Toy Corner (Lorcana)...")
    current: dict[str, dict] = {}
    try:
        await asyncio.sleep(random.uniform(1, 3))
        resp = await client.get(URLS["toycorner_lorcana"], headers=get_headers("https://toycorner.ae/"),
                                timeout=25, follow_redirects=True)
        if resp.status_code != 200:
            log.warning("Toy Corner Lorcana: HTTP %s", resp.status_code); return state
        soup = BeautifulSoup(resp.text, "html.parser")
        for item in soup.find_all(attrs={"class": lambda c: c and "type-product" in c}):
            classes = " ".join(item.get("class", []))
            m = re.search(r"post-(\d+)", classes)
            if not m:
                continue
            pid = m.group(1)
            te = item.select_one(".product-title") or item.select_one("h2") or item.select_one("h3")
            title = te.get_text(strip=True) if te else ""
            if not title:
                img = item.find("img")
                title = (img.get("alt") if img else "") or ""
            if not _is_lorcana_product(title):
                continue
            available = ("instock" in classes) and ("outofstock" not in classes)
            a = item.find("a", href=re.compile(r"/product/"))
            url = a["href"] if a else f"https://toycorner.ae/?p={pid}"
            pe = item.select_one(".price")
            price = "N/A"
            if pe:
                tg = pe.find("ins") or pe
                ae = tg.select_one(".woocommerce-Price-amount bdi") or tg.select_one(".woocommerce-Price-amount")
                if ae:
                    price = f"AED {ae.get_text(strip=True)}"
            current[pid] = {"title": title, "url": url, "price": price, "available": available}
        await _lorcana_diff_and_alert(state, client, "toycorner_lorcana", "🃏 TOY CORNER (LORCANA)", current)
    except Exception as exc:
        log.error("Toy Corner Lorcana check failed: %s", exc)
    return state


# Dispatch table — (state_key, checker, status-board label). Driven in monitor_loop.
LORCANA_CHECKS = [
    ("kinokuniya_lorcana",    check_kinokuniya_lorcana,    "🃏 Kino (Lorcana)"),
    ("virgin_lorcana",        check_virgin_lorcana,        "🃏 Virgin (Lorcana)"),
    ("magrudy_lorcana",       check_magrudy_lorcana,       "🃏 Magrudy (Lorcana)"),
    ("legends_lorcana",       check_legends_lorcana,       "🃏 Legends (Lorcana)"),
    ("little_things_lorcana", check_little_things_lorcana, "🃏 LittleThings (Lorcana)"),
    ("otakume_lorcana",       check_otakume_lorcana,       "🃏 Otakume (Lorcana)"),
    ("colorland_lorcana",     check_colorland_lorcana,     "🃏 Colorland (Lorcana)"),
    ("toycorner_lorcana",     check_toycorner_lorcana,     "🃏 ToyCorner (Lorcana)"),
]


# ─── ELC TOYS ─────────────────────────────────────────────────────────────────

# ELC's catalogue is mostly plushes/figures, so search hits must look like TCG.
ELC_TCG_HINTS = ("tcg", "booster", "elite trainer", "etb", "blister", "deck",
                 "tin", "collection box", "premium collection", "trading card")


async def check_elctoys(state: dict, client: httpx.AsyncClient) -> dict:
    """ELC Toys — Shopify store, same server-rendered data-json-product markup
    as Colorland. Searches the plain + accented 'POKEMON TCG' terms and merges
    by handle. Captures variant IDs so alerts carry a tap-to-checkout cart
    permalink (https://elctoys.com/cart/{variant_id}:1)."""
    log.info("Checking ELC Toys...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))
        bases = [URLS["elctoys"], URLS.get("elctoys_accented")]
        bases = [b for b in bases if b]
        partial = False
        items_read = 0

        for base in bases:
            page_num = 1
            while page_num <= 8:  # safety cap
                url = base if page_num == 1 else f"{base}&page={page_num}"
                resp = await _shopify_get(url, referer="https://elctoys.com/", timeout=25, label="ELC Toys")
                if resp.status_code == 429:
                    log.warning("ELC Toys: rate limited on page %d — waiting 30s", page_num)
                    await asyncio.sleep(30)
                    resp = await _shopify_get(url, referer="https://elctoys.com/", timeout=25, label="ELC Toys")
                if resp.status_code != 200:
                    # A 403/5xx on page 2+ shouldn't throw away page 1's good data —
                    # keep what we have so far and mark the pass partial.
                    log.warning("ELC Toys: HTTP %s on page %d — keeping %d product(s) so far",
                                resp.status_code, page_num, len(current))
                    partial = True
                    break

                soup = BeautifulSoup(resp.text, "html.parser")

                # ELC re-themed in Sept 2026: data-json-product is gone,
                # replaced by <li.search-page__product><article.product-card>.
                # Try the new markup first, fall back to the old one.
                # NB: select only the OUTER container — 'li..., article...' would
                # match both the li and its nested article and double-count.
                items = soup.select("li.search-page__product")
                if not items:
                    items = soup.select("article.product-card")
                new_theme = bool(items)
                if not items:
                    items = soup.select("div.product-item[data-json-product]")
                log.info("ELC Toys: page %d — %d items (%s theme)",
                         page_num, len(items), "new" if new_theme else "legacy")
                if not items:
                    break
                items_read += len(items)

                for item in items:
                    if new_theme:
                        a = item.select_one("h3.product-card__title a") or item.select_one("a.product-card__media")
                        href = (a.get("href", "") if a else "").split("?")[0]
                        handle = href.rsplit("/products/", 1)[-1].strip("/") if "/products/" in href else ""
                        title = a.get_text(" ", strip=True) if a else ""
                        if not title:
                            w = item.select_one("[data-product-title]")
                            title = w.get("data-product-title", "") if w else ""
                        amt = item.select_one(".money-display__amount")
                        price = f"AED {amt.get_text(strip=True)}" if amt else "N/A"
                        vi = item.select_one("input[name='id']")
                        variant_id = vi.get("value") if vi else None
                        blob = item.get_text(" ", strip=True).lower()
                        available = bool(variant_id) and "sold out" not in blob and "unavailable" not in blob
                    else:
                        try:
                            data = json.loads(item["data-json-product"])
                        except Exception:
                            continue
                        handle = data.get("handle", "")
                        title_el = item.select_one("a.card-title span.text") or item.select_one("a.card-title")
                        title = title_el.get_text(strip=True) if title_el else handle.replace("-", " ").title()
                        variants   = data.get("variants") or [{}]
                        v          = variants[0]
                        available  = any(var.get("available") for var in variants)
                        avail_var  = next((var for var in variants if var.get("available")), v)
                        variant_id = avail_var.get("id") or v.get("id")
                        pr = v.get("price", 0)
                        try:
                            price = f"AED {int(pr) / 100:.2f}" if pr else "N/A"
                        except Exception:
                            price = "N/A"

                    if not handle or not title or len(title) < 3:
                        continue
                    if not is_pokemon_title(title):
                        continue
                    if not any(h in strip_accents(title) for h in ELC_TCG_HINTS):
                        continue

                    current[handle] = {
                        "title": title,
                        "url": f"https://elctoys.com/products/{handle}",
                        "price": price,
                        "available": available,
                        "variant_id": variant_id,
                    }

                if len(items) < (24 if new_theme else 15):
                    break  # last page
                page_num += 1
                await asyncio.sleep(random.uniform(2, 4))

            await asyncio.sleep(random.uniform(1, 2))

        if not current:
            log.warning("ELC Toys: no Pokemon TCG products parsed")
            if items_read and not partial:
                mark_ok(state, "elctoys")       # every page read, the store just lists no cards
            return state

        log.info("ELC Toys: %d Pokemon TCG product(s)", len(current))

        mark_ok(state, "elctoys")

        prev      = state.get("elctoys", {})
        first_run = len(prev) == 0
        # A partial first scrape would baseline on a fraction of the catalogue
        # and re-announce the rest as "new" on the next clean pass.
        if first_run and partial:
            log.warning("ELC Toys: partial scrape on first run — deferring baseline")
            return state

        def _cart_line(p: dict) -> str:
            if p.get("available") and p.get("variant_id"):
                return f'\n  <a href="https://elctoys.com/cart/{p["variant_id"]}:1">🛒 Tap to checkout</a>'
            return ""

        if first_run:
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]
            lines = [f"<b>🧸 ELC TOYS — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock:
                    lines.append(fmt_product(p) + _cart_line(p))
            if out_stock:
                lines.append("\n❌ <b>Out of Stock:</b>")
                for p in out_stock:
                    lines.append(fmt_product(p))
            await send_telegram("\n".join(lines), client)
            log.info("ELC Toys: baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] != prev[pid].get("available"):
                    (restocked if prod["available"] else went_oos).append(prod)

            if new_products:
                new_products.sort(key=lambda v: not v["available"])      # buyable ones first
                live = sum(1 for v in new_products if v["available"])
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(new_products) else ""
                lines = [f"<b>{tag}🆕 ELC TOYS — {len(new_products)} New Product(s), {live} IN STOCK!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p) + _cart_line(p))
                await send_telegram("\n".join(lines), client)
                log_events("elctoys", "new", new_products)
            if restocked:
                tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(restocked) else ""
                lines = [f"<b>{tag}🟢 ELC TOYS — {len(restocked)} Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅") + _cart_line(p))
                await send_telegram("\n".join(lines), client)
                log_events("elctoys", "restock", restocked)
            if went_oos:
                lines = ["<b>🔴 ELC TOYS — Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
                log_events("elctoys", "oos", went_oos)
            await alert_price_changes("elctoys", "🧸 ELC TOYS", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("ELC Toys: no changes")

        if partial:
            # A page 403'd, so "missing" products may just be on the unread page.
            # Merge in place instead of aging them out (which would false-remove).
            merged = dict(state.get("elctoys") or {})
            merged.update(current)
            state["elctoys"] = merged
        else:
            merged, removed = _age_missing(state.get("elctoys") or {}, current)
            if removed:
                lines = [f"<b>🔴 ELC TOYS — {len(removed)} No Longer Listed</b>",
                         "<i>Removed from the site while in stock. Links to them are dead; you'll be alerted if they return in stock.</i>"]
                for p in removed:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
                log.info("ELC Toys: %d product(s) no longer listed", len(removed))
            state["elctoys"] = merged

    except Exception as exc:
        log.error("ELC Toys check failed: %s", exc)

    return state


# ─── MAGRUDY ──────────────────────────────────────────────────────────────────

async def check_magrudy(state: dict, client: httpx.AsyncClient) -> dict:
    """Magrudy — Next.js store with internal POST search API.
    No browser needed; uses /api/search/do-search directly."""
    log.info("Checking Magrudy...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))

        resp = await client.post(
            "https://www.magrudy.com/api/search/do-search",
            json={
                "q":              "tcg",
                "stype":          "item",
                "pagenum":        1,
                "pagesize":       80,
                "appliedFilters": {},
                "sortOption":     "",
            },
            headers={
                "User-Agent":   random.choice(USER_AGENTS),
                "Content-Type": "application/json",
                "Accept":       "application/json",
                "Referer":      "https://www.magrudy.com/search?q=tcg",
                "Origin":       "https://www.magrudy.com",
            },
            timeout=25,
        )

        if resp.status_code != 200:
            log.warning("Magrudy: API returned HTTP %s", resp.status_code)
            return state

        data  = resp.json()
        items = data.get("data", [])
        log.info("Magrudy: %d products returned", len(items))

        for item in items:
            title = item.get("title", "").strip()
            if not title or len(title) < 3:
                continue
            if title_excluded(title):
                continue
            isbn      = item.get("isbn", "")
            price_val = item.get("unitPriceInclVAT", 0)
            price     = f"AED {price_val:.0f}" if price_val else "N/A"
            prod_url  = f"https://www.magrudy.com/product/{isbn}" if isbn else URLS["magrudy"]
            key = product_key(title)
            current[key] = {"title": title, "url": prod_url, "price": price, "available": True}

        if current:
            mark_ok(state, "magrudy")
        if not current:
            # Same as Legends: never wipe the baseline on a transient empty
            # response, or the next clean pass re-alerts the whole catalogue.
            log.warning("Magrudy: no products returned by API — keeping previous state")
            return state

        prev      = state.get("magrudy", {})
        first_run = len(prev) == 0

        if first_run:
            lines = [f"<b>📚 MAGRUDY — Monitoring Started ({len(current)} products)</b>"]
            lines.append("\n✅ <b>In Stock:</b>")
            for p in list(current.values())[:20]:
                lines.append(fmt_product(p))
            if len(current) > 20:
                lines.append(f"  ...and {len(current) - 20} more")
            await send_telegram("\n".join(lines), client)
            log.info("Magrudy: baseline sent (%d products)", len(current))
        else:
            new_products = [prod for pid, prod in current.items() if pid not in prev]
            went_oos     = [prev[pid] for pid in prev if pid not in current]

            if new_products:
                lines = [f"<b>🆕 MAGRUDY — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
            if went_oos:
                lines = ["<b>🔴 MAGRUDY — No Longer Listed</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
            if not (new_products or went_oos):
                log.info("Magrudy: no changes")

        state["magrudy"] = current

    except Exception as exc:
        log.error("Magrudy check failed: %s", exc)

    return state


# ─── ZGAMES ──────────────────────────────────────────────────────────────────

async def check_zgames(state: dict, client: httpx.AsyncClient, context: BrowserContext) -> dict:
    log.info("Checking ZGames...")
    current: dict[str, dict] = {}

    try:
        # Search both plain and accented spellings; merge by product key.
        zgames_urls = [URLS["zgames"], URLS.get("zgames_accented")]
        zgames_urls = [u for u in zgames_urls if u]

        for zu in zgames_urls:
            page = await context.new_page()
            try:
                await page.goto(
                    zu,
                    wait_until="domcontentloaded",
                    timeout=35_000,
                )
                await page.wait_for_timeout(3000)
                html = await page.content()
            finally:
                await page.close()

            soup = BeautifulSoup(html, "html.parser")

            for item in soup.select("li.product-item"):
                title_el = item.select_one("a.product-item-link")
                if not title_el:
                    continue
                title = title_el.get_text(strip=True)
                if not title or len(title) < 3:
                    continue
                if title_excluded(title):
                    continue

                href = title_el.get("href", "")
                url = href if href.startswith("http") else f"https://zgames.ae{href}"

                price_el = item.select_one(".price")
                price = price_el.get_text(strip=True) if price_el else "N/A"

                stock_el = item.select_one(".stock")
                stock_text = stock_el.get_text(strip=True).lower() if stock_el else ""
                available = "out of stock" not in stock_text

                key = product_key(title)
                current[key] = {"title": title, "url": url, "price": price, "available": available}

        if not current:
            log.warning("ZGames: no products found — selectors may have changed")
            return state

        log.info("ZGames: %d products found", len(current))

        mark_ok(state, "zgames")

        prev      = state.get("zgames", {})
        first_run = len(prev) == 0

        if first_run:
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]
            lines = [f"<b>🎮 ZGAMES — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
                if len(in_stock) > 20:
                    lines.append(f"  ...and {len(in_stock) - 20} more in stock")
            if out_stock:
                lines.append(f"\n❌ <b>Out of Stock:</b> {len(out_stock)} product(s)")
            await send_telegram("\n".join(lines), client)
            log.info("ZGames: baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] and not prev[pid]["available"]:
                    restocked.append(prod)
                elif not prod["available"] and prev[pid]["available"]:
                    went_oos.append(prod)

            if new_products:
                lines = [f"<b>🆕 ZGAMES — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
            if restocked:
                lines = [f"<b>🔥 ZGAMES — {len(restocked)} Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
            if went_oos:
                lines = [f"<b>🔴 ZGAMES — {len(went_oos)} Now Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
            await alert_price_changes("zgames", "🎮 ZGAMES", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("ZGames: no changes")

        state["zgames"] = current

    except Exception as exc:
        log.error("ZGames check failed: %s", exc)

    return state


# ─── GEEKAY ──────────────────────────────────────────────────────────────────

GEEKAY_PROFILE = Path.home() / ".geekay_chrome_profile"

async def check_geekay(state: dict, client: httpx.AsyncClient) -> dict:
    """Geekay — Magento store, Cloudflare-protected. Uses real Chrome with persistent
    profile so Cloudflare clearance cookies survive between runs."""
    log.info("Checking Geekay...")
    current: dict[str, dict] = {}

    try:
        async with async_playwright() as pw:
            # Use persistent context so CF cookies are reused across runs
            ctx = await pw.chromium.launch_persistent_context(
                user_data_dir=str(GEEKAY_PROFILE),
                headless=False,
                executable_path=CHROME_PATH,
                args=["--no-sandbox", "--disable-blink-features=AutomationControlled",
                      "--window-size=1280,800", "--window-position=9999,9999"],
                viewport={"width": 1280, "height": 800},
                locale="en-GB",
            )
            page = await ctx.new_page()
            try:
                await page.goto(URLS["geekay"], wait_until="domcontentloaded", timeout=35_000)
                await page.wait_for_timeout(10000)
                html = await page.content()
                title = await page.title()
                log.info("Geekay page title: %s  length: %d", title, len(html))
            finally:
                await page.close()
                await ctx.close()

        soup = BeautifulSoup(html, "html.parser")

        for item in soup.select("li.product-item"):
            title_el = item.select_one("a.product-item-link") or item.select_one(".product-item-name a")
            if not title_el:
                continue
            title = title_el.get_text(strip=True)
            if not title or len(title) < 3:
                continue
            if title_excluded(title):
                continue

            href = title_el.get("href", "")
            url = href if href.startswith("http") else f"https://www.geekay.com{href}"

            price_el = item.select_one(".price")
            price = price_el.get_text(strip=True) if price_el else "N/A"

            stock_el = item.select_one(".stock")
            stock_text = stock_el.get_text(strip=True).lower() if stock_el else ""
            available = "out of stock" not in stock_text

            key = product_key(title)
            current[key] = {"title": title, "url": url, "price": price, "available": available}

        if not current:
            log.warning("Geekay: no products found — selectors may have changed")
            return state

        log.info("Geekay: %d products found", len(current))

        prev      = state.get("geekay", {})
        first_run = len(prev) == 0

        if first_run:
            in_stock  = [v for v in current.values() if v["available"]]
            out_stock = [v for v in current.values() if not v["available"]]
            lines = [f"<b>🛒 GEEKAY — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append("\n✅ <b>In Stock:</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
                if len(in_stock) > 20:
                    lines.append(f"  ...and {len(in_stock) - 20} more in stock")
            if out_stock:
                lines.append(f"\n❌ <b>Out of Stock:</b> {len(out_stock)} product(s)")
            await send_telegram("\n".join(lines), client)
            log.info("Geekay: baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if pid not in prev:
                    new_products.append(prod)
                elif prod["available"] and not prev[pid]["available"]:
                    restocked.append(prod)
                elif not prod["available"] and prev[pid]["available"]:
                    went_oos.append(prod)

            if new_products:
                lines = [f"<b>🆕 GEEKAY — {len(new_products)} New Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
            if restocked:
                lines = [f"<b>🔥 GEEKAY — {len(restocked)} Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
            if went_oos:
                lines = [f"<b>🔴 GEEKAY — {len(went_oos)} Now Out of Stock</b>"]
                for p in went_oos:
                    lines.append(fmt_product(p, "❌"))
                await send_telegram("\n".join(lines), client)
            await alert_price_changes("geekay", "🛒 GEEKAY", prev, current, client)
            if not (new_products or restocked or went_oos):
                log.info("Geekay: no changes")

        state["geekay"] = current

    except Exception as exc:
        log.error("Geekay check failed: %s", exc)

    return state


# ─── CRUNCH ARCADE (WooCommerce Store API) ────────────────────────────────────
# cruncharcade.com is a WooCommerce UAE store (AED). Its WooCommerce Blocks REST
# API (/wp-json/wc/store/v1/products) is open (no auth) and returns JSON with
# name / permalink / prices (minor units) / is_in_stock. We browse the store's
# own "Pokemon" category (id 121) as the authoritative source and supplement
# with keyword searches for products filed elsewhere.

CRUNCH_BASE     = "https://cruncharcade.com"
CRUNCH_API      = f"{CRUNCH_BASE}/wp-json/wc/store/v1/products"
CRUNCH_CATEGORY = 121                       # the store's "Pokemon" category
CRUNCH_SEARCH_TERMS = ("pokemon", "pokémon", "mega evolution", "30th celebration")


def _crunch_from_product(p: dict) -> dict:
    prices = p.get("prices") or {}
    pr = prices.get("price")
    price = "N/A"
    if pr:
        try:
            minor = int(prices.get("currency_minor_unit", 2))
            price = f"AED {float(pr) / (10 ** minor):.2f}"
        except Exception:
            price = "N/A"
    return {
        "title":      p.get("name") or "",
        "url":        p.get("permalink") or f"{CRUNCH_BASE}/product/{p.get('slug')}",
        "price":      price,
        "available":  bool(p.get("is_in_stock")),
        "variant_id": None,                 # WooCommerce: no Shopify-style cart permalink
    }


CRUNCH_LIST = f"{CRUNCH_BASE}/product-category/trading-card-games/pokemon/"
CRUNCH_MAX_PAGES = 25
_CRUNCH_CARD_RE = re.compile(
    r'<div class="([^"]*\btype-product\b[^"]*)"[^>]*>(.*?)(?=<div class="[^"]*\btype-product\b|'
    r'<nav class="woocommerce-pagination|$)', re.S)


def _crunch_cards(page_html: str) -> list[dict]:
    import html as _html
    out = []
    for cls, body in _CRUNCH_CARD_RE.findall(page_html):
        link = re.search(r'href="(https://cruncharcade\.com/product/[^"#?]+)"', body)
        name = re.search(r'class="[^"]*(?:woocommerce-loop-product__title|product-title)[^"]*"[^>]*>'
                         r'(?:\s*<a[^>]*>)?\s*([^<]+)', body)
        if not link or not name:
            continue
        amounts = re.findall(r'amount"><bdi>\s*([\d,]+(?:\.\d+)?)', body)
        price = f"AED {amounts[-1].replace(',', '').removesuffix('.00')}" if amounts else "N/A"
        out.append({"title": _html.unescape(name.group(1)).strip(), "url": link.group(1),
                    "price": price,
                    "available": "outofstock" not in cls and ("instock" in cls or "onbackorder" in cls)})
    return out


async def check_cruncharcade(state: dict, client: httpx.AsyncClient) -> dict:
    """Crunch Arcade (WooCommerce). Since ~2 Dec 2026 its Store API answers
    401 "REST API restricted to authenticated users" to everyone, so this
    reads the public Pokemon TCG category pages (12 products a page, newest
    first, in/out-of-stock marked on each product card)."""
    log.info("Checking Crunch Arcade...")
    try:
        await asyncio.sleep(random.uniform(1, 3))
        found: dict[str, dict] = {}
        failed = False
        last_page = 1
        page = 1
        while page <= min(last_page, CRUNCH_MAX_PAGES):
            url = CRUNCH_LIST if page == 1 else f"{CRUNCH_LIST}page/{page}/"
            try:
                r = await client.get(url, headers=get_headers(f"{CRUNCH_BASE}/"), timeout=30)
            except Exception as exc:
                log.warning("Crunch Arcade: %s on page %d", type(exc).__name__, page)
                failed = True
                break
            if r.status_code != 200:
                log.warning("Crunch Arcade: HTTP %s on page %d", r.status_code, page)
                failed = True
                break
            cards = _crunch_cards(r.text)
            if page == 1:
                nums = [int(n) for n in re.findall(r'/product-category/trading-card-games/pokemon/page/(\d+)/', r.text)]
                last_page = max(nums) if nums else 1
            if not cards:
                if page == 1:
                    failed = True
                break
            for c in cards:
                if not title_excluded(c["title"]):
                    found[c["url"]] = c
            page += 1
            await asyncio.sleep(random.uniform(1.0, 2.0))
        if not found:
            log.warning("Crunch Arcade: no Pokemon products found")
            return state
        mark_ok(state, "cruncharcade")
        log.info("Crunch Arcade: %d Pokemon products over %d page(s), %d in stock%s", len(found), page - 1,
                 sum(1 for v in found.values() if v["available"]), " (partial)" if failed else "")
        prev = state.get("cruncharcade") or {}
        if prev and all(str(k).isdigit() for k in prev):
            # State from the old API checker is keyed by product id: rebase silently.
            state["cruncharcade"] = found
            log.info("Crunch Arcade: moved to page reading — baselined %d products silently", len(found))
            return state
        await _store_alerts(state, client, "cruncharcade", "🎮 CRUNCH ARCADE", prev, found, failed)
    except Exception as exc:
        log.error("Crunch Arcade check failed: %s", exc)
    return state


# ─── SAUDI TCG STORES — shared alert rule ────────────────────────────────────
# Added 15 Nov 2026 at Gurps' request. Same rule as every other store: alert
# only on stock you can buy (a new product already in stock, or a known one
# coming back). New out-of-stock listings are remembered silently. A pass that
# lost a request keeps everything it did not see; a full pass needs a product to
# be missing twice before it counts as gone (_age_missing).

STORE_RESTOCK_MIN_OOS = 2          # sold-out passes in a row before a return counts as a restock
STORE_ALERT_COOLDOWN  = 3 * 3600   # one new/restock alert per product per 3 h


async def _store_alerts(state: dict, client, key: str, headline: str,
                        prev: dict, current: dict, partial: bool) -> None:
    if not prev and not current:
        return                                  # nothing listed yet: arm on first product
    if not prev:
        in_stock = [v for v in current.values() if v.get("available")]
        lines = [f"<b>{headline} — Monitoring Started ({len(current)} products)</b>"]
        if in_stock:
            lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
            lines += [fmt_product(v) for v in in_stock[:25]]
            if len(in_stock) > 25:
                lines.append(f"  … and {len(in_stock) - 25} more")
        oos = len(current) - len(in_stock)
        if oos:
            lines.append(f"\n❌ Out of stock: {oos}")
        await send_telegram("\n".join(lines), client)
        log.info("%s: baseline sent (%d products)", key, len(current))
    else:
        # Low-stock items flip to sold out for one pass while a buyer sits at
        # checkout, then return (Wadi, 25 Nov 2026: 98 "Back In Stock" in 48 h).
        # A restock counts only after >= STORE_RESTOCK_MIN_OOS sold-out passes in a
        # row, and each product alerts at most once per STORE_ALERT_COOLDOWN.
        now = time.time()
        for k, v in current.items():
            p = prev.get(k) or {}
            # entries saved before this rule existed have no _oos: a sold-out one counts as long gone
            p_oos = int(p.get("_oos", 0 if p.get("available", True) else STORE_RESTOCK_MIN_OOS) or 0)
            v["_oos"] = 0 if v.get("available") else p_oos + 1
            v["_alerted"] = p.get("_alerted", 0)
        new_in, restocked, new_oos = [], [], 0
        for k, v in current.items():
            p = prev.get(k)
            if p is None:
                if v.get("available"):
                    new_in.append(v)
                    v["_alerted"] = now
                else:
                    new_oos += 1
            elif v.get("available") and not p.get("available"):
                long_gone = (int(p.get("_oos", STORE_RESTOCK_MIN_OOS) or 0) >= STORE_RESTOCK_MIN_OOS
                             or not p.get("listed", True))
                cooled = now - float(p.get("_alerted") or 0) >= STORE_ALERT_COOLDOWN
                if long_gone and cooled:
                    restocked.append(v)
                    v["_alerted"] = now
                else:
                    log.info("%s: %s back after a brief blip (not alerting)", key, v.get("title", "")[:60])
        if new_oos:
            log.info("%s: %d new listing(s) out of stock (not alerting)", key, new_oos)
        for group, head, icon in ((new_in, "New In-Stock Product(s)!", ""), (restocked, "Back In Stock!", "✅")):
            if not group:
                continue
            tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(group) else ""
            etb = "🚨 " if any(_is_etb_title(g.get("title", "")) for g in group) else ""
            lines = [f"<b>{tag}{etb}{headline} — {len(group)} {head}</b>"]
            lines += [fmt_product(g, icon) for g in group]
            await send_telegram("\n".join(lines), client)
            log_events(key, "new" if group is new_in else "restock", group)
        await alert_price_changes(key, headline, prev, current, client)
        if not (new_in or restocked):
            log.info("%s: no changes", key)
    if partial:
        state[key] = {**prev, **current}
    else:
        state[key], _ = _age_missing(prev, current)


# ─── WADI TCG (waditcg.com, Saudi Arabia, WooCommerce Store API) ─────────────
# Open WooCommerce Blocks REST API, prices in SAR. Its own "Pokémon" (107) and
# "One Piece" (102) categories, plus a keyword search for anything filed
# elsewhere.

WADI_BASE = "https://waditcg.com"
WADI_API  = f"{WADI_BASE}/wp-json/wc/store/v1/products"
WADI_GAMES = {
    "waditcg":          {"category": 107, "search": ("pokemon", "pokémon"), "match": is_pokemon_title,
                         "headline": "🏜️ WADI TCG"},
    "waditcg_onepiece": {"category": 102, "search": ("one piece",),
                         "match": lambda t: "one piece" in strip_accents(t),
                         "headline": "🏴‍☠️ WADI TCG (ONE PIECE)"},
}


def _woo_entry(p: dict) -> dict:
    import html as _html
    prices = p.get("prices") or {}
    price = "N/A"
    try:
        minor = int(prices.get("currency_minor_unit", 2))
        val = float(prices.get("price")) / (10 ** minor)
        price = f"{prices.get('currency_code') or 'SAR'} {val:,.2f}".replace(".00", "")
    except Exception:
        pass
    return {
        "title":     _html.unescape(p.get("name") or ""),
        "url":       p.get("permalink") or "",
        "price":     price,
        "available": bool(p.get("is_in_stock")),
    }


async def check_waditcg(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Wadi TCG...")
    try:
        await asyncio.sleep(random.uniform(1, 3))
        failed = False

        async def _page(url: str) -> list:
            nonlocal failed
            try:
                r = await client.get(url, headers=get_json_headers(), timeout=30)
            except Exception as exc:
                log.warning("Wadi TCG: %s for %s", type(exc).__name__, url)
                failed = True
                return []
            if r.status_code == 400:
                return []                       # WooCommerce: page past the last one
            if r.status_code != 200:
                log.warning("Wadi TCG: HTTP %s for %s", r.status_code, url)
                failed = True
                return []
            try:
                data = r.json()
                return data if isinstance(data, list) else []
            except Exception:
                failed = True
                return []

        for key, g in WADI_GAMES.items():
            found: dict[str, dict] = {}
            for pg in range(1, 6):              # the store's own category: trusted
                rows = await _page(f"{WADI_API}?category={g['category']}&per_page=100&page={pg}")
                for p in rows:
                    if not title_excluded(p.get("name") or ""):
                        found[str(p.get("id"))] = _woo_entry(p)
                await asyncio.sleep(random.uniform(0.4, 0.9))
                if len(rows) < 100:
                    break
            for term in g["search"]:            # keyword extras must match the game
                for p in await _page(f"{WADI_API}?search={urllib.parse.quote_plus(term)}&per_page=100&page=1"):
                    t = p.get("name") or ""
                    if str(p.get("id")) not in found and g["match"](t) and not title_excluded(t):
                        found[str(p.get("id"))] = _woo_entry(p)
                await asyncio.sleep(random.uniform(0.4, 0.9))
            if not found:
                log.warning("Wadi TCG: no products for %s", key)
                continue
            mark_ok(state, key)
            log.info("Wadi TCG (%s): %d products, %d in stock%s", key, len(found),
                     sum(1 for v in found.values() if v["available"]), " (partial pass)" if failed else "")
            await _store_alerts(state, client, key, g["headline"], state.get(key) or {}, found, failed)
    except Exception as exc:
        log.error("Wadi TCG check failed: %s", exc)
    return state


# ─── DUNEZ TCG (duneztcg.com, Saudi Arabia, Zid store) ───────────────────────
# Card-only store. Its public product sitemap lists every product (~40); each
# English product page (/en/products/<slug>) carries schema.org name, SAR price
# and InStock/OutOfStock. Product pages are read every pass where speed matters
# (new, sold out, or a hot product); others every DUNEZ_FULL_EVERY passes.

DUNEZ_BASE       = "https://duneztcg.com"
DUNEZ_SITEMAP    = f"{DUNEZ_BASE}/sitemap_products.xml"
DUNEZ_FULL_EVERY = 3
_DUNEZ = {"pass": 0}
_DUNEZ_OP_RE = re.compile(r"one[\s-]?piece|ون[\s-]?بيس|(?:^|[\s-])(?:op|eb|prb)-?\d{2}(?:[\s-]|$)", re.I)


def _dunez_product(html_text: str, url: str) -> dict | None:
    for m in re.finditer(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', html_text, re.S):
        try:
            d = json.loads(m.group(1))
        except Exception:
            continue
        if not isinstance(d, dict) or d.get("@type") != "Product":
            continue
        o = d.get("offers") or {}
        if isinstance(o, list):
            o = o[0] if o else {}
        avail = str(o.get("availability") or "")
        if "Stock" not in avail and "PreOrder" not in avail:
            return None
        price = o.get("price")
        try:
            price = f"{o.get('priceCurrency') or 'SAR'} {float(price):,.2f}".replace(".00", "")
        except Exception:
            price = "N/A"
        return {"title": d.get("name") or "", "url": url, "price": price,
                "available": avail.endswith("/InStock") or avail.endswith("/PreOrder")}
    return None


def _dunez_hot(title: str) -> bool:
    t = strip_accents(title)
    return (_is_etb_title(title) or "30th" in t or "booster box" in t or "booster bundle" in t
            or "premium" in t or "pre-order" in t or "pre order" in t)


async def check_duneztcg(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking DunezTCG...")
    try:
        await asyncio.sleep(random.uniform(1, 3))
        try:
            r = await client.get(DUNEZ_SITEMAP, headers=get_headers(f"{DUNEZ_BASE}/"), timeout=30)
        except Exception as exc:
            log.warning("DunezTCG: sitemap %s", type(exc).__name__)
            return state
        if r.status_code != 200 or "<urlset" not in r.text:
            log.warning("DunezTCG: sitemap HTTP %s — skipping pass", r.status_code)
            return state
        slugs = [u.rsplit("/products/", 1)[-1] for u in re.findall(r"<loc>\s*([^<\s]+)\s*</loc>", r.text)
                 if "/products/" in u]
        if not slugs:
            log.warning("DunezTCG: sitemap had no products — skipping pass")
            return state

        _DUNEZ["pass"] += 1
        full = _DUNEZ["pass"] % DUNEZ_FULL_EVERY == 1
        prev_all = {**(state.get("duneztcg") or {}), **(state.get("duneztcg_onepiece") or {})}
        found: dict[str, dict] = {}
        failed = read = 0
        for slug in slugs:
            was = prev_all.get(slug)
            if (was and was.get("listed", True) and was.get("available") and not full
                    and not _dunez_hot(was.get("title", ""))):
                found[slug] = was
                continue
            url = f"{DUNEZ_BASE}/en/products/{slug}"
            try:
                pr = await client.get(url, headers=get_headers(f"{DUNEZ_BASE}/en/"), timeout=30)
                info = _dunez_product(pr.text, url) if pr.status_code == 200 else None
            except Exception as exc:
                log.debug("DunezTCG: %s %s", slug, exc)
                info = None
            await asyncio.sleep(random.uniform(0.5, 1.0))
            if info is None:
                failed += 1
                if was:
                    found[slug] = was           # keep what we knew
                continue
            read += 1
            found[slug] = info

        if not read and failed:
            log.warning("DunezTCG: no product page answered (%d failed) — skipping pass", failed)
            return state
        groups = {"duneztcg": {}, "duneztcg_onepiece": {}}
        for slug, v in found.items():
            hay = f"{v.get('title', '')} {urllib.parse.unquote(slug)}"
            groups["duneztcg_onepiece" if _DUNEZ_OP_RE.search(hay) else "duneztcg"][slug] = v
        log.info("DunezTCG: %d products (%d pages read, %d failed), %d in stock",
                 len(found), read, failed, sum(1 for v in found.values() if v.get("available")))
        for key, headline in (("duneztcg", "🏜️ DUNEZ TCG"), ("duneztcg_onepiece", "🏴‍☠️ DUNEZ TCG (ONE PIECE)")):
            mark_ok(state, key)
            await _store_alerts(state, client, key, headline, state.get(key) or {}, groups[key], bool(failed))
    except Exception as exc:
        log.error("DunezTCG check failed: %s", exc)
    return state


# ─── CARD CAPITAL (cardscapitalsa.com, Saudi Arabia, Salla store) ────────────
# Salla builds its category grids in the browser and the store has no sitemap,
# so the raw pages carry no product links. Each product page does carry
# schema.org Product (name, SAR price, InStock/OutOfStock), so stock is read per
# product. Product list collected 15 Nov 2026 from every category (33 products);
# extend via env CARDSCAP_EXTRA_URLS (comma-separated /en/<slug>/p<id> paths).
# Not found automatically: products Card Capital adds after that date.

CARDSCAP_BASE = "https://cardscapitalsa.com"
CARDSCAP_PRODUCTS = [
    "/en/30th-2-pack-blister-double-wide-display/p1988232291",
    "/en/30th-celebration-binder-collection/p2068318870",
    "/en/30th-celebration-booster-bundle/p1892856219",
    "/en/30th-celebration-elite-trainer-box/p1129033752",
    "/en/30th-celebration-ex-tin/p117739838",
    "/en/30th-celebration-greninja-ex-box/p184440999",
    "/en/30th-celebration-mini-tin/p34215128",
    "/en/30th-celebration-poster-collection/p1230809654",
    "/en/30th-celebration-sylveon-ex-box/p1624507468",
    "/en/ascended-heroes-booster-bundle/p1893831220",
    "/en/ascended-heroes-ex-box/p651122859",
    "/en/chaos-rising-booster-box/p1781684628",
    "/en/chaos-rising-etb/p1647132754",
    "/en/destined-rivals-elite-trainer-box/p435686068",
    "/en/first-partner-illustration-collection-series-1/p1392699902",
    "/en/first-partner-illustration-collection-series-3/p1756807814",
    "/en/first-partner-series-2/p804130959",
    "/en/lumiose-city-mini-tin/p1589305817",
    "/en/mega-evolution-delta-reign-booster-bundle/p1230130684",
    "/en/mega-evolution-delta-reign-booster-display-box/p667167576",
    "/en/mega-evolution-delta-reign-elite-trainer-box/p1908101472",
    "/en/mega-evolution-delta-reign-three-booster-blister-seel/p887490744",
    "/en/mega-kangaskhan-ex-box/p701375798",
    "/en/pitch-black-booster-box/p760321671",
    "/en/pitch-black-booster-bundle/p466301580",
    "/en/pitch-black-etb/p447338311",
    "/en/pokemon-tcg-30th-celebration-ditto-premium-collection/p1020440305",
    "/en/pokemon-tcg-30th-celebration-figure-collection/p1053873444",
    "/en/pokemon-tcg-30th-celebration-ultra-premium-collection/p188036608",
    "/en/pokemon-tcg-bulk-cards/p1109356347",
    "/en/pokemon-tcg-scarlet-violet-prismatic-evolutions-super-premium-collection/p81165058",
    "/en/sealed-prismatic-evolution-etb-en/p1592786257",
    "/en/stellar-crown-booster-box/p138746709",
] + [u.strip() for u in os.environ.get("CARDSCAP_EXTRA_URLS", "").split(",") if "/p" in u]
CARDSCAP_FULL_EVERY = 3
# Card Capital's Cloudflare answers "429 Just a moment" to bursts (~100 requests
# in 2 min tripped it, 15 Nov 2026). Pages are read ~1.5 s apart and ANY 429/403
# or challenge pauses the store: 10 min, doubling to 1 h, reset after a clean pass.
CARDSCAP_BACKOFF_MIN = 600
CARDSCAP_BACKOFF_MAX = 3600
_CARDSCAP = {"pass": 0, "backoff_until": 0.0, "backoff": 0.0}


def _cardscap_refused(r) -> bool:
    if r is None:
        return False
    if r.status_code in (403, 429, 503):
        return True
    head = (r.text[:3000] if r.status_code == 200 else "").lower()
    return "<title>just a moment" in head or "cf-chl" in head


def _cardscap_back_off(why: str) -> None:
    _CARDSCAP["backoff"] = min(CARDSCAP_BACKOFF_MAX, max(CARDSCAP_BACKOFF_MIN, _CARDSCAP["backoff"] * 2))
    _CARDSCAP["backoff_until"] = time.time() + _CARDSCAP["backoff"]
    log.warning("Card Capital: %s — pausing %d min", why, _CARDSCAP["backoff"] // 60)


def _schema_product(html_text: str, url: str) -> dict | None:
    """schema.org Product (dict, list or @graph) → monitor entry; None if absent."""
    for m in re.finditer(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', html_text, re.S):
        try:
            d = json.loads(m.group(1))
        except Exception:
            continue
        items = d if isinstance(d, list) else (d.get("@graph") or [d]) if isinstance(d, dict) else []
        for x in items:
            if not isinstance(x, dict) or x.get("@type") != "Product":
                continue
            o = x.get("offers") or {}
            if isinstance(o, list):
                o = o[0] if o else {}
            avail = str(o.get("availability") or "")
            if "Stock" not in avail and "PreOrder" not in avail:
                continue
            try:
                price = f"{o.get('priceCurrency') or 'SAR'} {float(o.get('price')):,.2f}".replace(".00", "")
            except Exception:
                price = "N/A"
            return {"title": x.get("name") or "", "url": url, "price": price,
                    "available": avail.endswith("/InStock") or avail.endswith("/PreOrder")}
    return None


async def check_cardscapital(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Card Capital...")
    if time.time() < _CARDSCAP["backoff_until"]:
        log.info("Card Capital: paused after a 429 for another %d s", int(_CARDSCAP["backoff_until"] - time.time()))
        return state
    try:
        await asyncio.sleep(random.uniform(1, 3))
        _CARDSCAP["pass"] += 1
        full = _CARDSCAP["pass"] % CARDSCAP_FULL_EVERY == 1
        prev = state.get("cardscapital") or {}
        found: dict[str, dict] = {}
        failed = read = 0
        refused = False
        meta = state.setdefault("_cardscap_meta", {})
        await _cardscap_section_tripwire(state, client, meta)
        for path in dict.fromkeys(CARDSCAP_PRODUCTS + list(meta.get("extra") or [])):
            was = prev.get(path)
            if refused:
                if was:
                    found[path] = was             # paused mid-pass: keep what we knew
                continue
            if (was and was.get("listed", True) and was.get("available") and not full
                    and not _dunez_hot(was.get("title", ""))):
                found[path] = was
                continue
            url = CARDSCAP_BASE + path
            try:
                r = await client.get(url, headers=get_headers(f"{CARDSCAP_BASE}/en"), timeout=30)
            except Exception as exc:
                log.debug("Card Capital: %s %s", path, exc)
                r = None
            await asyncio.sleep(random.uniform(2.0, 3.0))
            if _cardscap_refused(r):
                refused = True
                failed += 1
                if was:
                    found[path] = was
                _cardscap_back_off(f"HTTP {r.status_code} on a product page")
                continue
            if r is not None and r.status_code in (404, 410):
                read += 1                         # deleted by the store: gone
                continue
            info = _schema_product(r.text, url) if (r is not None and r.status_code == 200) else None
            if info is None:
                failed += 1
                if was:
                    found[path] = was
                continue
            read += 1
            found[path] = info
        if not read:
            log.warning("Card Capital: no product page answered (%d failed) — skipping pass", failed)
            return state
        if not failed:
            _CARDSCAP["backoff"] = 0.0            # clean pass: next refusal starts at 10 min again
        mark_ok(state, "cardscapital")
        log.info("Card Capital: %d products (%d pages read, %d failed), %d in stock",
                 len(found), read, failed, sum(1 for v in found.values() if v.get("available")))
        await _store_alerts(state, client, "cardscapital", "🏜️ CARD CAPITAL", prev, found, bool(failed))
    except Exception as exc:
        log.error("Card Capital check failed: %s", exc)
    return state


# Card Capital — finding NEW products (trial from 15 Nov 2026).
#  * Section tripwire (no browser, every pass): the raw home page DOES list the
#    category links, and Card Capital opens a section per set (Delta Reign, 30th,
#    Pitch Black ...). A new section = a new set: ping + run discovery at once.
#  * Browser discovery (every CARDSCAP_DISCOVER_EVERY s): a plain, undisguised
#    headless Chromium (stock Playwright, no stealth script, no automation-flag
#    tweaks) opens All Products and every section like a visitor and collects
#    product links. New ones are read straight away: in stock = alert, sold out =
#    watched silently. If Card Capital's Cloudflare refuses the browser, the
#    trial reports it once and retries only every 6 h — no attempt to get past it.

CARDSCAP_DISCOVER_EVERY = 900
CARDSCAP_BLOCKED_RETRY  = 2 * 3600
_CARDSCAP_CAT_RE = re.compile(r'href="(?:https://cardscapitalsa\.com)?/en/[^"]*?/(c\d{5,})"[^>]*>(.*?)</a>', re.S)


def _cardscap_sections(html_text: str) -> dict:
    import html as _html
    out = {}
    for cid, label in _CARDSCAP_CAT_RE.findall(html_text):
        name = _html.unescape(re.sub(r"<[^>]+>|\s+", " ", label)).strip()
        if cid not in out or (name and not out[cid]):
            out[cid] = name
    return out


async def _cardscap_section_tripwire(state: dict, client, meta: dict) -> None:
    try:
        r = await client.get(f"{CARDSCAP_BASE}/en", headers=get_headers(f"{CARDSCAP_BASE}/"), timeout=30)
    except Exception:
        return
    if _cardscap_refused(r):
        _cardscap_back_off(f"HTTP {r.status_code} on the home page")
        return
    if r.status_code != 200:
        return
    cats = _cardscap_sections(r.text)
    if len(cats) < 3:
        return                                    # not the real page; never diff against it
    known = meta.get("sections")
    meta["sections"] = {**(known or {}), **cats}
    if not known:
        return                                    # first sight: baseline silently
    added = {c: n for c, n in cats.items() if c not in known}
    if added:
        meta["discover_now"] = True
        await send_telegram(
            "<b>🆕 CARD CAPITAL — new section(s) on the site</b>\n"
            + "\n".join(f'  📂 <a href="{CARDSCAP_BASE}/en/-/{c}">{n or c}</a>' for c, n in added.items())
            + "\n<i>Usually a new set. Scanning it for products now.</i>",
            client,
        )
        log.info("Card Capital: new section(s) %s", added)


async def discover_cardscapital(state: dict, client: httpx.AsyncClient) -> dict:
    meta = state.setdefault("_cardscap_meta", {})
    now = time.time()
    if now < _CARDSCAP["backoff_until"]:
        return state                              # store asked us to slow down
    if meta.get("trial") == "blocked" and now - float(meta.get("trial_at") or 0) < CARDSCAP_BLOCKED_RETRY:
        return state
    try:
        from playwright.async_api import async_playwright as plain_playwright
    except ImportError:
        log.warning("Card Capital discovery: playwright not installed")
        return state
    sections = list((meta.get("sections") or {}).keys()) or ["c863789099"]
    if "c863789099" in sections:                  # All Products first
        sections.remove("c863789099")
    sections = ["c863789099"] + sections
    links: dict[str, bool] = {}
    blocked = None
    pages_ok = 0
    try:
        async with plain_playwright() as pw:
            browser = await pw.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            try:
                page = await browser.new_page(viewport={"width": 1280, "height": 900})
                for cid in sections:
                    try:
                        resp = await page.goto(f"{CARDSCAP_BASE}/en/-/{cid}", wait_until="domcontentloaded", timeout=45000)
                    except Exception as exc:
                        log.info("Card Capital discovery: %s %s", cid, type(exc).__name__)
                        continue
                    title = (await page.title() or "").lower()
                    if "just a moment" in title or "attention required" in title or (resp and resp.status in (403, 429)):
                        blocked = f"HTTP {resp.status if resp else '?'} / {title[:40]}"
                        _cardscap_back_off(f"discovery refused ({blocked})")
                        break
                    n = -1
                    for _ in range(20):
                        await page.mouse.wheel(0, 900)
                        await page.wait_for_timeout(700)
                        m = await page.locator("custom-salla-product-card").count()
                        if m and m == n:
                            break
                        n = m
                    cards = await page.eval_on_selector_all(
                        "custom-salla-product-card",
                        "els => els.map(k => { const a = k.querySelector('a[href*=\"/p\"]'); "
                        "return [a ? a.href.split('?')[0] : '', /out of stock/i.test(k.innerText)]; })")
                    if cards:
                        pages_ok += 1
                    for href, oos in cards:
                        m = re.search(r"(/en/[^?#]*?/p\d{5,})", href or "")
                        if m:
                            links[m.group(1)] = not oos
                    await page.wait_for_timeout(random.randint(2500, 4000))
            finally:
                await browser.close()
    except Exception as exc:
        blocked = blocked or f"browser error: {type(exc).__name__}"
        log.warning("Card Capital discovery failed: %s", exc)

    known = set(CARDSCAP_PRODUCTS) | set(meta.get("extra") or [])
    new_paths = [p for p in links if p not in known]
    ok = pages_ok > 0                             # partial scans still count (and are used)
    log.info("Card Capital discovery: %d section(s) rendered, %d product links, %d new%s",
             pages_ok, len(links), len(new_paths), f", BLOCKED ({blocked})" if blocked else "")

    # Trial report: once on first result, then only when the outcome flips.
    outcome = "ok" if ok else "blocked"
    if meta.get("trial") != outcome:
        if ok:
            msg = (f"<b>🧪 Card Capital new-product trial — WORKING</b>\n"
                   f"The monitor's browser saw {len(links)} products across {pages_ok} sections "
                   f"({len(new_paths)} not on the list yet). New Card Capital products will now be "
                   f"picked up every {CARDSCAP_DISCOVER_EVERY // 60} min.")
        else:
            msg = (f"<b>🧪 Card Capital new-product trial — BLOCKED</b>\n"
                   f"Card Capital refused the monitor's browser ({blocked or 'no products rendered'}). "
                   f"Restocks of the known products are still watched; brand-new listings are not. "
                   f"Retrying every {CARDSCAP_BLOCKED_RETRY // 3600} h.")
        await send_telegram(msg, client)
        meta["trial"] = outcome
        meta["trial_at"] = now
    if not ok:
        meta["trial_at"] = now
        return state
    if not blocked:
        meta["discover_now"] = False

    if new_paths:
        extra = meta.setdefault("extra", [])
        st = state.setdefault("cardscapital", {})
        fresh_in = []
        for path in new_paths:
            url = CARDSCAP_BASE + path
            info = None
            if time.time() >= _CARDSCAP["backoff_until"]:
                try:
                    r = await client.get(url, headers=get_headers(f"{CARDSCAP_BASE}/en"), timeout=30)
                    if _cardscap_refused(r):
                        _cardscap_back_off(f"HTTP {r.status_code} reading a new product")
                    elif r.status_code == 200:
                        info = _schema_product(r.text, url)
                except Exception:
                    pass
                await asyncio.sleep(random.uniform(1.2, 2.0))
            extra.append(path)
            if info is None:
                continue                         # the 3-min check reads it next pass
            st[path] = info
            if info["available"]:
                fresh_in.append(info)
        if fresh_in and st and len(st) > len(fresh_in):
            tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(fresh_in) else ""
            etb = "🚨 " if any(_is_etb_title(v.get("title", "")) for v in fresh_in) else ""
            await send_telegram("\n".join(
                [f"<b>{tag}{etb}🏜️ CARD CAPITAL — {len(fresh_in)} New In-Stock Product(s)!</b>"]
                + [fmt_product(v) for v in fresh_in]), client)
            log_events("cardscapital", "new", fresh_in)
        log.info("Card Capital discovery: added %d product(s) to the watch (%d in stock)",
                 len(new_paths), len(fresh_in))
    return state


# ─── BORED GAME COMPANY (tcg.boredgamecompany.com/ae, UAE, Saleor storefront) ──
# Added 3 Dec 2026. The category pages are server-rendered and embed the
# storefront's product data (name, slug, startingPrice in fils, isAvailable,
# isPreorder, brand attribute), in-stock first, so anything new or back in stock
# lands on the first page. robots.txt allows everything but cart/checkout. The
# Pokemon page also embeds a short cross-game "featured" strip (Magic, Yu-Gi-Oh,
# MetaZoo): products are split by their own Brand attribute.

BGC_BASE = "https://tcg.boredgamecompany.com"
BGC_PAGES = ("/ae/en/products/tcg/pokemon", "/ae/en/products/tcg/one-piece")
BGC_KEYS = {"pokemon": ("boredgame", "🎲 BORED GAME CO"),
            "one piece": ("boredgame_onepiece", "🏴‍☠️ BORED GAME CO (ONE PIECE)")}


def _bgc_products(page_html: str) -> dict:
    out = {}
    for chunk in page_html.split('{id:"UHJvZHVjdD')[1:]:
        m = re.match(r'[^"]*",slug:"([^"]+)",name:"((?:[^"\\]|\\.)*)"', chunk)
        if not m:
            continue
        body = chunk[:5000]
        try:
            name = json.loads(f'"{m.group(2)}"')
        except Exception:
            name = m.group(2)
        price = re.search(r'startingPrice:(?:\$R\[\d+\]=)?\{amount:(\d+),currency:"(\w+)"\}', body)
        flag = lambda k: bool(re.search(k + r':(?:!0|true)\b', body))
        brand = re.search(r'slug:"tcg-brand",name:"Brand",values:(?:\$R\[\d+\]=)?\[([^\]]*)\]', body)
        b = strip_accents(brand.group(1)) if brand else ""
        game = "pokemon" if "pokemon" in b else ("one piece" if "one piece" in b else None)
        if not game:
            continue
        out[m.group(1)] = {
            "title": name,
            "url": f"{BGC_BASE}/ae/en/product/{m.group(1)}",
            "price": (f"{price.group(2)} {int(price.group(1)) / 100:,.2f}".replace(".00", "") if price else "N/A"),
            "available": flag("isAvailable") or (flag("isPreorder") and flag("isAvailableForPurchase")),
            "game": game,
        }
    return out


async def check_boredgame(state: dict, client: httpx.AsyncClient) -> dict:
    log.info("Checking Bored Game Company...")
    try:
        await asyncio.sleep(random.uniform(1, 3))
        found: dict[str, dict] = {}
        failed = False
        for path in BGC_PAGES:
            try:
                r = await client.get(BGC_BASE + path, headers=get_headers(f"{BGC_BASE}/ae/en"), timeout=30)
            except Exception as exc:
                log.warning("Bored Game Co: %s on %s", type(exc).__name__, path)
                failed = True
                continue
            if r.status_code != 200 or '{id:"UHJvZHVjdD' not in r.text:
                log.warning("Bored Game Co: HTTP %s / no product data on %s", r.status_code, path)
                failed = True
                continue
            found.update(_bgc_products(r.text))
            await asyncio.sleep(random.uniform(1.0, 2.0))
        if not found:
            log.warning("Bored Game Co: no products found")
            return state
        for game, (key, headline) in BGC_KEYS.items():
            group = {k: {kk: vv for kk, vv in v.items() if kk != "game"} for k, v in found.items() if v["game"] == game}
            mark_ok(state, key)
            log.info("Bored Game Co (%s): %d products, %d in stock%s", game, len(group),
                     sum(1 for v in group.values() if v["available"]), " (partial)" if failed else "")
            await _store_alerts(state, client, key, headline, state.get(key) or {}, group, failed)
    except Exception as exc:
        log.error("Bored Game Co check failed: %s", exc)
    return state


# ─── LITTLE THINGS ME (Shopify JSON) ─────────────────────────────────────────

LT_SEARCH_EVERY = 5
_LT_MAIN = {"pass": 0}


async def check_little_things(state: dict, client: httpx.AsyncClient) -> dict:
    """Little Things ME — Shopify store. Pure HTTP JSON API, no browser needed.
    Only alerts on in-stock items — too many OOS products to list."""
    log.info("Checking Little Things...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))
        page_num = 1
        while True:
            url = f"{URLS['little_things']}&page={page_num}" if page_num > 1 else URLS["little_things"]
            resp = await _lt_fetch(url, timeout=25)
            if resp.status_code != 200:
                log.warning("Little Things: HTTP %s on page %d", resp.status_code, page_num)
                return state

            products = json.loads(resp.content).get("products", [])
            if not products:
                break

            for p in products:
                handle = p.get("handle", "")
                title = p.get("title", "")
                if not handle or not title or len(title) < 3:
                    continue
                # Skip non-Pokemon products (accent-insensitive: 'Pokémon' counts)
                if not is_pokemon_title(title):
                    continue
                variants = p.get("variants", [{}])
                v = variants[0] if variants else {}
                available = any(var.get("available") for var in variants)
                # Pick the first available variant for cart URLs (fall back to v[0])
                avail_variant = next((var for var in variants if var.get("available")), v)
                variant_id = avail_variant.get("id") or v.get("id")
                price_raw = v.get("price", "0")
                price = f"AED {price_raw}"
                prod_url = f"https://littlethingsme.com/products/{handle}"
                current[handle] = {
                    "title": title,
                    "url": prod_url,
                    "price": price,
                    "available": available,
                    "variant_id": variant_id,
                }

            if len(products) < 250:
                break
            page_num += 1
            await asyncio.sleep(random.uniform(1, 2))

        # Newest-published store-wide feed (mirrors Kinokuniya's KINO_FEED_URL):
        # a TCG product filed outside the pokemon-tcg collection — or a brand-new
        # listing — appears at the top of /products.json before it is searchable.
        # check_lt_newest reads that list every minute; only fetch it here when
        # that reader is not getting through.
        feed_ok = False
        if not _lt_newest_fresh(state):
            try:
                fr = await _lt_fetch(LT_FEED_URL, timeout=30)
                if fr.status_code == 200:
                    for fp in json.loads(fr.content).get("products", []):
                        h = fp.get("handle")
                        if h and h not in current and _lt_is_tcg(fp.get("title", "")):
                            current[h] = _lt_from_feed(fp)
                    feed_ok = True
            except Exception as exc:
                log.warning("Little Things: newest feed failed: %s", exc)
        # Products known only from the newest list must not drop out of state
        # because this pass didn't read it, or they are "new" again next time.
        if not feed_ok:
            for h, v in (state.get("little_things") or {}).items():
                if h not in current and isinstance(v, dict) and v.get("src") == "feed":
                    current[h] = v

        # Supplement the collection with Shopify search (plain + accented
        # 'Pokémon') to catch Pokemon products filed OUTSIDE the pokemon-tcg
        # collection. suggest.json lacks variant IDs, so search-only items get
        # variant_id=None (they won't auto-cart) — acceptable, since the
        # collection above covers the TCG catalogue with full data. Products
        # already found in the collection keep their richer collection data.
        collection_count = len(current)
        # The two searches were half of this checker's requests. Run them every
        # LT_SEARCH_EVERY-th pass; on the others carry forward the search-only
        # products from last time (they are the ones with variant_id None), or
        # they would drop out and be re-announced as new on the next search pass.
        _LT_MAIN["pass"] += 1
        search_pass = _LT_MAIN["pass"] % LT_SEARCH_EVERY == 1
        if not search_pass:
            for h, v in (state.get("little_things") or {}).items():
                if h not in current and isinstance(v, dict) and v.get("variant_id") is None:
                    current[h] = v
        for q in (("pokemon", "pok%C3%A9mon") if search_pass else ()):
            try:
                surl = (
                    "https://littlethingsme.com/search/suggest.json"
                    f"?q={q}&resources[type]=product&resources[limit]=10"
                )
                sresp = await _lt_fetch(surl, timeout=20)
                if sresp.status_code != 200:
                    log.warning("Little Things search q=%s: HTTP %s", q, sresp.status_code)
                    continue
                sprods = (json.loads(sresp.content)
                          .get("resources", {}).get("results", {}).get("products", []))
                for p in sprods:
                    handle = p.get("handle", "")
                    title  = p.get("title", "")
                    if not handle or not title or len(title) < 3:
                        continue
                    if handle in current:
                        continue  # already have full variant data from the collection
                    tl = strip_accents(title)
                    if not is_pokemon_title(title):
                        continue
                    # Search-sourced items must look like TCG — the search also
                    # surfaces Pokemon figures/Lego/Funko which we don't track.
                    TCG_HINTS = ("tcg", "booster", "elite trainer", "card", "deck",
                                 "blister", "etb", "tin", "ex box", "premium collection")
                    if not any(h in tl for h in TCG_HINTS):
                        continue
                    current[handle] = {
                        "title": title,
                        "url": f"https://littlethingsme.com/products/{handle}",
                        "price": f"AED {p.get('price', '0')}",
                        "available": bool(p.get("available")),
                        "variant_id": None,  # suggest.json omits variants
                    }
            except Exception as exc:
                log.warning("Little Things search q=%s failed: %s", q, exc)
            await asyncio.sleep(random.uniform(0.5, 1.5))

        if len(current) > collection_count:
            log.info("Little Things: search added %d product(s) outside the collection",
                     len(current) - collection_count)

        if not current:
            log.warning("Little Things: no Pokemon products found")
            return state

        log.info("Little Things: %d products found", len(current))
        mark_ok(state, "little_things")

        prev = state.get("little_things", {})
        first_run = len(prev) == 0

        if first_run:
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>🛍️ LITTLE THINGS — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
            else:
                lines.append("\n❌ Nothing currently in stock")
            await send_telegram("\n".join(lines), client)
            log.info("Little Things: baseline sent (%d products)", len(current))

            # Auto-cart on baseline if watchlist items are already in stock
            auto_cfg = CFG.get("littlethings_auto_cart", {})
            if auto_cfg.get("enabled"):
                watchlist = [w.lower() for w in auto_cfg.get("watchlist", []) if w]
                cart_hits = [
                    p for p in current.values()
                    if p.get("available")
                    and p.get("variant_id")
                    and any(w in p["title"].lower() for w in watchlist)
                ]
                if cart_hits:
                    log.info("Little Things auto-cart (baseline): %d watchlist match(es)", len(cart_hits))
                    pairs = ",".join(f"{p['variant_id']}:1" for p in cart_hits)
                    cart_url = f"https://littlethingsme.com/cart/{pairs}"
                    names = "\n".join(f"  🛒 {p['title']} — {p['price']}" for p in cart_hits)
                    await send_telegram(
                        f"<b>🚨 LITTLE THINGS — WATCHLIST IN STOCK — TAP TO CHECKOUT!</b>\n\n"
                        f"{names}\n\n"
                        f'<a href="{cart_url}">👉 Open pre-filled cart</a>',
                        client,
                    )
        else:
            new_products, restocked, went_oos = [], [], []
            new_pids, restock_pids = [], []
            for pid, prod in current.items():
                if prod["available"] and _lt_newest_has(state, pid):
                    continue                    # the newest-list reader handles this one
                if pid not in prev:
                    if prod["available"] and _lt_cooldown_ok(state, pid):
                        new_products.append(prod); new_pids.append(pid)
                elif prod["available"] and not prev[pid]["available"]:
                    # cooldown: the 30th fast watcher may already have announced it
                    if _lt_cooldown_ok(state, pid):
                        restocked.append(prod); restock_pids.append(pid)
                elif not prod["available"] and prev[pid]["available"]:
                    went_oos.append(prod)

            if new_products:
                lines = [f"<b>🆕 LITTLE THINGS — {len(new_products)} New In-Stock Product(s)!</b>"]
                for p in new_products:
                    lines.append(_lt_alert_line(p))
                await send_telegram("\n".join(lines), client)
                log_events("little_things", "new", new_products)
                _lt_mark_alerted(state, new_pids)
            if restocked:
                lines = [f"<b>🔥 LITTLE THINGS — {len(restocked)} Back In Stock!</b>"]
                for p in restocked:
                    lines.append(_lt_alert_line(p, "✅"))
                await send_telegram("\n".join(lines), client)
                log_events("little_things", "restock", restocked)
                _lt_mark_alerted(state, restock_pids)

            # ── Auto-cart: build a Shopify cart permalink for watchlist hits ──
            auto_cfg = CFG.get("littlethings_auto_cart", {})
            if auto_cfg.get("enabled"):
                watchlist = [w.lower() for w in auto_cfg.get("watchlist", []) if w]
                cart_hits = []
                for p in (new_products + restocked):
                    if (
                        p.get("available")
                        and p.get("variant_id")
                        and any(w in p["title"].lower() for w in watchlist)
                    ):
                        cart_hits.append(p)
                if cart_hits:
                    log.info("Little Things auto-cart: %d watchlist match(es)", len(cart_hits))
                    pairs = ",".join(f"{p['variant_id']}:1" for p in cart_hits)
                    cart_url = f"https://littlethingsme.com/cart/{pairs}"
                    names = "\n".join(f"  🛒 {p['title']} — {p['price']}" for p in cart_hits)
                    await send_telegram(
                        f"<b>🚨 LITTLE THINGS — WATCHLIST HIT — TAP TO CHECKOUT!</b>\n\n"
                        f"{names}\n\n"
                        f'<a href="{cart_url}">👉 Open pre-filled cart</a>',
                        client,
                    )

            if went_oos:
                log.info("Little Things: %d went OOS (not alerting)", len(went_oos))
            await alert_price_changes("little_things", "🛍️ LITTLE THINGS", prev, current, client)
            if not (new_products or restocked):
                log.info("Little Things: no changes")

        state["little_things"] = current

    except Exception as exc:
        log.error("Little Things check failed: %s", exc)

    return state


# ─── LITTLE THINGS — 30th ANNIVERSARY FAST WATCH + shared alert helpers ──────
#
# The seven English 30th Anniversary products went up 26 Sep 2026 behind the
# Keypers members wall: product pages JS-redirect non-members to
# /pages/subscribe-to-keypers and anonymous baskets reject them as sold out.
# So every Little Things stock alert now carries a direct add-to-basket link
# (/cart/add?id=VARIANT), which skips the product page entirely.
#
# check_lt_30th polls only the small pokemon-30th-anniversary collection, fast,
# on the dedicated Little Things loop. The main Little Things checker also
# tracks these products, so both share a per-product alert cooldown
# (state["_lt_alerted"]) and a flip is announced once, by whichever sees it first.

LT_30TH_URL       = "https://littlethingsme.com/collections/pokemon-30th-anniversary/products.json?limit=250"
LT_30TH_INTERVAL  = 15     # seconds — one small request (the 7-product collection)
# Pace of the dedicated Little Things loop. Before 28 Sep 2026 the "30 s" check
# really ran every 47 s median (up to 141 s) and Little Things never returned a
# 429/503 at that load (~5.5 req/min). A local test at a true 30 s + 15 s pace
# (~13 req/min) drew two 503s in 3 min, so the main checker stays near its
# proven pace — without the 2-minute gaps — and the fast watch backs off on any
# push-back from the store.
LT_MAIN_INTERVAL  = 45
LT_OP_INTERVAL    = 60
LT_ALERT_COOLDOWN = 300    # one stock alert per product per 5 min, across both watchers
# Little Things deleted the 30th collection around 30 Sep; polling an empty
# collection every 15 s was ~240 wasted requests an hour. Poll slowly while it
# is empty; the 45 s main checker still covers the products if they return.
LT_30TH_EMPTY_INTERVAL = 300
_LT30 = {"backoff_until": 0.0, "last_status": 200}


def _lt_add_url(variant_id) -> str:
    return f"https://littlethingsme.com/cart/add?id={variant_id}&amp;quantity=1"


def _lt_alert_line(prod: dict, status_icon: str = "") -> str:
    """fmt_product plus a one-tap add-to-basket link when the variant is known."""
    line = fmt_product(prod, status_icon)
    if prod.get("variant_id"):
        line += f'\n     🛒 <a href="{_lt_add_url(prod["variant_id"])}">ADD TO BASKET</a>'
    return line


def _lt_cooldown_ok(state: dict, handle: str) -> bool:
    last = (state.get("_lt_alerted") or {}).get(handle, 0)
    return time.time() - float(last or 0) >= LT_ALERT_COOLDOWN


def _lt_mark_alerted(state: dict, handles) -> None:
    d = state.setdefault("_lt_alerted", {})
    now = time.time()
    for h in handles:
        d[h] = now
    for h in [h for h, t in d.items() if now - float(t or 0) > 86400]:
        del d[h]


async def check_lt_30th(state: dict, client: httpx.AsyncClient) -> tuple[dict, bool]:
    """Fast watch on the Little Things 30th Anniversary collection.
    Returns (state, changed) so the caller only writes state when needed."""
    if time.time() < _LT30["backoff_until"]:
        return state, False
    try:
        resp = await _lt_fetch(LT_30TH_URL, timeout=15)
    except Exception as exc:
        log.warning("LT 30th: fetch failed: %s", exc)
        return state, False
    if resp.status_code == 404:
        # The store took the collection down (23 Dec 2026). Forget its products
        # rather than hold their last availability forever.
        changed = bool(state.get("lt_30th"))
        if _LT30["last_status"] != 404:
            log.info("LT 30th: the store's 30th collection page is gone (404)")
        _LT30["last_status"] = 404
        state["lt_30th"] = {}
        state["_lt30_started"] = True
        return state, changed
    if resp.status_code != 200:
        if resp.status_code == 429:
            _LT30["backoff_until"] = time.time() + 120   # never let this watcher get the store IP-limited
        elif resp.status_code >= 500:
            _LT30["backoff_until"] = time.time() + 60    # store is struggling: ease off, the main checker still runs
        if resp.status_code != _LT30["last_status"]:
            log.warning("LT 30th: HTTP %s", resp.status_code)
        _LT30["last_status"] = resp.status_code
        return state, False
    _LT30["last_status"] = 200
    try:
        products = json.loads(resp.content).get("products", [])
    except Exception as exc:
        log.warning("LT 30th: bad JSON: %s", exc)
        return state, False

    current: dict[str, dict] = {}
    for p in products:
        handle, title = p.get("handle", ""), p.get("title", "")
        if not handle or not title or not is_pokemon_title(title) or title_excluded(title):
            continue
        variants = p.get("variants") or [{}]
        avail_v = next((v for v in variants if v.get("available")), variants[0])
        current[handle] = {
            "title": title,
            "url": f"https://littlethingsme.com/products/{handle}",
            "price": f"AED {variants[0].get('price', '0')}",
            "available": any(v.get("available") for v in variants),
            "variant_id": avail_v.get("id") or variants[0].get("id"),
        }

    prev = state.get("lt_30th") or {}
    # Silent baseline once only. Little Things emptied this collection around
    # 30 Sep 2026 (all seven listings unpublished); with "baseline whenever prev
    # is empty" their return IN STOCK would have been absorbed silently here.
    if not (state.get("_lt30_started") or "lt_30th" in state):
        state["lt_30th"] = current
        state["_lt30_started"] = True
        log.info("LT 30th: watching %d product(s), %d in stock", len(current),
                 sum(1 for v in current.values() if v["available"]))
        return state, True
    state["_lt30_started"] = True

    live = []   # (handle, product, is_new)
    for h, prod in current.items():
        if not prod["available"]:
            continue
        if h not in prev:
            live.append((h, prod, True))
        elif not prev[h].get("available"):
            live.append((h, prod, False))
    changed = any(h not in prev or prev[h].get("available") != v["available"] for h, v in current.items())
    state["lt_30th"] = current

    # Keep the main checker's view in step so it doesn't re-announce the flip.
    main = state.get("little_things") or {}
    known_in = {h for h, v in main.items() if isinstance(v, dict) and v.get("available")}
    for h, prod in current.items():
        if h in main:
            main[h]["available"] = prod["available"]
            if prod.get("variant_id"):
                main[h]["variant_id"] = prod["variant_id"]

    to_alert = [(h, prod, is_new) for h, prod, is_new in live
                if _lt_cooldown_ok(state, h) and h not in known_in and not _lt_newest_has(state, h)]
    if to_alert:
        prods = [prod for _, prod, _ in to_alert]
        lines = [f"<b>🚨🎉 LITTLE THINGS — 30th ANNIVERSARY LIVE ({len(prods)})!</b>", ""]
        for _, prod, is_new in to_alert:
            lines.append(_lt_alert_line(prod, "🆕" if is_new else "✅"))
        vids = [prod["variant_id"] for prod in prods if prod.get("variant_id")]
        if len(vids) > 1:
            qs = "&amp;".join(f"items%5B%5D%5Bid%5D={v}&amp;items%5B%5D%5Bquantity%5D=1" for v in vids)
            lines += ["", f'🛒🛒 <a href="https://littlethingsme.com/cart/add?{qs}">ADD ALL {len(vids)} TO BASKET</a>']
        lines += ["", "⚡ Baskets don't hold stock. Check out straight away."]
        await send_telegram("\n".join(lines), client)
        _lt_mark_alerted(state, [h for h, _, _ in to_alert])
        log_events("little_things", "restock", prods)
        log.info("LT 30th: alerted %d product(s)", len(prods))
        changed = True
    return state, changed


# ─── LITTLE THINGS — NEWEST-PRODUCTS LIST (plain client, Pokemon + One Piece) ─
#
# 22-23 Dec 2026: the store refused the collection page on every check for 20
# hours, so two 30th Anniversary listings (UPC + portfolio, ex Tin) were missed.
# The same store openly serves its store-wide newest-products list to a plain,
# honestly named client, so this reads that list and nothing else: one request a
# minute, the 250 most recently published products (about six weeks) with live
# availability. If the store refuses it, it backs off; it is never disguised.

LT_NEWEST_URL      = LT_BASE + "/products.json?limit=250"
LT_NEWEST_INTERVAL = int(os.environ.get("LT_NEWEST_INTERVAL", "60"))
LT_NEWEST_MAX_WAIT = 600
LT_NEWEST_HDR      = {"User-Agent": "retail-stock-monitor/1.0", "Accept": "application/json"}
LT_NEWEST_MIN      = 50     # fewer products than this is a broken answer, not the store
LT_RESTOCK_MIN_OOS = 2      # sold out this many reads in a row before a return is a restock
_LTN = {"fails": 0, "last_status": 0}


def _lt_newest_fresh(state: dict) -> bool:
    """True while the newest-list reader is getting through."""
    last = float((state.get("_last_ok") or {}).get("lt_newest") or 0)
    return time.time() - last < 3 * LT_NEWEST_INTERVAL + 30


def _lt_newest_has(state: dict, handle: str) -> bool:
    """The newest-list reader already holds this product as in stock, or as sold
    out for one read only (a basket blip). Other watchers must not announce it."""
    if not _lt_newest_fresh(state):
        return False
    s = (state.get("_lt_newest") or {}).get(handle)
    if not s or time.time() - float(s.get("t") or 0) > 3 * LT_NEWEST_INTERVAL + 30:
        return False                            # not on the list any more: the full checker owns it
    return bool(s.get("a")) or int(s.get("oos", 0)) < LT_RESTOCK_MIN_OOS


def _lt_newest_wait() -> float:
    """Seconds to the next read: normal pace, doubling while the store refuses."""
    return float(min(LT_NEWEST_INTERVAL * (2 ** min(_LTN["fails"], 5)), LT_NEWEST_MAX_WAIT)
                 if _LTN["fails"] else LT_NEWEST_INTERVAL)


async def check_lt_newest(state: dict, client: httpx.AsyncClient) -> dict:
    """Read the newest-products list and alert on anything buyable that is new or
    back. Shares state and alert cooldown with the other Little Things checkers."""
    try:
        r = await client.get(LT_NEWEST_URL, headers=LT_NEWEST_HDR, timeout=30)
        status = r.status_code
        products = json.loads(r.content).get("products", []) if status == 200 else []
    except Exception as exc:
        _LTN["fails"] += 1
        log.warning("LT newest: read failed (%s) — next try in %.0f s", type(exc).__name__, _lt_newest_wait())
        return state
    if status != 200 or len(products) < LT_NEWEST_MIN:
        _LTN["fails"] += 1
        log.warning("LT newest: HTTP %s, %d products — next try in %.0f s", status, len(products), _lt_newest_wait())
        _LTN["last_status"] = status
        return state
    if _LTN["fails"] or _LTN["last_status"] != 200:
        log.info("LT newest: reading the store's newest-products list (%d products)", len(products))
    _LTN.update(fails=0, last_status=200)
    mark_ok(state, "lt_newest")

    now = time.time()
    seen: dict = state.setdefault("_lt_newest", {})
    oldest = min((p.get("published_at") or "9999") for p in products)
    counts = []
    for key, match, headline in (("little_things", _lt_is_tcg, "LITTLE THINGS"),
                                 ("little_things_onepiece", _lt_is_onepiece_tcg, "LITTLE THINGS (One Piece)")):
        prev = state.get(key) or {}
        if not prev:
            continue                            # the full checker takes the baseline
        current = {p["handle"]: _lt_from_feed(p) for p in products
                   if p.get("handle") and match(p.get("title") or "")}
        counts.append(f"{key}: {len(current)} listed, {sum(1 for v in current.values() if v['available'])} in stock")
        new_in, restocked = [], []
        for h, v in current.items():
            known, s = prev.get(h), seen.get(h)
            if v["available"]:
                held = isinstance(known, dict) and known.get("available")
                if not held and not (s and s.get("a")):
                    if s and int(s.get("oos", 0)) < LT_RESTOCK_MIN_OOS:
                        log.info("LT newest: %s back after a brief blip (not alerting)", v["title"][:60])
                    elif _lt_cooldown_ok(state, h):
                        (restocked if known else new_in).append((h, v))
                seen[h] = {"a": True, "oos": 0, "t": now, "k": key}
            else:
                # first seen sold out: any later stock is news, so no blip rule
                oos = int(s.get("oos", 0)) + 1 if s else LT_RESTOCK_MIN_OOS
                seen[h] = {"a": False, "oos": oos, "t": now, "k": key}

        merged = {**prev, **current}
        # Taken down (not merely older than the list reaches): forget its stock,
        # so a relisting alerts. Two misses, because lists flicker.
        for h, s in seen.items():
            if s.get("k") != key or h in current:
                continue
            old = merged.get(h)
            if not isinstance(old, dict) or not old.get("pub") or old["pub"] < oldest:
                continue
            s["miss"] = int(s.get("miss", 0)) + 1
            if s["miss"] == 2:
                merged[h] = {**old, "available": False, "listed": False}
                s.update(a=False, oos=LT_RESTOCK_MIN_OOS)
        state[key] = merged

        for group, head, icon in ((new_in, "New In-Stock Product(s)!", "🆕"), (restocked, "Back In Stock!", "✅")):
            if not group:
                continue
            prods = [v for _, v in group]
            _lt_mark_alerted(state, [h for h, _ in group])      # before the sends: other watchers run meanwhile
            tag = "🚨🎉 30th ANNIVERSARY — " if _is_30th(prods) else ("🆕 " if group is new_in else "🔥 ")
            lines = [f"<b>{tag}{headline} — {len(prods)} {head}</b>"] + [_lt_alert_line(v, icon) for v in prods]
            await send_telegram("\n".join(lines), client)
            log_events(key, "new" if group is new_in else "restock", prods)
        await alert_price_changes(key, f"🛍️ {headline}", {h: prev[h] for h in current if h in prev}, current, client)

    for h in [h for h, s in seen.items() if now - float(s.get("t") or 0) > 7 * 86400]:
        del seen[h]
    log.info("LT newest: %s", "; ".join(counts) or "waiting for the full checker's baseline")
    return state


# ─── LITTLE THINGS ME — ONE PIECE (Shopify JSON) ─────────────────────────────

async def check_little_things_onepiece(state: dict, client: httpx.AsyncClient) -> dict:
    """Little Things ME — One Piece TCG. Same Shopify JSON approach as Pokemon."""
    log.info("Checking Little Things (One Piece)...")
    current: dict[str, dict] = {}

    try:
        await asyncio.sleep(random.uniform(1, 3))
        page_num = 1
        while True:
            url = f"{URLS['little_things_onepiece']}&page={page_num}" if page_num > 1 else URLS["little_things_onepiece"]
            resp = await _lt_fetch(url, timeout=25)
            if resp.status_code != 200:
                log.warning("Little Things OP: HTTP %s on page %d", resp.status_code, page_num)
                return state

            products = json.loads(resp.content).get("products", [])
            if not products:
                break

            for p in products:
                handle = p.get("handle", "")
                title = p.get("title", "")
                if not handle or not title or len(title) < 3:
                    continue
                variants = p.get("variants", [{}])
                v = variants[0] if variants else {}
                available = any(var.get("available") for var in variants)
                # Pick the first available variant for cart URLs (fall back to v[0])
                avail_variant = next((var for var in variants if var.get("available")), v)
                variant_id = avail_variant.get("id") or v.get("id")
                price_raw = v.get("price", "0")
                price = f"AED {price_raw}"
                prod_url = f"https://littlethingsme.com/products/{handle}"
                current[handle] = {
                    "title": title,
                    "url": prod_url,
                    "price": price,
                    "available": available,
                    "variant_id": variant_id,
                }

            if len(products) < 250:
                break
            page_num += 1
            await asyncio.sleep(random.uniform(1, 2))

        # Newest-published store-wide feed (mirrors Kinokuniya's KINO_FEED_URL):
        # a One Piece TCG product filed outside the one-piece-tcg collection — or
        # a brand-new listing — appears at the top of /products.json early.
        # check_lt_newest reads that list every minute; only fetch it here when
        # that reader is not getting through.
        feed_ok = False
        if not _lt_newest_fresh(state):
            try:
                fr = await _lt_fetch(LT_FEED_URL, timeout=30)
                if fr.status_code == 200:
                    for fp in json.loads(fr.content).get("products", []):
                        h = fp.get("handle")
                        if h and h not in current and _lt_is_onepiece_tcg(fp.get("title", "")):
                            current[h] = _lt_from_feed(fp)
                    feed_ok = True
                else:
                    log.warning("Little Things OP: newest feed HTTP %s", fr.status_code)
            except Exception as exc:
                log.warning("Little Things OP: newest feed failed: %s", exc)
        # A product seen only in the newest-products feed must not drop out of
        # state when that one request fails, or the next good pass re-announces
        # it as "New In-Stock" (25 Nov 2026: 84 repeats in 48 h).
        if not feed_ok:
            for h, v in (state.get("little_things_onepiece") or {}).items():
                if h not in current and isinstance(v, dict) and v.get("src") == "feed":
                    current[h] = v

        if not current:
            log.warning("Little Things OP: no One Piece products found")
            return state

        log.info("Little Things OP: %d products found", len(current))
        mark_ok(state, "little_things_onepiece")

        prev = state.get("little_things_onepiece", {})
        first_run = len(prev) == 0

        if first_run:
            in_stock = [v for v in current.values() if v["available"]]
            lines = [f"<b>🏴‍☠️ LITTLE THINGS (One Piece) — Monitoring Started ({len(current)} products)</b>"]
            if in_stock:
                lines.append(f"\n✅ <b>In Stock ({len(in_stock)}):</b>")
                for p in in_stock[:20]:
                    lines.append(fmt_product(p))
            else:
                lines.append("\n❌ Nothing currently in stock")
            await send_telegram("\n".join(lines), client)
            log.info("Little Things OP: baseline sent (%d products)", len(current))
        else:
            new_products, restocked, went_oos = [], [], []
            for pid, prod in current.items():
                if prod["available"] and _lt_newest_has(state, pid):
                    continue                    # the newest-list reader handles this one
                if pid not in prev:
                    if prod["available"]:
                        new_products.append(prod)
                elif prod["available"] and not prev[pid]["available"]:
                    restocked.append(prod)
                elif not prod["available"] and prev[pid]["available"]:
                    went_oos.append(prod)

            if new_products:
                lines = [f"<b>🆕 LITTLE THINGS (One Piece) — {len(new_products)} New In-Stock Product(s)!</b>"]
                for p in new_products:
                    lines.append(fmt_product(p))
                await send_telegram("\n".join(lines), client)
                log_events("little_things_onepiece", "new", new_products)
            if restocked:
                lines = [f"<b>🔥 LITTLE THINGS (One Piece) — {len(restocked)} Back In Stock!</b>"]
                for p in restocked:
                    lines.append(fmt_product(p, "✅"))
                await send_telegram("\n".join(lines), client)
            if went_oos:
                log.info("Little Things OP: %d went OOS (not alerting)", len(went_oos))
            await alert_price_changes("little_things_onepiece", "🏴\u200d☠️ LITTLE THINGS (OP)", prev, current, client)
            if not (new_products or restocked):
                log.info("Little Things OP: no changes")

        # Two-miss rule instead of replacing state: a product that drops out of
        # one pass is kept, so its return is not "new" again.
        state["little_things_onepiece"], _ = _age_missing(prev, current) if prev else (current, [])

    except Exception as exc:
        log.error("Little Things OP check failed: %s", exc)

    return state


# ─── "CAN'T READ THIS STORE" NOTES ───────────────────────────────────────────
#
# One note when a store has given no usable read for BLIND_AFTER, one when it has
# been steady again for BLIND_STEADY. Replaces the old FAILING pings, which were
# silenced for the stores that fail most, so Little Things went dark for 20 h
# unannounced (22-23 Dec 2026). A store that lets one check an hour through stays
# "unreadable" rather than flipping back and forth. Amazon is left out on request.

BLIND_AFTER  = int(os.environ.get("BLIND_AFTER", "1800"))
BLIND_STEADY = 1800
BLIND_GAP    = 600          # a longer gap than this between good reads is not steady
BLIND_STORES = {            # store -> success stamps; any one of them counts
    "🛍️ Little Things":     ("little_things", "lt_newest"),
    "🟡 Otakume":           ("otakume",),
    "🅿️ Pinca":             ("pinca",),
    "🧸 Toybox":            ("toybox",),
    "🧸 ELC Toys":          ("elctoys",),
    "📚 Kinokuniya":        ("kinokuniya",),
    "🇦🇪 Virgin Megastore": ("virgin_megastore",),
    "🔎 Virgin hidden listings": ("virgin_watch",),
    "🧩 Colorland Toys":    ("colorland_toys",),
    "📚 Magrudy":           ("magrudy",),
    "🧸 Toy Corner":        ("toycorner",),
    "🧸 Dabdoob":           ("dabdoob",),
    "🎮 Crunch Arcade":     ("cruncharcade",),
    "🏜️ Wadi TCG":          ("waditcg",),
    "🏜️ DunezTCG":          ("duneztcg",),
    "🏜️ Card Capital":      ("cardscapital",),
    "🎲 Bored Game Co":     ("boredgame",),
}


def _ago(seconds: float) -> str:
    m = int(seconds // 60)
    if m < 60:
        return f"{m} min"
    return f"{m // 60} h" if m < 48 * 60 else f"{m // 1440} days"


async def store_health_tick(state: dict, client: httpx.AsyncClient, started: float) -> bool:
    """Send the unreadable / readable-again notes. `started` is when this run
    began, so time spent stopped never counts. Returns True if state changed."""
    now = time.time()
    stamps = state.get("_last_ok") or {}
    blind: dict = state.setdefault("_blind", {})
    gone, back = [], []
    for label, keys in BLIND_STORES.items():
        keys = [k for k in keys if k not in DISABLED_RETAILERS]
        if not keys:
            blind.pop(label, None)
            continue
        last = max(float(stamps.get(k) or 0) for k in keys)
        b = blind.get(label)
        if b is None:
            if now - max(last, started) >= BLIND_AFTER:
                blind[label] = {"since": last or started, "ok_from": 0}
                gone.append((label, last))
        elif last > started and now - last <= BLIND_GAP:
            b["ok_from"] = b.get("ok_from") or now
            if now - b["ok_from"] >= BLIND_STEADY:
                back.append((label, now - float(b.get("since") or now)))
                del blind[label]
        else:
            b["ok_from"] = 0
    if gone:
        lines = [f"<b>🙈 CAN'T READ {len(gone)} STORE(S) — alerts there may be missed</b>"]
        lines += [f"  {label} — " + (f"last read {_ago(now - last)} ago" if last else "no read yet") for label, last in gone]
        lines.append("<i>I keep trying, and I'll tell you when it's steady again.</i>")
        await send_telegram("\n".join(lines), client, forward=False)
    if back:
        lines = [f"<b>👀 READABLE AGAIN — {len(back)} store(s)</b>"]
        lines += [f"  {label} — was out for about {_ago(d)}" for label, d in back]
        await send_telegram("\n".join(lines), client, forward=False)
    return bool(gone or back)


# ─── BROWSER FACTORY ──────────────────────────────────────────────────────────

STEALTH_SCRIPT = """
    Object.defineProperty(navigator, 'webdriver',  { get: () => undefined });
    Object.defineProperty(navigator, 'languages',  { get: () => ['en-GB', 'en'] });
    Object.defineProperty(navigator, 'plugins',    { get: () => [1, 2, 3, 4, 5] });
    Object.defineProperty(navigator, 'platform',   { get: () => 'Win32' });
    window.chrome = { runtime: {}, loadTimes: () => {}, csi: () => {} };
"""

VIEWPORTS = [
    {"width": 1920, "height": 1080},
    {"width": 1440, "height": 900},
    {"width": 1366, "height": 768},
]


async def make_browser_context(browser):
    ctx = await browser.new_context(
        user_agent=random.choice(USER_AGENTS),
        viewport=random.choice(VIEWPORTS),
        locale="en-GB",
        timezone_id="Europe/London",
        java_script_enabled=True,
    )
    await ctx.add_init_script(STEALTH_SCRIPT)
    return ctx


async def launch_headless_browser(pw):
    return await pw.chromium.launch(
        headless=True,
        args=[
            "--no-sandbox",
            "--disable-blink-features=AutomationControlled",
            "--disable-dev-shm-usage",
            "--disable-accelerated-2d-canvas",
            "--no-first-run",
            "--no-zygote",
            "--disable-gpu",
        ],
    )


# ─── MONITOR LOOP ─────────────────────────────────────────────────────────────

BROWSER_REFRESH_INTERVAL = 3_600  # Rotate browser context every hour


async def monitor_loop(client: httpx.AsyncClient, browser, headless_browser, pw) -> None:
    """The core monitoring loop — runs until cancelled."""
    state = load_state()

    # QUIET RESTARTS (was: wipe every site's state so all baselines re-send).
    # Wiping meant a redeploy near drop time buried the one alert that mattered
    # under a dozen baseline walls, AND folded anything that changed while we
    # were down silently into the new baseline. State now persists on the
    # volume, so a restart resumes diffing where it left off.
    # Set REBASELINE=true to force the old full-resend behaviour once.
    if os.environ.get("REBASELINE", "").lower() == "true":
        log.warning("REBASELINE=true — wiping all retailer state, full baselines will re-send")
        for k in ("otakume", "virgin_megastore", "virgin_megastore_onepiece",
                  "legends_own_the_game", "colorland_toys", "magrudy", "zgames",
                  "geekay", "little_things", "little_things_onepiece", "toycorner",
                  "kinokuniya", "kinokuniya_event", "elctoys"):
            state[k] = {}
        state["_colorland_startup_sent"] = False
        state["_toycorner_startup_sent"] = False
    else:
        kept = {k: len(v) for k, v in state.items()
                if isinstance(v, dict) and v and not k.startswith("_")}
        log.info("Quiet restart — resuming with existing state: %s", kept or "(empty, will baseline)")
        # These two already gate their own startup summary on a session flag;
        # leave the flags set so a restart doesn't re-send their summaries.
        state.setdefault("_colorland_startup_sent", bool(state.get("colorland_toys")))
        state.setdefault("_toycorner_startup_sent", bool(state.get("toycorner")))

    # ── Status board ──────────────────────────────────────────────────────────
    # One Telegram message that gets edited after each check
    CHECK_STATUS: dict[str, dict] = {
        "otakume":              {"label": "🟡 Otakume",              "ok": None, "time": ""},
        "virgin_megastore":     {"label": "🇦🇪 Virgin Megastore",    "ok": None, "time": ""},
        "virgin_megastore_onepiece": {"label": "🏴‍☠️ Virgin Megastore (OP)", "ok": None, "time": ""},
        "legends_own_the_game": {"label": "🎴 Legends Own The Game", "ok": None, "time": ""},
        "colorland_toys":       {"label": "🧩 Colorland Toys",       "ok": None, "time": ""},
        "magrudy":              {"label": "📚 Magrudy",               "ok": None, "time": ""},
        "zgames":               {"label": "🕹️ ZGames",               "ok": None, "time": ""},
        "geekay":               {"label": "🛒 Geekay",               "ok": None, "time": ""},
        "little_things":        {"label": "🛍️ Little Things",        "ok": None, "time": ""},
        "little_things_onepiece": {"label": "🏴‍☠️ Little Things (OP)", "ok": None, "time": ""},
        "lt_newest":            {"label": "🆕 Little Things newest list", "ok": None, "time": ""},
        "toycorner":            {"label": "🧸 Toy Corner",            "ok": None, "time": ""},
        "kinokuniya":           {"label": "📚 Kinokuniya",            "ok": None, "time": ""},
        "elctoys":              {"label": "🧸 ELC Toys",              "ok": None, "time": ""},
        "virgin_sitemap":       {"label": "🗺️ Virgin Sitemap Watch",  "ok": None, "time": ""},
        "virgin_watch":         {"label": "🔎 Virgin Hidden Listings", "ok": None, "time": ""},
        "littlethings_backend": {"label": "🗺️ Little Things Backend", "ok": None, "time": ""},
        "amazon_ae":            {"label": "📦 Amazon.ae",             "ok": None, "time": ""},
        "pinca":                {"label": "🅿️ Pinca",                 "ok": None, "time": ""},
        "toybox":               {"label": "🧸 Toybox",                "ok": None, "time": ""},
        "amazon_onepiece":     {"label": "🏴‍☠️ Amazon (OP)",      "ok": None, "time": ""},
        "dabdoob":              {"label": "🧸 Dabdoob",               "ok": None, "time": ""},
        "cruncharcade":         {"label": "🎮 Crunch Arcade",          "ok": None, "time": ""},
        "waditcg":              {"label": "🏜️ Wadi TCG",               "ok": None, "time": ""},
        "duneztcg":             {"label": "🏜️ DunezTCG",               "ok": None, "time": ""},
        "cardscapital":         {"label": "🏜️ Card Capital",           "ok": None, "time": ""},
        "boredgame":            {"label": "🎲 Bored Game Co",          "ok": None, "time": ""},
        "legends_onepiece":     {"label": "🏴‍☠️ Legends (OP)",      "ok": None, "time": ""},
        "otakume_onepiece":     {"label": "🏴‍☠️ Otakume (OP)",      "ok": None, "time": ""},
    }
    # Lorcana watchers — added to the board (shown ⏳ until 7am BST go-live).
    for _sk, _fn, _label in LORCANA_CHECKS:
        CHECK_STATUS[_sk] = {"label": _label, "ok": None, "time": ""}

    status_msg_id: int | None = state.get("status_msg_id")

    HEADLESS_SITES = {"otakume", "virgin_megastore", "virgin_megastore_onepiece", "legends_own_the_game", "colorland_toys", "magrudy", "zgames", "little_things", "little_things_onepiece", "lt_newest", "toycorner", "kinokuniya", "elctoys", "virgin_sitemap", "littlethings_backend", "amazon_ae", "pinca", "toybox", "otakume_onepiece", "legends_onepiece", "amazon_onepiece", "dabdoob", "cruncharcade"}
    HEADLESS_SITES |= {sk for sk, _fn, _lbl in LORCANA_CHECKS}
    HEADED_SITES = set()  # empty — Geekay uses its own Chrome instance, not the headed batch

    def _fmt_status() -> str:
        lines = ["<b>📊 UAE Monitor Status</b>"]
        lines.append("\n<b>⚡ Every 1 min (headless)</b>")
        for k, v in CHECK_STATUS.items():
            if k in HEADLESS_SITES and k not in DISABLED_RETAILERS:
                icon = "✅" if v["ok"] is True else ("❌" if v["ok"] is False else "⏳")
                t    = f" <i>({v['time']})</i>" if v["time"] else ""
                lines.append(f"{icon} {v['label']}{t}")
        # Geekay standalone
        gk = CHECK_STATUS.get("geekay", {})
        icon = "✅" if gk.get("ok") is True else ("❌" if gk.get("ok") is False else "⏳")
        t = f" <i>({gk['time']})</i>" if gk.get("time") else ""
        lines.append(f"\n<b>🖥️ Standalone (own Chrome)</b>")
        lines.append(f"{icon} {gk['label']}{t}")
        return "\n".join(lines)

    last_status_text = ""

    async def _push_status() -> None:
        # Skip unchanged boards: every redundant edit counts toward Telegram's
        # per-chat rate limit, and a 429 there would delay a real stock alert.
        nonlocal status_msg_id, last_status_text
        text = _fmt_status()
        if status_msg_id:
            if text == last_status_text:
                return
            if await edit_telegram(status_msg_id, text, client):
                last_status_text = text
        else:
            status_msg_id = await send_telegram(text, client)
            state["status_msg_id"] = status_msg_id
            save_state(state)

    def _mark(site: str, ok: bool) -> None:
        CHECK_STATUS[site]["ok"]   = ok
        CHECK_STATUS[site]["time"] = time.strftime("%H:%M")

    # ── Error tracking — alert on repeated failures ──────────────────────────
    FAIL_COUNTS: dict[str, int] = {}      # consecutive failures per site
    FAIL_ALERTED: dict[str, bool] = {}    # whether we already sent an alert
    # A site that fails, gets one check through, then fails again used to ping
    # FAILING on every cycle (30 pings on 9 Oct). It now has to stay healthy
    # for FAIL_REARM_AFTER seconds before it can ping again.
    FAIL_REARM_AFTER = 1800
    LAST_FAIL_AT: dict[str, float] = {}

    async def _track_failure(site: str, error_msg: str) -> None:
        FAIL_COUNTS[site] = FAIL_COUNTS.get(site, 0) + 1
        LAST_FAIL_AT[site] = time.monotonic()
        if FAIL_COUNTS[site] >= 3 and not FAIL_ALERTED.get(site):
            # Log only: Telegram hears about it from store_health_tick.
            log.warning("%s: %d consecutive failures (%s)", site, FAIL_COUNTS[site], error_msg[:120])
            FAIL_ALERTED[site] = True

    def _track_success(site: str) -> None:
        if FAIL_COUNTS.get(site, 0) > 0:
            log.info("%s: recovered after %d failures", site, FAIL_COUNTS[site])
        FAIL_COUNTS[site] = 0
        if time.monotonic() - LAST_FAIL_AT.get(site, -1e9) >= FAIL_REARM_AFTER:
            FAIL_ALERTED[site] = False

    # ── Timers ────────────────────────────────────────────────────────────────
    last_otakume = 0.0
    last_virgin = last_virgin_op = last_legends = last_colorland = last_magrudy = last_zgames = last_geekay = last_little_things = last_little_things_op = last_toycorner = last_kinokuniya = last_kinokuniya_event = last_elctoys = last_kino_discovery = last_virgin_sitemap = last_lt_backend = last_amazon = last_pinca = last_toybox = last_onepiece = last_dabdoob = last_cruncharcade = last_waditcg = last_boredgame = 0.0
    last_lorcana: dict[str, float] = {}   # per-Lorcana-watcher timers
    lorcana_announced = False             # one-time "Lorcana now live" banner
    last_ctx_refresh = 0.0

    headless_context = await make_browser_context(headless_browser)

    # Post initial (all-pending) status board
    await _push_status()

    # ── Little Things runs on its OWN loop ───────────────────────────────────
    # It used to run at the top of this loop, which also awaits a gather of slow
    # checks (Amazon, Dabdoob, browsers) and then sleeps 10 s, so the "every
    # 30 s" check really ran every 47 s median and up to 141 s apart (28 Sep
    # 2026, 7 h of logs). A drop can sell out in that gap. This loop is
    # independent, so nothing else can delay it.
    async def _little_things_loop() -> None:
        nonlocal state
        last_lt = last_lt_op = last_30th = last_push = 0.0
        while True:
            try:
                ran = False
                t = time.monotonic()
                if "little_things" not in DISABLED_RETAILERS and t - last_lt >= LT_MAIN_INTERVAL:
                    last_lt = t
                    try:
                        state = await check_little_things(state, client)
                        # A refused pass returns state unchanged, so judge by the
                        # last real read, never by "state has products".
                        ok = not check_is_stale(state, "little_things", LT_MAIN_INTERVAL)
                        _mark("little_things", ok)
                        if ok:
                            _track_success("little_things")
                        else:
                            await _track_failure("little_things", "no usable read")
                    except Exception as exc:
                        log.error("Little Things check failed: %s", exc)
                        _mark("little_things", False)
                        await _track_failure("little_things", str(exc))
                    save_state(state)
                    ran = True

                t = time.monotonic()
                if "little_things_onepiece" not in DISABLED_RETAILERS and t - last_lt_op >= LT_OP_INTERVAL:
                    last_lt_op = t
                    try:
                        state = await check_little_things_onepiece(state, client)
                        ok = not check_is_stale(state, "little_things_onepiece", LT_OP_INTERVAL)
                        _mark("little_things_onepiece", ok)
                        if ok:
                            _track_success("little_things_onepiece")
                        else:
                            await _track_failure("little_things_onepiece", "no usable read")
                    except Exception as exc:
                        log.error("Little Things OP check failed: %s", exc)
                        _mark("little_things_onepiece", False)
                        await _track_failure("little_things_onepiece", str(exc))
                    save_state(state)
                    ran = True

                if ran and time.monotonic() - last_push >= 60:
                    last_push = time.monotonic()
                    await _push_status()

                t = time.monotonic()
                # The newest-list reader covers 30th items every minute; polling
                # this collection every 15 s was ~240 mostly refused requests an hour.
                lt30_every = (LT_30TH_EMPTY_INTERVAL if _lt_newest_fresh(state) or not state.get("lt_30th")
                              else max(60, INTERVALS.get("lt_30th", LT_30TH_INTERVAL)))
                if "lt_30th" not in DISABLED_RETAILERS and t - last_30th >= lt30_every:
                    last_30th = t
                    state, changed = await check_lt_30th(state, client)
                    if changed:
                        save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Little Things loop error: %s", exc)
            await asyncio.sleep(2)

    lt_task = asyncio.create_task(_little_things_loop())

    async def _lt_newest_loop() -> None:
        nonlocal state
        while True:
            try:
                if "lt_newest" not in DISABLED_RETAILERS and "little_things" not in DISABLED_RETAILERS:
                    state = await check_lt_newest(state, client)
                    _mark("lt_newest", _lt_newest_fresh(state))
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("LT newest loop error: %s", exc)
            await asyncio.sleep(_lt_newest_wait())

    lt_newest_task = asyncio.create_task(_lt_newest_loop())

    async def _store_health_loop() -> None:
        started = time.time()
        while True:
            await asyncio.sleep(60)
            try:
                if await store_health_tick(state, client, started):
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Store health loop error: %s", exc)

    health_task = asyncio.create_task(_store_health_loop())

    # ── Kinokuniya runs on its OWN loop too, every 60 s ───────────────────────
    # In the shared gather a 60 s interval would really be 50-140 s, and its
    # half-hourly full search (~60-90 s) would hold every other retailer up.
    async def _kinokuniya_loop() -> None:
        nonlocal state
        while True:
            t0 = time.monotonic()
            try:
                if "kinokuniya" not in DISABLED_RETAILERS:
                    state = await check_kinokuniya(state, client)
                    ok = not check_is_stale(state, "kinokuniya", KINO_INTERVAL)
                    _mark("kinokuniya", ok)
                    if ok:
                        _track_success("kinokuniya")
                    else:
                        await _track_failure("kinokuniya", "check completed but returned no usable data (site may be blind)")
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Kinokuniya loop error: %s", exc)
            await asyncio.sleep(max(5.0, _kino_interval() - (time.monotonic() - t0)))

    kino_task = asyncio.create_task(_kinokuniya_loop())

    # ── Virgin hidden-listing watch: its own 60 s loop + a slower discovery loop
    # (discovery takes ~1-2 min of paced probes; it must not delay the watch).
    async def _virgin_watch_loop() -> None:
        nonlocal state
        while True:
            t0 = time.monotonic()
            try:
                if "virgin_watch" not in DISABLED_RETAILERS:
                    state = await check_virgin_watch(state, client)
                    ok = not check_is_stale(state, "virgin_watch", VIRGIN_WATCH_INTERVAL)
                    _mark("virgin_watch", ok)
                    if ok:
                        _track_success("virgin_watch")
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Virgin watch loop error: %s", exc)
            await asyncio.sleep(max(5.0, VIRGIN_WATCH_INTERVAL - (time.monotonic() - t0)))

    async def _virgin_discover_loop() -> None:
        nonlocal state
        await asyncio.sleep(90)                  # let the boot burst and first watch pass finish
        while True:
            t0 = time.monotonic()
            try:
                if "virgin_watch" not in DISABLED_RETAILERS:
                    state = await discover_virgin_codes(state, client)
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Virgin discovery loop error: %s", exc)
            await asyncio.sleep(max(60.0, VIRGIN_DISCOVER_EVERY - (time.monotonic() - t0)))


    # Paced per-product stores (each pass ~1 min of polite page reads) on their
    # own loop so they never stall the main gather.
    async def _paced_stores_loop() -> None:
        nonlocal state
        await asyncio.sleep(20)
        last: dict[str, float] = {"cardscap_discovery": time.monotonic() - CARDSCAP_DISCOVER_EVERY + 120}
        while True:
            for key, fn, every in (("cruncharcade", check_cruncharcade, INTERVALS.get("cruncharcade", 150)),
                                   ("duneztcg", check_duneztcg, INTERVALS.get("duneztcg", 180)),
                                   ("cardscapital", check_cardscapital, INTERVALS.get("cardscapital", 240)),
                                   ("cardscap_discovery", discover_cardscapital, CARDSCAP_DISCOVER_EVERY)):
                if key == "cardscap_discovery":
                    # one loop for ALL Card Capital traffic: a check and a scan never overlap
                    due = (time.monotonic() - last.get(key, 0.0) >= every
                           or (state.get("_cardscap_meta") or {}).get("discover_now"))
                    spaced = time.monotonic() - last.get("cardscapital", 0.0) >= 90
                    if "cardscapital" in DISABLED_RETAILERS or not due or not spaced:
                        continue
                    last[key] = time.monotonic()
                    try:
                        state = await fn(state, client)
                        save_state(state)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        log.error("Card Capital discovery error: %s", exc)
                    continue
                if key in DISABLED_RETAILERS or time.monotonic() - last.get(key, 0.0) < every:
                    continue
                last[key] = time.monotonic()
                try:
                    state = await fn(state, client)
                    ok = not check_is_stale(state, key, every)
                    _mark(key, ok)
                    if ok:
                        _track_success(key)
                    save_state(state)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.error("%s loop error: %s", key, exc)
            await asyncio.sleep(10)

    paced_stores_task = asyncio.create_task(_paced_stores_loop())
    virgin_watch_task = asyncio.create_task(_virgin_watch_loop())
    virgin_discover_task = asyncio.create_task(_virgin_discover_loop())
    probe_task = asyncio.create_task(run_block_probe(state))   # one-off diagnostic, see PROBE_ID

    # ── 30th Elite Trainer Box alarm: repeats until "ok" or sold out ──────────
    async def _etb_alarm_loop() -> None:
        nonlocal state
        while True:
            try:
                if await etb_alarm_tick(state, client):
                    save_state(state)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("ETB alarm loop error: %s", exc)
            await asyncio.sleep(15)

    etb_task = asyncio.create_task(_etb_alarm_loop())

    try:
        while True:
            now = time.monotonic()
            HEARTBEAT["last"] = now          # feed the watchdog

            # ── Rotate browser context hourly ──────────────────────────────
            # The relaunch path must be wrapped too: if the patchright driver
            # itself is dead (not just the browser), launch_headless_browser
            # or the second new_context call will raise the same error. Let
            # that propagate and the watchdog fires "Monitor crashed!".
            if now - last_ctx_refresh >= BROWSER_REFRESH_INTERVAL:
                try:
                    await headless_context.close()
                except Exception:
                    pass
                try:
                    headless_context = await make_browser_context(headless_browser)
                    last_ctx_refresh = now
                    log.info("Browser context rotated")
                except Exception as exc:
                    log.warning("new_context failed (%s); relaunching headless browser", exc)
                    try:
                        await headless_browser.close()
                    except Exception:
                        pass
                    try:
                        headless_browser = await launch_headless_browser(pw)
                        headless_context = await make_browser_context(headless_browser)
                        last_ctx_refresh = now
                        log.info("Headless browser relaunched and context created")
                    except Exception as exc2:
                        # Driver is likely dead too; skip rotation and retry next hour.
                        # Headless-context checks will fail until then, but the loop
                        # survives — no watchdog crash alert.
                        log.error("Browser relaunch failed: %s; will retry next rotation", exc2)
                        last_ctx_refresh = now

            # Little Things (Pokemon, One Piece, 30th Anniversary) runs on its
            # own loop — see _little_things_loop above.

            # ════ BATCH 1: HEADLESS / HTTP — run concurrently ════════════
            # These don't need a visible browser, safe to run in parallel

            headless_tasks = []

            if "otakume" not in DISABLED_RETAILERS and now - last_otakume >= INTERVALS["otakume"]:
                headless_tasks.append(("otakume", check_otakume(state, client)))
                last_otakume = now

            if "virgin_megastore" not in DISABLED_RETAILERS and now - last_virgin >= INTERVALS["virgin_megastore"]:
                headless_tasks.append(("virgin_megastore", check_virgin_megastore(state, client)))
                last_virgin = now

            if "virgin_megastore_onepiece" not in DISABLED_RETAILERS and now - last_virgin_op >= INTERVALS.get("virgin_megastore_onepiece", 60):
                headless_tasks.append(("virgin_megastore_onepiece", check_virgin_megastore_onepiece(state, client)))
                last_virgin_op = now

            if "legends_own_the_game" not in DISABLED_RETAILERS and now - last_legends >= INTERVALS["legends_own_the_game"]:
                headless_tasks.append(("legends_own_the_game", check_legends_own_the_game(state, client)))
                last_legends = now

            if "colorland_toys" not in DISABLED_RETAILERS and now - last_colorland >= INTERVALS.get("colorland_toys", 180):
                headless_tasks.append(("colorland_toys", check_colorland_toys(state, client)))
                last_colorland = now

            if "magrudy" not in DISABLED_RETAILERS and now - last_magrudy >= INTERVALS.get("magrudy", 180):
                headless_tasks.append(("magrudy", check_magrudy(state, client)))
                last_magrudy = now

            if "zgames" not in DISABLED_RETAILERS and now - last_zgames >= INTERVALS.get("zgames", 180):
                headless_tasks.append(("zgames", check_zgames(state, client, headless_context)))
                last_zgames = now

            if "toycorner" not in DISABLED_RETAILERS and now - last_toycorner >= INTERVALS.get("toycorner", 180):
                headless_tasks.append(("toycorner", check_toycorner(state, client)))
                last_toycorner = now

            # Kinokuniya runs on its own 60 s loop — see _kinokuniya_loop above.

            # Kinokuniya event pages retired (site moved to kinokuniya.ae).

            if "elctoys" not in DISABLED_RETAILERS and now - last_elctoys >= INTERVALS.get("elctoys", 120):
                headless_tasks.append(("elctoys", check_elctoys(state, client)))
                last_elctoys = now

            if "virgin_sitemap" not in DISABLED_RETAILERS and now - last_virgin_sitemap >= INTERVALS.get("virgin_sitemap", 600):
                headless_tasks.append(("virgin_sitemap", check_virgin_sitemap(state, client)))
                last_virgin_sitemap = now

            if "littlethings_backend" not in DISABLED_RETAILERS and now - last_lt_backend >= INTERVALS.get("littlethings_backend", 600):
                headless_tasks.append(("littlethings_backend", check_littlethings_backend(state, client)))
                last_lt_backend = now

            if "amazon_ae" not in DISABLED_RETAILERS and now - last_amazon >= INTERVALS.get("amazon_ae", 600):
                headless_tasks.append(("amazon_ae", check_amazon_ae(state, client)))
                last_amazon = now

            if "pinca" not in DISABLED_RETAILERS and now - last_pinca >= INTERVALS.get("pinca", 120):
                headless_tasks.append(("pinca", check_pinca(state, client)))
                last_pinca = now

            if "toybox" not in DISABLED_RETAILERS and now - last_toybox >= INTERVALS.get("toybox", 120):
                headless_tasks.append(("toybox", check_toybox(state, client)))
                last_toybox = now

            if "dabdoob" not in DISABLED_RETAILERS and now - last_dabdoob >= INTERVALS.get("dabdoob", 600):
                headless_tasks.append(("dabdoob", check_dabdoob(state, client)))
                last_dabdoob = now

            # Crunch Arcade runs on _paced_stores_loop (14 category pages a pass).

            if "waditcg" not in DISABLED_RETAILERS and now - last_waditcg >= INTERVALS.get("waditcg", 120):
                headless_tasks.append(("waditcg", check_waditcg(state, client)))
                last_waditcg = now

            if "boredgame" not in DISABLED_RETAILERS and now - last_boredgame >= INTERVALS.get("boredgame", 120):
                headless_tasks.append(("boredgame", check_boredgame(state, client)))
                last_boredgame = now

            # DunezTCG and Card Capital run on their own loop (_paced_stores_loop):
            # their paced passes take ~1 min and would stall this gather.

            if now - last_onepiece >= INTERVALS.get("onepiece", 180):
                last_onepiece = now
                for _k, _fn in (("otakume_onepiece", check_otakume_onepiece),
                                ("legends_onepiece", check_legends_onepiece),
                                ("amazon_onepiece",  check_amazon_onepiece)):
                    if _k not in DISABLED_RETAILERS:
                        headless_tasks.append((_k, _fn(state, client)))

            # ── Lorcana watchers — dormant until 7am BST go-live, then every 2 min ──
            if lorcana_active():
                if not lorcana_announced and not state.get("_lorcana_announced"):
                    await send_telegram(
                        "<b>🃏 LORCANA WATCH IS NOW LIVE</b>\n\n"
                        "Now watching all UAE retailers for Disney Lorcana. "
                        "You'll get an alert the moment products appear or restock.",
                        client,
                    )
                    lorcana_announced = True
                    state["_lorcana_announced"] = True
                    save_state(state)
                for _sk, _fn, _label in LORCANA_CHECKS:
                    if _sk not in DISABLED_RETAILERS and now - last_lorcana.get(_sk, 0.0) >= INTERVALS.get("lorcana", 120):
                        headless_tasks.append((_sk, _fn(state, client)))
                        last_lorcana[_sk] = now

            if headless_tasks:
                log.info("Running %d headless checks concurrently...", len(headless_tasks))
                results = await asyncio.gather(*[t[1] for t in headless_tasks], return_exceptions=True)
                for (site_name, _), result in zip(headless_tasks, results):
                    if isinstance(result, Exception):
                        log.error("%s concurrent check failed: %s", site_name, result)
                        _mark(site_name, False)
                        await _track_failure(site_name, str(result))
                    else:
                        state = result
                        # Lorcana watchers are healthy once they've run once, even
                        # with 0 products (armed-but-empty is a valid state).
                        if site_name.endswith("_lorcana"):
                            ok = bool(state.get(f"_{site_name}_started"))
                        else:
                            # Honest health: did this site actually complete a
                            # check recently? A blind site (dead filter, 403,
                            # empty parse) stops refreshing its _last_ok stamp
                            # and correctly flips to ❌ instead of showing a
                            # stale ✅ forever.
                            ok = not check_is_stale(
                                state, site_name,
                                INTERVALS.get(site_name, 120),
                            )
                        _mark(site_name, ok)
                        if ok:
                            _track_success(site_name)
                        else:
                            await _track_failure(site_name, "check completed but returned no usable data (site may be blind)")
                save_state(state)
                await _push_status()

            # Geekay — uses its own real Chrome instance (bypasses Cloudflare)
            # Geekay disabled temporarily (returning 0 products after first check)
            # if now - last_geekay >= INTERVALS.get("geekay", 120):
            #     try:
            #         state = await check_geekay(state, client)
            #         _mark("geekay", bool(state.get("geekay")))
            #         _track_success("geekay")
            #     except Exception as exc:
            #         log.error("Geekay check failed: %s", exc)
            #         _mark("geekay", False)
            #         await _track_failure("geekay", str(exc))
            #     save_state(state)
            #     last_geekay = now
            #     await _push_status()

            await asyncio.sleep(10)

    except asyncio.CancelledError:
        log.info("Monitor loop cancelled")
    finally:
        lt_task.cancel()
        lt_newest_task.cancel()
        health_task.cancel()
        kino_task.cancel()
        probe_task.cancel()
        etb_task.cancel()
        virgin_watch_task.cancel()
        virgin_discover_task.cancel()
        paced_stores_task.cancel()
        try:
            await headless_context.close()
        except Exception:
            pass


# ─── TELEGRAM COMMAND LISTENER ────────────────────────────────────────────────

async def telegram_listener(client: httpx.AsyncClient, browser, headless_browser, pw) -> None:
    """
    Listens for Telegram messages from the authorised chat.
    Responds to:
      start — begin monitoring
      stop  — pause monitoring
      status — report current state
    """
    # holder["task"] is the live monitor task. The watchdog mutates this when it
    # self-heals, so both sides always see the current task.
    holder: dict = {"task": None}
    watchdog_task: asyncio.Task | None = None

    def _spawn_monitor() -> asyncio.Task:
        return asyncio.create_task(monitor_loop(client, browser, headless_browser, pw))

    # Skip any messages that arrived before the script started
    updates = await poll_telegram(0, client)
    offset  = (updates[-1]["update_id"] + 1) if updates else 0
    log.info("Telegram listener ready (skipped %d old message(s))", len(updates))

    # AUTO-START (default on). Previously a Railway redeploy / OOM-kill / host
    # migration left the monitor dead until a human noticed one Telegram message
    # and replied "start" — the single biggest blind window in the system.
    # Set AUTO_START=false to go back to manual start.
    auto_start = os.environ.get("AUTO_START", "true").lower() != "false"

    if auto_start:
        HEARTBEAT["last"] = 0.0
        holder["task"] = _spawn_monitor()
        watchdog_task  = asyncio.create_task(run_watchdog(holder, client, _spawn_monitor))
        log.info("Auto-started monitoring on boot")
        await send_telegram(
            "🤖 <b>UAE Pokemon TCG Monitor is online.</b>\n\n"
            "▶️ Monitoring <b>auto-started</b>.\n"
            "Send <code>stop</code> to pause, <code>status</code> for a snapshot.",
            client,
        )
    else:
        await send_telegram(
            "🤖 <b>UAE Pokemon TCG Monitor is online.</b>\n\nSend <code>start</code> to begin monitoring.",
            client,
        )

    while True:
        updates = await poll_telegram(offset, client)

        for upd in updates:
            offset = upd["update_id"] + 1

            msg     = upd.get("message", {})
            chat_id = str(msg.get("chat", {}).get("id", ""))
            text    = msg.get("text", "").strip().lower()

            # Only accept commands from the authorised user
            if chat_id != str(TELEGRAM_CHAT_ID):
                continue

            log.info("Telegram command received: %r", text)

            if text == "start":
                if holder["task"] and not holder["task"].done():
                    await send_telegram("⚠️ Monitor is already running.", client)
                else:
                    HEARTBEAT["last"] = 0.0   # reset before new run
                    holder["task"] = _spawn_monitor()
                    watchdog_task  = asyncio.create_task(run_watchdog(holder, client, _spawn_monitor))
                    await send_telegram(
                        "✅ <b>UAE Retailer Monitor started!</b>\n\n"
                        f"📚 Kinokuniya (kinokuniya.ae): every {KINO_INTERVAL}s\n"
                        f"📦 Amazon.ae: every {INTERVALS.get('amazon_ae', 600) // 60} min\n"
                        f"🇦🇪 Virgin Megastore: every {INTERVALS['virgin_megastore'] // 60} min\n"
                        f"🧩 Colorland Toys: every {INTERVALS['colorland_toys'] // 60} min\n"
                        f"📚 Magrudy: every {INTERVALS['magrudy'] // 60} min\n"
                        f"🧸 Toy Corner: every {INTERVALS.get('toycorner', 180) // 60} min\n"
                        f"🧸 Dabdoob: every {INTERVALS.get('dabdoob', 600) // 60} min\n"
                        f"🏴‍☠️ One Piece (Amazon/Virgin): every {INTERVALS.get('onepiece', 180) // 60} min\n"
                        f"🃏 Lorcana ({sum(1 for c in LORCANA_CHECKS if c[0] not in DISABLED_RETAILERS)} stores): every {INTERVALS.get('lorcana', 120) // 60} min\n\n"
                        f"🛍️ Little Things newest list: every {LT_NEWEST_INTERVAL}s\n"
                        "🟡 Otakume, Pinca, Toybox, ELC: every 2 min when they let the bot in\n\n"
                        + "Send <code>stop</code> to pause.",
                        client,
                    )
                    log.info("Monitor started via Telegram")

            elif text in ETB_ALARM_ACK_WORDS:
                _ETB_ALARM["ack_at"] = time.time()
                await send_telegram(
                    "👍 <b>Got it.</b> Elite Trainer Box alarm silenced for what's in stock now. "
                    "A fresh restock will set it off again.", client)
                log.info("ETB alarm acknowledged via Telegram")

            elif text == "stop":
                if not holder["task"] or holder["task"].done():
                    await send_telegram("⚠️ Monitor is not running.", client)
                else:
                    holder["task"].cancel()
                    if watchdog_task and not watchdog_task.done():
                        watchdog_task.cancel()
                    await asyncio.sleep(1)
                    await send_telegram("🛑 <b>Monitor stopped.</b>\n\nSend <code>start</code> to resume.", client)
                    log.info("Monitor stopped via Telegram")

            elif text == "status":
                running = holder["task"] and not holder["task"].done()
                icon    = "🟢 Running" if running else "🔴 Stopped"
                snap    = load_state()
                lines   = [f"<b>Status:</b> {icon}", ""]
                last_ok = snap.get("_last_ok") or {}
                now_ts  = time.time()
                for key, label in RETAILER_LABELS.items():
                    tracked = snap.get(key)
                    if tracked is None:
                        continue
                    stamp = last_ok.get(key)
                    if stamp is None:
                        mark = "⏳"
                        age  = "no check yet"
                    else:
                        stale = (now_ts - stamp) > max(3 * INTERVALS.get(key, 120), 300)
                        mark  = "❌" if stale else "✅"
                        age   = f"{int((now_ts - stamp) // 60)}m ago"
                    n_in = sum(1 for v in (tracked or {}).values()
                               if isinstance(v, dict) and v.get("available"))
                    lines.append(f"{mark} {label} — {n_in} in stock <i>({age})</i>")
                lines.append("\nSend <code>stock</code> for the full in-stock list.")
                await send_telegram("\n".join(lines), client)

            elif text.split()[0] in ("recent", "events", "history") if text else False:
                # Ground truth of what actually alerted: the append-only event log
                # on the volume (new / restock / price_drop per retailer).
                try:
                    n = int(text.split()[1]) if len(text.split()) > 1 else 20
                except ValueError:
                    n = 20
                n = max(1, min(n, 60))
                try:
                    tail = EVENTS_FILE.read_text().strip().split("\n")[-n:] if EVENTS_FILE.exists() else []
                except Exception:
                    tail = []
                if not tail:
                    await send_telegram("No events recorded yet.", client)
                else:
                    icons = {"new": "🆕", "restock": "🟢", "price_drop": "💰", "oos": "🔴"}
                    lines = [f"<b>🕘 LAST {len(tail)} EVENT(S)</b>"]
                    for raw in reversed(tail):
                        try:
                            ev = json.loads(raw)
                        except Exception:
                            continue
                        ts = (ev.get("ts") or "")[:16].replace("T", " ")
                        site = RETAILER_LABELS.get(ev.get("site", ""), ev.get("site", "?"))
                        ic = icons.get(ev.get("kind"), "•")
                        title = (ev.get("title") or "")[:60]
                        price = ev.get("price") or ""
                        url = ev.get("url") or ""
                        item = f'<a href="{url}">{title}</a>' if url else title
                        lines.append(f"{ic} <i>{ts}</i> {site}\n     {item} {price}")
                    await send_telegram("\n".join(lines), client)

            elif text in ("stock", "instock", "in stock"):
                # On-demand snapshot. Baselines no longer auto-resend on restart
                # (they buried real alerts), so this is how you ask "what's in
                # stock right now". Reads persisted state — no refetching.
                snap  = load_state()
                lines = ["<b>📦 CURRENTLY IN STOCK</b>"]
                total = 0
                for key, label in RETAILER_LABELS.items():
                    items = [v for v in (snap.get(key) or {}).values()
                             if isinstance(v, dict) and v.get("available")]
                    if not items:
                        continue
                    total += len(items)
                    lines.append(f"\n<b>{label}</b> ({len(items)})")
                    for p in items[:15]:
                        lines.append(fmt_product(p))
                        vid = p.get("variant_id")
                        cart = CART_HOSTS.get(key)
                        if vid and cart:
                            lines.append(f'  <a href="https://{cart}/cart/{vid}:1">🛒 Tap to checkout</a>')
                    if len(items) > 15:
                        lines.append(f"  ...and {len(items) - 15} more")
                if not total:
                    lines.append("\nNothing in stock right now.")
                else:
                    lines.insert(1, f"<i>{total} product(s) across all retailers</i>")
                await send_telegram("\n".join(lines), client)

            else:
                await send_telegram(
                    "Commands:\n"
                    "  <code>start</code>  — begin monitoring\n"
                    "  <code>stop</code>   — pause monitoring\n"
                    "  <code>status</code> — health of every retailer\n"
                    "  <code>stock</code>  — everything in stock right now\n"
                    "  <code>recent</code> — last 20 alerts that fired (recent 50 for more)",
                    client,
                )


# ─── MAIN ─────────────────────────────────────────────────────────────────────

# ─── PER-HOST BACKOFF ────────────────────────────────────────────────────────
#
# 9 Oct 2026, ~06:00 UTC: Shopify began answering Railway's IP with HTTP 429
# across littlethingsme.com, otakume.com, pinca.ae and toybox.ae at once (zero
# 429s on 2-8 Oct at the same pace). Every checker just skipped the pass and
# tried again on its normal timer, so the limit never lifted: Little Things
# completed 23% of its checks and the FAILING pings repeated all day.
#
# This transport sits under the shared httpx client. When a host answers 429
# it is left alone for a growing interval (or the server's Retry-After if
# longer); requests to it in that window get a local 429 without touching the
# network, which the checkers already treat as "skip this pass". Any success
# resets the interval. Telegram is exempt so alerts are never held back.

BACKOFF_STEPS  = (30, 60, 120, 300)        # seconds; last value repeats
BACKOFF_EXEMPT = ("api.telegram.org",)
_HOST_BACKOFF: dict[str, dict] = {}


def _backoff_until(host: str) -> float:
    return float(_HOST_BACKOFF.get(host, {}).get("until", 0.0))


def _note_host_status(host: str, status: int, retry_after: str | None = None) -> None:
    if status == 429:
        b = _HOST_BACKOFF.setdefault(host, {"step": -1, "until": 0.0})
        b["step"] = min(b["step"] + 1, len(BACKOFF_STEPS) - 1)
        wait = float(BACKOFF_STEPS[b["step"]])
        try:
            wait = max(wait, min(float(retry_after), 900.0)) if retry_after else wait
        except (TypeError, ValueError):
            pass
        b["until"] = time.time() + wait
        log.warning("%s answered 429 — leaving it alone for %.0f s", host, wait)
    elif status < 400 and host in _HOST_BACKOFF:
        log.info("%s is answering again — backoff cleared", host)
        del _HOST_BACKOFF[host]


class BackoffTransport(httpx.AsyncBaseTransport):
    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self._inner = inner

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host in BACKOFF_EXEMPT:
            return await self._inner.handle_async_request(request)
        if time.time() < _backoff_until(host):
            return httpx.Response(429, headers={"x-monitor-backoff": "1"}, content=b"", request=request)
        resp = await self._inner.handle_async_request(request)
        _note_host_status(host, resp.status_code, resp.headers.get("retry-after"))
        return resp

    async def aclose(self) -> None:
        await self._inner.aclose()


# ─── ONE-OFF BLOCK PROBE ─────────────────────────────────────────────────────
#
# Diagnostic for the 9 Oct 2026 Shopify refusals. Runs once per PROBE_ID after
# boot (recorded in state), uses a plain client WITHOUT the back-off layer so
# nothing is masked, logs "PROBE" lines, and never alerts. ~25 requests.

PROBE_ID = "2026-11-05-profile-probe"   # sweeps curl_cffi profiles to find one Shopify no longer 403s
_PROBE_HDRS = ("retry-after", "server", "cf-ray", "cf-mitigated", "cf-cache-status", "x-request-id",
               "shopify-complexity-score", "shopify-complexity-score-v2", "x-dc", "content-type")

# Profiles to sweep (curl_cffi 0.15.0). safari17_0 is the current config and
# 403s now; we're hunting for a live replacement.
PROBE_PROFILES = ("safari17_0", "chrome124", "chrome131", "chrome136", "chrome142", "chrome146",
                  "firefox144", "firefox147", "safari18_0", "safari260", "edge101")


async def run_block_probe(state: dict) -> None:
    if state.get("_probe_done") == PROBE_ID:
        return
    state["_probe_done"] = PROBE_ID
    save_state(state)
    try:
        from curl_cffi.requests import AsyncSession

        await asyncio.sleep(45)                                  # let the boot burst pass
        try:
            async with httpx.AsyncClient(timeout=20, follow_redirects=True) as c:
                ip = (await c.get("https://ipinfo.io/json", timeout=20)).json()
                log.info("PROBE egress: ip=%s org=%s city=%s country=%s",
                         ip.get("ip"), ip.get("org"), ip.get("city"), ip.get("country"))
        except Exception as exc:
            log.info("PROBE egress lookup failed: %s", type(exc).__name__)

        # ── multi-profile sweep against the most-blocked endpoint ────────────
        LT = "https://littlethingsme.com/collections/pokemon-tcg/products.json?limit=250"
        HDR = {"Referer": "https://littlethingsme.com/", "Accept-Language": "en-US,en;q=0.9"}
        log.info("PROBE sweep: %d profiles vs Little Things collection feed", len(PROBE_PROFILES))
        winners = []
        for p in PROBE_PROFILES:
            try:
                async with AsyncSession(impersonate=p) as cf:
                    r = await cf.get(LT, headers=HDR, timeout=30)
                log.info("PROBE-PROFILE %-12s HTTP %s", p, r.status_code)
                if r.status_code == 200:
                    winners.append(p)
            except Exception as exc:
                log.info("PROBE-PROFILE %-12s ERR %s", p, type(exc).__name__)
            await asyncio.sleep(2)

        log.info("PROBE profiles returning 200 on Little Things: %s", winners or "NONE")

        # cross-check the survivors against the rest of the Shopify fleet
        for p in winners[:3]:
            try:
                async with AsyncSession(impersonate=p) as cf:
                    for label, url, site in (
                        ("pinca", "https://pinca.ae/collections/pokemon-cards/products.json?limit=250", "pinca.ae"),
                        ("toybox", "https://toybox.ae/collections/pokemon/products.json?limit=250", "toybox.ae"),
                        ("elc", "https://elctoys.com/search?q=POKEMON+TCG&options%5Bprefix%5D=last&type=product", "elctoys.com"),
                        ("otakume", "https://otakume.com/collections/pokemon", "otakume.com"),
                        ("kino-search", "https://kinokuniya.ae/search?q=pokemon&type=product&page=1", "kinokuniya.ae"),
                    ):
                        r = await cf.get(url, headers={"Referer": f"https://{site}/", "Accept-Language": "en-US,en;q=0.9"}, timeout=30)
                        log.info("PROBE-PROFILE %-12s %-10s HTTP %s", p, label, r.status_code)
                        await asyncio.sleep(2)
            except Exception as exc:
                log.info("PROBE-PROFILE %s cross-check failed: %s", p, type(exc).__name__)
        log.info("PROBE done")
    except Exception as exc:
        log.error("PROBE failed: %s: %s", type(exc).__name__, exc)


# ─── HOME ROLE (MONITOR_ROLE=home) ────────────────────────────────────────────
#
# Shopify's edge refuses automated requests from cloud servers (Railway, both
# Amsterdam and Singapore, refused on the first request) but answers a home
# connection normally. This runner is what the spare Surface executes: only the
# HOME_RETAILERS checks, the same plain client and back-off layer, no browser,
# no Telegram command listener (Railway owns that; two pollers on one bot
# conflict). Because it cannot hear "ok", its Elite Trainer Box alarm stops
# by itself after ETB_ALARM_HOME_MAX messages.

HOME_FAIL_REARM     = 1800
ETB_ALARM_HOME_MAX  = 60


async def home_main() -> None:
    log.info("=" * 60)
    log.info("Home checker starting (MONITOR_ROLE=home) — %s", ", ".join(sorted(HOME_RETAILERS)))
    log.info("=" * 60)
    state = load_state()
    # Home retired 17 Oct 2026 — every Shopify store now runs on Railway via
    # curl_cffi. Kept as a stub so MONITOR_ROLE=home still boots cleanly.
    others = []
    health: dict[str, dict] = {}

    async with httpx.AsyncClient(
        timeout=35,
        follow_redirects=True,
        transport=BackoffTransport(httpx.AsyncHTTPTransport()),
    ) as client:

        async def note_health(key: str, every: float) -> None:
            h = health.setdefault(key, {"alerted": False, "bad_at": 0.0})
            if check_is_stale(state, key, every):
                h["bad_at"] = time.monotonic()
                if not h["alerted"]:
                    h["alerted"] = True
                    await send_telegram(
                        f"⚠️ <b>HOME CHECKER — {RETAILER_LABELS.get(key, key)} not getting through</b>\n\n"
                        "No successful check for a while. It keeps trying.", client)
            elif h["alerted"] and time.monotonic() - h["bad_at"] >= HOME_FAIL_REARM:
                h["alerted"] = False

        async def run_group(group) -> None:
            last: dict[str, float] = {}
            while True:
                for key, fn, every in group:
                    if key in DISABLED_RETAILERS:
                        continue
                    iv = every(state)
                    if time.monotonic() - last.get(key, -1e9) < iv:
                        continue
                    last[key] = time.monotonic()
                    try:
                        await asyncio.wait_for(fn(state, client), timeout=240)   # checkers update `state` in place
                    except asyncio.TimeoutError:
                        log.warning("%s: check timed out", key)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        log.error("%s check crashed: %s: %s", key, type(exc).__name__, exc)
                    try:
                        await note_health(key, iv)
                        save_state(state)
                    except Exception as exc:
                        log.error("home bookkeeping failed for %s: %s", key, exc)
                await asyncio.sleep(2)

        async def alarm_loop() -> None:
            while True:
                try:
                    if await etb_alarm_tick(state, client, max_count=ETB_ALARM_HOME_MAX):
                        save_state(state)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.error("ETB alarm loop error: %s", exc)
                await asyncio.sleep(15)

        await send_telegram(
            "🏠 <b>Home checker is online.</b>\n\n"
            "Watching Otakume, Pinca, Toybox and ELC from the home connection.", client)
        await asyncio.gather(run_group(others), alarm_loop())


async def main() -> None:
    log.info("=" * 60)
    log.info("UAE Pokemon TCG Monitor — Starting")
    log.info("Otakume=%ds  VirginMegastore=%ds  LegendsOwnTheGame=%ds  ColorlandToys=%ds  Magrudy=%ds  ZGames=%ds  Geekay=%ds  LittleThings=%ds",
             INTERVALS["otakume"], INTERVALS["virgin_megastore"], INTERVALS["legends_own_the_game"], INTERVALS["colorland_toys"], INTERVALS["magrudy"], INTERVALS.get("zgames", 180), INTERVALS.get("geekay", 180), INTERVALS.get("little_things", 60))
    log.info("=" * 60)

    async with httpx.AsyncClient(
        timeout=35,
        follow_redirects=True,
        transport=BackoffTransport(httpx.AsyncHTTPTransport()),
    ) as client:
        async with async_playwright() as pw:
            headless_browser = await launch_headless_browser(pw)

            try:
                await telegram_listener(client, None, headless_browser, pw)
            except (KeyboardInterrupt, asyncio.CancelledError):
                log.info("Shutting down")
            finally:
                try:
                    await headless_browser.close()
                except Exception:
                    pass
                try:
                    import httpx as _httpx
                    _httpx.post(
                        f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                        json={"chat_id": TELEGRAM_CHAT_ID, "text": "⚠️ UAE Monitor has stopped (PC shutdown or restart). Will resume when PC comes back online."},
                        timeout=10,
                    )
                except Exception:
                    pass


if __name__ == "__main__":
    try:
        asyncio.run(home_main() if MONITOR_ROLE == "home" else main())
    except KeyboardInterrupt:
        pass  # clean exit, no traceback
