# bot.py -- Bybit ALL symbols scanner -> Discord
# - REST snapshot every 15s
# - Volume-based classification (major/minor)
# - Detection: class thresholds (major 1% / minor 2% over 60s by default)
# - Delta suppression: if |pct - last_alert_pct| < 1%, mute that symbol for 10 minutes
# - RED formatting (display only):
#     * ETH/BTC always red
#     * major abs% >= 3% or minor abs% >= 5% -> red
# - turnover is NOT shown in messages (still used internally for classifying)
import os
import time
import asyncio
from collections import deque, defaultdict

from pybit.unified_trading import HTTP
import discord
from discord.ext import commands

# ===== Settings (env overridable) =====
TOKEN = os.getenv("DISCORD_BOT_TOKEN") or ""
CHANNEL_ID = int(os.getenv("DISCORD_CHANNEL_ID", "0"))

# Scan cadence
EVAL_INTERVAL_SEC = int(os.getenv("EVAL_INTERVAL_SEC", "15"))   # 15s check cadence

# Categories to scan: add "inverse" or "option" if needed
CATEGORIES = [s.strip() for s in (os.getenv("BYBIT_CATEGORIES") or "linear,spot").split(",") if s.strip()]

# Optional: filter by quote currency (e.g., "USDT,USDC"); empty = all quotes
QUOTE_FILTER = [q.strip().upper() for q in (os.getenv("BYBIT_QUOTE") or "").split(",") if q.strip()]

# Classification by 24h turnover (USD)
MAJOR_TURNOVER_USD = float(os.getenv("MAJOR_TURNOVER_USD", "50000000"))   # >= 50M -> major
MIN_TURNOVER_USD   = float(os.getenv("MIN_TURNOVER_USD",   "2000000"))    # < 2M -> ignore entirely

# Detection thresholds (alerts fire when abs% >= threshold)
WINDOW_MAJOR_SEC = int(os.getenv("WINDOW_MAJOR_SEC", "60"))
THRESH_MAJOR_PCT = float(os.getenv("THRESH_MAJOR_PCT", "1.0"))  # major threshold (%)
WINDOW_MINOR_SEC = int(os.getenv("WINDOW_MINOR_SEC", "60"))
THRESH_MINOR_PCT = float(os.getenv("THRESH_MINOR_PCT", "2.0"))  # minor threshold (%)

# Base cooldown (seconds). Should be >= interval.
ALERT_COOLDOWN = int(os.getenv("ALERT_COOLDOWN_SEC", str(max(15, EVAL_INTERVAL_SEC))))

# Delta suppression settings
DELTA_SUPPRESS_PCT = float(os.getenv("DELTA_SUPPRESS_PCT", "1.0"))  # need >=1% delta vs last alert
SUPPRESS_MINUTES   = int(os.getenv("SUPPRESS_MINUTES", "10"))
SUPPRESS_SECONDS   = SUPPRESS_MINUTES * 60

# RED formatting (display-only)
RED_ALWAYS_PREFIXES = [p.strip().upper() for p in (os.getenv("RED_ALWAYS_PREFIXES", "ETH,BTC")).split(",") if p.strip()]
RED_MAJOR_PCT = float(os.getenv("RED_MAJOR_PCT", "3.0"))  # major abs% >= 3 -> red
RED_MINOR_PCT = float(os.getenv("RED_MINOR_PCT", "5.0"))  # minor abs% >= 5 -> red

if not TOKEN:
    raise SystemExit("Set DISCORD_BOT_TOKEN")

# ===== Discord =====
intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents)

http = HTTP(testnet=False)

# Buffers and state
MAX_WINDOW = max(WINDOW_MAJOR_SEC, WINDOW_MINOR_SEC)
price_bufs = defaultdict(lambda: deque())        # symbol -> deque[(ts, price)]
turnover_24h = defaultdict(lambda: 0.0)          # symbol -> last seen turnover24h (USD)
last_alert_time = defaultdict(lambda: 0.0)       # symbol -> last alert ts
last_alert_pct  = defaultdict(lambda: 0.0)       # symbol -> last alerted pct
suppress_until  = defaultdict(lambda: 0.0)       # symbol -> unix time until which alerts are muted

def _accept_symbol(symbol: str) -> bool:
    if not QUOTE_FILTER:
        return True
    return any(symbol.endswith(q) for q in QUOTE_FILTER)

def _push_snapshot(symbol: str, price: float, now: float):
    buf = price_bufs[symbol]
    buf.append((now, price))
    while buf and now - buf[0][0] > MAX_WINDOW:
        buf.popleft()

def _window_change_pct(buf: deque, window_sec: int, now: float):
    if not buf:
        return None
    base_px = None
    for ts, px in buf:
        if now - ts <= window_sec:
            base_px = px
            break
    if base_px is None or base_px <= 0:
        return None
    last_px = buf[-1][1]
    if last_px <= 0:
        return None
    return (last_px - base_px) / base_px * 100.0

def _classify(symbol: str) -> str:
    vol = turnover_24h.get(symbol, 0.0)
    if vol < MIN_TURNOVER_USD:
        return "ignore"
    return "major" if vol >= MAJOR_TURNOVER_USD else "minor"

def _should_red(symbol: str, cls: str, pct: float) -> bool:
    s = symbol.upper()
    if any(s.startswith(pref) for pref in RED_ALWAYS_PREFIXES):
        return True
    if cls == "major" and abs(pct) >= RED_MAJOR_PCT:
        return True
    if cls == "minor" and abs(pct) >= RED_MINOR_PCT:
        return True
    return False

def _format_msg(symbol: str, cls: str, win: int, pct: float, price: float) -> str:
    base = f"[ALERT] {symbol} ({cls}) {win}s change: {pct:+.2f}% | price: {price}"
    if _should_red(symbol, cls, pct):
        # Red via diff code block (leading "-" makes it red)
        return f"```diff\n- {base}\n```"
    return base

async def scan_loop():
    await bot.wait_until_ready()
    ch = bot.get_channel(CHANNEL_ID) if CHANNEL_ID else None
    if ch:
        await ch.send("[BOOT] wiring OK")

    while not bot.is_closed():
        t0 = time.time()
        try:
            for cat in CATEGORIES:
                resp = http.get_tickers(category=cat)
                rows = (resp.get("result", {}) or {}).get("list", []) or []
                now = time.time()
                for r in rows:
                    symbol = r.get("symbol")
                    last_price = r.get("lastPrice")
                    t_over = r.get("turnover24h")  # USD
                    if not symbol or last_price in (None, ""):
                        continue
                    if not _accept_symbol(symbol):
                        continue
                    try:
                        px = float(last_price)
                        vol_usd = float(t_over) if t_over not in (None, "") else 0.0
                        if px <= 0:
                            continue
                    except Exception:
                        continue
                    turnover_24h[symbol] = vol_usd
                    _push_snapshot(symbol, px, now)

            # evaluate per symbol
            if ch is None and CHANNEL_ID:
                ch = bot.get_channel(CHANNEL_ID)
            now = time.time()
            for symbol, buf in list(price_bufs.items()):
                cls = _classify(symbol)
                if cls == "ignore":
                    continue

                if cls == "major":
                    pct = _window_change_pct(buf, WINDOW_MAJOR_SEC, now)
                    thr = THRESH_MAJOR_PCT
                    win = WINDOW_MAJOR_SEC
                else:
                    pct = _window_change_pct(buf, WINDOW_MINOR_SEC, now)
                    thr = THRESH_MINOR_PCT
                    win = WINDOW_MINOR_SEC

                if pct is None:
                    continue
                # 1) base threshold
                if abs(pct) < thr:
                    continue
                # 2) suppression window
                if now < suppress_until[symbol]:
                    continue
                # 3) delta rule -> if small change vs last alert, set 10min mute
                if last_alert_time[symbol] > 0 and abs(pct - last_alert_pct[symbol]) < DELTA_SUPPRESS_PCT:
                    suppress_until[symbol] = now + SUPPRESS_SECONDS
                    continue
                # 4) cooldown
                if now - last_alert_time[symbol] < ALERT_COOLDOWN:
                    continue

                # 5) alert
                last_alert_time[symbol] = now
                last_alert_pct[symbol] = pct
                msg = _format_msg(symbol, cls, win, pct, buf[-1][1])
                if ch:
                    await ch.send(msg)

        except Exception as e:
            print("scan error:", e)

        # keep cadence
        dt = time.time() - t0
        await asyncio.sleep(max(0.0, EVAL_INTERVAL_SEC - dt))

@bot.event
async def on_ready():
    print(
        f"READY: {bot.user} | interval={EVAL_INTERVAL_SEC}s | "
        f"major(thr={THRESH_MAJOR_PCT:.2f}%,win={WINDOW_MAJOR_SEC}s,cut=${MAJOR_TURNOVER_USD:,.0f}) | "
        f"minor(thr={THRESH_MINOR_PCT:.2f}%,win={WINDOW_MINOR_SEC}s) | "
        f"minVol=${MIN_TURNOVER_USD:,.0f} | delta_suppr={DELTA_SUPPRESS_PCT:.2f}%/{SUPPRESS_MINUTES}m | "
        f"red: always={','.join(RED_ALWAYS_PREFIXES)} major>={RED_MAJOR_PCT:.2f}% minor>={RED_MINOR_PCT:.2f}% | "
        f"cats={','.join(CATEGORIES)}"
    )

# ---- commands ----
@bot.command()
async def show(ctx):
    await ctx.send(
        f"interval={EVAL_INTERVAL_SEC}s | "
        f"major thr={THRESH_MAJOR_PCT:.2f}%, win={WINDOW_MAJOR_SEC}s, cut=${MAJOR_TURNOVER_USD:,.0f} | "
        f"minor thr={THRESH_MINOR_PCT:.2f}%, win={WINDOW_MINOR_SEC}s | "
        f"minVol=${MIN_TURNOVER_USD:,.0f} | "
        f"delta_suppr={DELTA_SUPPRESS_PCT:.2f}%/{SUPPRESS_MINUTES}m | "
        f"red: always={','.join(RED_ALWAYS_PREFIXES)} major>={RED_MAJOR_PCT:.2f}% minor>={RED_MINOR_PCT:.2f}%"
    )

@bot.command()
async def setdelta(ctx, pct: float):
    global DELTA_SUPPRESS_PCT
    DELTA_SUPPRESS_PCT = max(0.0, float(pct))
    await show(ctx)

@bot.command()
async def setban(ctx, minutes: int):
    global SUPPRESS_MINUTES, SUPPRESS_SECONDS
    SUPPRESS_MINUTES = max(1, int(minutes))
    SUPPRESS_SECONDS = SUPPRESS_MINUTES * 60
    await show(ctx)

@bot.command()
async def setmajor(ctx, thr_pct: float = None, win_s: int = None, cut_usd: float = None):
    global THRESH_MAJOR_PCT, WINDOW_MAJOR_SEC, MAJOR_TURNOVER_USD
    if thr_pct is not None:
        THRESH_MAJOR_PCT = float(thr_pct)
    if win_s is not None:
        WINDOW_MAJOR_SEC = max(10, int(win_s))
    if cut_usd is not None:
        MAJOR_TURNOVER_USD = float(cut_usd)
    await show(ctx)

@bot.command()
async def setminor(ctx, thr_pct: float = None, win_s: int = None, minvol_usd: float = None):
    global THRESH_MINOR_PCT, WINDOW_MINOR_SEC, MIN_TURNOVER_USD
    if thr_pct is not None:
        THRESH_MINOR_PCT = float(thr_pct)
    if win_s is not None:
        WINDOW_MINOR_SEC = max(10, int(win_s))
    if minvol_usd is not None:
        MIN_TURNOVER_USD = float(minvol_usd)
    await show(ctx)

@bot.command()
async def setred(ctx, major_pct: float = None, minor_pct: float = None, always: str = None):
    """Set display-only red rules. Example: !setred 3 5 ETH,BTC"""
    global RED_MAJOR_PCT, RED_MINOR_PCT, RED_ALWAYS_PREFIXES
    if major_pct is not None:
        RED_MAJOR_PCT = float(major_pct)
    if minor_pct is not None:
        RED_MINOR_PCT = float(minor_pct)
    if always is not None:
        RED_ALWAYS_PREFIXES = [p.strip().upper() for p in always.split(",") if p.strip()]
    await show(ctx)

@bot.command()
async def setint(ctx, s: int):
    global EVAL_INTERVAL_SEC, ALERT_COOLDOWN
    EVAL_INTERVAL_SEC = max(5, int(s))
    ALERT_COOLDOWN = max(ALERT_COOLDOWN, EVAL_INTERVAL_SEC)
    await show(ctx)

# ---- v2 entrypoint ----
async def main():
    asyncio.create_task(scan_loop())
    await bot.start(TOKEN)

if __name__ == "__main__":
    asyncio.run(main())
