#!/usr/bin/env python3
"""Retail sentiment collector.

One run fetches, for 9 FX pairs and Gold (XAUUSD):
  - FXSSI aggregated current ratio long % (GBPAUD is not published)
  - IG client sentiment long % (per-market page)
  - Latest completed H1 close (bid) from Dukascopy tick data (.bi5)

and appends one row per pair to data/sentiment.csv.
Missing values are written as empty fields; nothing is interpolated.
Standard library only.

Sources / endpoints:
  FXSSI    : GET https://fxssi.com/api/current-ratios
             (Referer https://fxssi.com/tools/current-ratio,
             X-Requested-With: XMLHttpRequest, browser-like User-Agent).
             JSON pairs[SYMBOL].average is the aggregated long %.
             GBPAUD is not published there, so it stays missing.
  IG       : GET https://www.ig.com/en/forex/markets-forex/{slug}
             (XAUUSD: /en/commodities/markets-commodities/spot-gold);
             long % is read from the --long-percent CSS variable.
             Each pair is fetched independently; failures stay missing.
  Legacy   : myfxbook_long_pct / dukascopy_long_pct columns are kept for
             history and frozen empty; those fetchers are no longer called.
  Dukascopy ticks:
             https://datafeed.dukascopy.com/datafeed/{SYMBOL}/{YYYY}/
             {MM}/{DD}/{HH}h_ticks.bi5   -- MM is 0-based (Dec = 11),
             HH is the UTC hour. Body is LZMA-alone compressed;
             decompressed records are 20 bytes, big-endian:
             int32 ms offset in hour, int32 ask, int32 bid,
             float32 ask volume, float32 bid volume.
             Price divisor: 1000 for JPY-quoted pairs and XAUUSD, 100000 otherwise.
"""

import csv
import json
import lzma
import os
import re
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

PAIRS = [
    'USDJPY', 'EURJPY', 'GBPJPY', 'AUDJPY', 'EURUSD',
    'GBPUSD', 'AUDUSD', 'EURAUD', 'GBPAUD', 'XAUUSD',
]

JST = timezone(timedelta(hours=9))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_PATH = os.path.join(BASE_DIR, "data", "sentiment.csv")
OHLC_PATH = os.path.join(BASE_DIR, "data", "ohlc.csv")
OHLC_HEADER = ["bar_start_jst", "pair", "open", "high", "low", "close"]
# OHLC bars collected during price fetching, upserted by fetch_prices.
OHLC_BUFFER = []
CSV_HEADER = ["timestamp_jst", "pair", "myfxbook_long_pct",
              "dukascopy_long_pct", "fxssi_long_pct", "ig_long_pct",
              "price_close", "bigboss_long_pct"]
PREV_CSV_HEADER = ["timestamp_jst", "pair", "myfxbook_long_pct",
                   "dukascopy_long_pct", "fxssi_long_pct", "ig_long_pct",
                   "price_close"]
OLD_CSV_HEADER = ["timestamp_jst", "pair", "myfxbook_long_pct",
                  "dukascopy_long_pct", "price_close"]

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")


def http_get(url, referer=None, timeout=30, extra_headers=None):
    headers = {
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/json,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if referer:
        headers["Referer"] = referer
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read()


def log(msg):
    print(msg, file=sys.stderr, flush=True)


# ---------------------------------------------------------------- Myfxbook

def _valid_pair_pct(short_pct, long_pct):
    return (0 <= short_pct <= 100 and 0 <= long_pct <= 100
            and 97 <= short_pct + long_pct <= 103)


def parse_myfxbook_api(payload):
    if not isinstance(payload, dict):
        return {}
    symbols = payload.get("symbols", [])
    if not isinstance(symbols, list):
        return {}
    result = {}
    for sym in symbols:
        if not isinstance(sym, dict) or "name" not in sym or "longPercentage" not in sym:
            continue
        name = str(sym["name"]).replace("/", "")
        if name in PAIRS:
            try:
                long_pct = float(sym["longPercentage"])
                if 0 <= long_pct <= 100:
                    result[name] = long_pct
            except (ValueError, TypeError):
                continue
    return result


def fetch_myfxbook():
    email = os.environ.get("MYFXBOOK_EMAIL")
    password = os.environ.get("MYFXBOOK_PASSWORD")
    if not email or not password:
        log("myfxbook: Missing MYFXBOOK_EMAIL or MYFXBOOK_PASSWORD environment variables.")
        return {}
    
    # Authenticate to get session
    login_params = urllib.parse.urlencode({"email": email, "password": password})
    login_url = f"https://www.myfxbook.com/api/login.json?{login_params}"
    try:
        status, body = http_get(login_url, timeout=30)
        if status != 200:
            log(f"myfxbook login failed with status code {status}")
            return {}
        data = json.loads(body.decode("utf-8", errors="replace"))
        if not data.get("error", False) and "session" in data:
            session = data["session"]
        else:
            log(f"myfxbook login failed: {data.get('message', 'No session key in response')}")
            return {}
    except Exception as e:
        log(f"myfxbook login exception: {type(e).__name__}")
        return {}

    # Fetch sentiment data
    outlook_url = f"https://www.myfxbook.com/api/get-community-outlook.json?session={urllib.parse.quote(session)}"
    try:
        status, body = http_get(outlook_url, timeout=30)
        if status != 200:
            log(f"myfxbook fetch failed with status code {status}")
            return {}
        payload = json.loads(body.decode("utf-8", errors="replace"))
        if payload.get("error", False):
            log(f"myfxbook fetch returned error: {payload.get('message', '')}")
            return {}
        result = parse_myfxbook_api(payload)
        log(f"myfxbook: API parsed {len(result)}/{len(PAIRS)} pairs")
        return result
    except Exception as e:
        log(f"myfxbook fetch exception: {type(e).__name__}")
        return {}


# --------------------------------------------------------------- Dukascopy

DUKA_SHELL_URL = (
    "https://freeserv.dukascopy.com/2.0/?path=realtime_sentiment_index/index"
    "&liquidity=consumers&type=swfx&sort=volume&order=asc"
    "&showPairs=true&showCurrencies=false&availableInstruments=l%3A&lang=en"
)
DUKA_SHELL_REFERER = "https://www.dukascopy.com/swiss/english/marketwatch/sentiment/"
# Fallback only; the live key is read from the shell page each run.
DUKA_FALLBACK_API = (
    "https://freeserv.dukascopy.com/2.0/api/?group=quotes"
    "&method=realtimeSentimentIndex&enabled=true&key=bsq3l3p5lc8w4s0c"
)


def fetch_dukascopy_sentiment():
    api_url = DUKA_FALLBACK_API
    try:
        _, body = http_get(DUKA_SHELL_URL, referer=DUKA_SHELL_REFERER, timeout=30)
        m = re.search(r"uri:\s*'([^']*realtimeSentimentIndex[^']*)'",
                      body.decode("utf-8", errors="replace"))
        if m:
            api_url = m.group(1)
    except Exception as e:  # noqa: BLE001
        log(f"dukascopy sentiment: shell fetch failed ({e}); using fallback API URL")

    sep = "&" if "?" in api_url else "?"
    url = api_url + sep + "liquidity=consumers&type=swfx"
    try:
        status, body = http_get(url, referer=DUKA_SHELL_URL, timeout=30)
        data = json.loads(body.decode("utf-8", errors="replace"))
    except Exception as e:  # noqa: BLE001
        log(f"dukascopy sentiment: fetch failed: {e}")
        return {}
    if not isinstance(data, list):
        log(f"dukascopy sentiment: unexpected response: {str(data)[:200]}")
        return {}

    result = {}
    for item in data:
        title = str(item.get("title", "")).replace("/", "")
        if title in PAIRS:
            try:
                long_pct = float(item["long"])
                short_pct = float(item["short"])
            except (KeyError, TypeError, ValueError):
                continue
            if _valid_pair_pct(short_pct, long_pct):
                result[title] = long_pct
    log(f"dukascopy sentiment: HTTP {status}, "
        f"parsed {len(result)}/{len(PAIRS)} pairs")
    return result



# ------------------------------------------------------------ FXSSI / IG

FXSSI_URL = "https://fxssi.com/api/current-ratios"
FXSSI_REFERER = "https://fxssi.com/tools/current-ratio"

IG_SLUGS = {
    "USDJPY": "usd-jpy", "EURJPY": "eur-jpy", "GBPJPY": "gbp-jpy",
    "AUDJPY": "aud-jpy", "EURUSD": "eur-usd", "GBPUSD": "gbp-usd",
    "AUDUSD": "aud-usd", "EURAUD": "eur-aud", "GBPAUD": "gbp-aud",
}
IG_URLS = {pair: f"https://www.ig.com/en/forex/markets-forex/{slug}"
           for pair, slug in IG_SLUGS.items()}
IG_URLS["XAUUSD"] = ("https://www.ig.com/en/commodities/"
                     "markets-commodities/spot-gold")


def fetch_fxssi():
    # Aggregated long % from FXSSI. GBPAUD is not published -> missing.
    # Retries 3 times; returns {} on failure.
    for attempt in range(1, 4):
        try:
            status, body = http_get(
                FXSSI_URL, referer=FXSSI_REFERER, timeout=30,
                extra_headers={"X-Requested-With": "XMLHttpRequest"})
            if status != 200:
                raise RuntimeError(f"HTTP {status}")
            data = json.loads(body.decode("utf-8", errors="replace"))
            pairs = data.get("pairs", {}) if isinstance(data, dict) else {}
            if not isinstance(pairs, dict):
                raise RuntimeError("unexpected FXSSI payload")
            result = {}
            for pair in PAIRS:
                if pair == "GBPAUD":
                    continue  # not published by FXSSI; stays missing
                entry = pairs.get(pair)
                if isinstance(entry, dict) and "average" in entry:
                    try:
                        long_pct = float(entry["average"])
                    except (TypeError, ValueError):
                        continue
                    if 0 <= long_pct <= 100:
                        result[pair] = long_pct
            log(f"fxssi: HTTP {status}, parsed {len(result)}/{len(PAIRS)} pairs")
            return result
        except Exception as e:  # noqa: BLE001
            log(f"fxssi: attempt {attempt}/3 failed: {type(e).__name__}: {e}")
            if attempt < 3:
                time.sleep(2 * attempt)
    return {}


def fetch_ig():
    # IG client sentiment long % per market page. Each pair is fetched
    # independently (timeout 15s); failures stay missing.
    result = {}
    for pair in PAIRS:
        url = IG_URLS.get(pair)
        if not url:
            continue
        try:
            status, body = http_get(url, timeout=15)
            if status != 200:
                log(f"ig {pair}: HTTP {status}")
                continue
            m = re.search(r"--long-percent:\s*(\d+(?:\.\d+)?)%",
                          body.decode("utf-8", errors="replace"))
            if not m:
                log(f"ig {pair}: --long-percent not found")
                continue
            long_pct = float(m.group(1))
            if 0 <= long_pct <= 100:
                result[pair] = long_pct
        except Exception as e:  # noqa: BLE001
            log(f"ig {pair}: fetch failed: {type(e).__name__}: {e}")
            continue
    log(f"ig: parsed {len(result)}/{len(PAIRS)} pairs")
    return result


BIGBOSS_URL = "https://www.bigboss-financial.com/position"
BIGBOSS_SYMBOLS = {"XAUUSD": "GOLD_USD"}


def fetch_bigboss():
    # BigBoss Open Position page: long % embedded in Chart.js datasets.
    # Watch-only column; not part of the average.
    result = {}
    try:
        status, body = http_get(BIGBOSS_URL, timeout=20)
        if status != 200:
            log(f"bigboss: HTTP {status}")
            return result
        text = body.decode("utf-8", errors="replace")
        found = {}
        for m in re.finditer(
                r'labels: \[([^\]]*)\],\s*datasets: \[\s*\{\s*'
                r'label: "Long",\s*data: \[([^\]]*)\]', text):
            labels = [x.strip().strip('"') for x in m.group(1).split(",")]
            vals = [x.strip().strip('"') for x in m.group(2).split(",")]
            for lab, val in zip(labels, vals):
                try:
                    found[lab] = float(val)
                except ValueError:
                    pass
        for pair in PAIRS:
            sym = BIGBOSS_SYMBOLS.get(pair, pair)
            v = found.get(sym)
            if v is not None and 0 <= v <= 100:
                result[pair] = v
    except Exception as e:  # noqa: BLE001
        log(f"bigboss: fetch failed: {type(e).__name__}: {e}")
    log(f"bigboss: parsed {len(result)}/{len(PAIRS)} pairs")
    return result


def migrate_csv_rows(header, rows):
    # Old schema -> new schema: rewrite the header and pad existing rows
    # with empty fxssi_long_pct / ig_long_pct before price_close.
    # Returns (header, rows, migrated). Row count and values are preserved.
    if header == CSV_HEADER:
        return header, rows, False
    if header == PREV_CSV_HEADER:
        migrated = [(list(row) + [""] * len(CSV_HEADER))[:len(CSV_HEADER)]
                    for row in rows]
        return list(CSV_HEADER), migrated, True
    if header != OLD_CSV_HEADER:
        return header, rows, False
    migrated = []
    for row in rows:
        if len(row) >= len(CSV_HEADER):
            migrated.append(list(row)[:len(CSV_HEADER)])
            continue
        padded = (list(row) + [""] * len(OLD_CSV_HEADER))[:len(OLD_CSV_HEADER)]
        migrated.append(padded[:4] + ["", ""] + [padded[4], ""])
    return list(CSV_HEADER), migrated, True

# ------------------------------------------------------------------- price

def price_divisor(pair):
    if pair == "XAUUSD":
        return 1000
    return 1000 if pair.endswith("JPY") else 100000


def fetch_h1_close(pair, hour_utc, deadline=None):
    # Fetch H1 close from Dukascopy. Network errors/503 are retried up to 5 times.
    import time
    import urllib.request
    import urllib.error
    import lzma
    import struct

    if deadline is not None and time.time() > deadline:
        return None

    url = ("https://datafeed.dukascopy.com/datafeed/{}/{:04d}/{:02d}/{:02d}/"
           "{:02d}h_ticks.bi5").format(
               pair, hour_utc.year, hour_utc.month - 1, hour_utc.day,
               hour_utc.hour)

    retries = 5
    delay = 2
    body = None
    for attempt in range(retries):
        if deadline is not None and time.time() > deadline:
            return None
        try:
            status, body = http_get(url, timeout=15)
            break
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            log(f"[{pair}] HTTPError {e.code} at {hour_utc.isoformat()} (Attempt {attempt+1}/{retries})")
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
            log(f"[{pair}] Network error {type(e).__name__} at {hour_utc.isoformat()} (Attempt {attempt+1}/{retries})")

        if attempt < retries - 1:
            if deadline is not None and (time.time() + delay) > deadline:
                return None
            time.sleep(delay)
            delay *= 2

    if not body:
        return None

    try:
        data = lzma.decompress(body, format=lzma.FORMAT_ALONE)
    except lzma.LZMAError:
        return None

    n = len(data) // 20
    if n == 0:
        return None

    try:
        _ms, _ask, bid, _av, _bv = struct.unpack_from(">IIIff", data, (n - 1) * 20)
        return bid / price_divisor(pair)
    except Exception:
        return None


def fetch_yahoo_prices(now_utc) -> dict:
    import json
    # 対象バー開始時刻 = now_utc を時に切り捨てて1時間引いた時刻
    target_time = now_utc.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    target_timestamp = int(target_time.timestamp())

    prices = {}
    yahoo_pairs = [p for p in PAIRS if p != 'XAUUSD']

    for pair in yahoo_pairs:
        try:
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{pair}=X?interval=60m&range=5d"
            status, body = http_get(url)
            if status != 200:
                log(f"[Yahoo] Failed to fetch {pair}. Status: {status}")
                continue

            data = json.loads(body.decode('utf-8'))
            result = data.get('chart', {}).get('result', [])
            if not result:
                continue

            timestamps = result[0].get('timestamp', [])
            indicators = result[0].get('indicators', {})
            quote_list = indicators.get('quote', [])
            if not quote_list:
                continue
            closes = quote_list[0].get('close', [])
            opens = quote_list[0].get('open', [])
            highs = quote_list[0].get('high', [])
            lows = quote_list[0].get('low', [])
            for idx, ts in enumerate(timestamps):
                if target_timestamp - 72 * 3600 <= ts <= target_timestamp:
                    vals = [opens[idx] if idx < len(opens) else None,
                            highs[idx] if idx < len(highs) else None,
                            lows[idx] if idx < len(lows) else None,
                            closes[idx] if idx < len(closes) else None]
                    if all(v is not None for v in vals):
                        OHLC_BUFFER.append((ts, pair, *vals))

            # 一致するタイムスタンプを検索
            for idx, ts in enumerate(timestamps):
                if ts == target_timestamp:
                    if idx < len(closes) and closes[idx] is not None:
                        prices[pair] = float(closes[idx])
                    break
        except Exception as e:
            log(f"[Yahoo] Error processing {pair}: {e}")

    log(f"[Yahoo] Fetched prices: {prices}")
    return prices


def fetch_twelvedata_gold(now_utc):
    import os
    import json

    api_key = os.environ.get('TWELVEDATA_API_KEY')
    if not api_key:
        return None

    target_time = now_utc.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    target_str = target_time.strftime("%Y-%m-%d %H:%M:%S")

    try:
        url = f"https://api.twelvedata.com/time_series?symbol=XAU/USD&interval=1h&outputsize=100&timezone=UTC&apikey={api_key}"
        status, body = http_get(url)
        if status != 200:
            log(f"[TwelveData] HTTP status: {status}")
            return None

        data = json.loads(body.decode('utf-8'))
        if data.get("status") == "error":
            log(f"[TwelveData] Error: code={data.get('code')}, message={data.get('message')}")
            return None

        values = data.get('values', [])
        import datetime as _dt
        for val in values:
            try:
                _t = _dt.datetime.strptime(val.get('datetime', ''), "%Y-%m-%d %H:%M:%S")
                _ts = int(_t.replace(tzinfo=timezone.utc).timestamp())
                _target_ts = int(target_time.timestamp())
                if _target_ts - 72 * 3600 <= _ts <= _target_ts:
                    OHLC_BUFFER.append((_ts, 'XAUUSD', float(val['open']),
                                        float(val['high']), float(val['low']),
                                        float(val['close'])))
            except Exception:
                pass
        for val in values:
            if val.get('datetime') == target_str:
                close_val = val.get('close')
                if close_val is not None:
                    return float(close_val)
                break
    except Exception as e:
        log(f"[TwelveData] Error processing: {e}")

    return None


def is_weekend(now_utc) -> bool:
    # Fri 17:00 ET - Sun 17:00 ET: FX market closed.
    from zoneinfo import ZoneInfo
    et = now_utc.astimezone(ZoneInfo("America/New_York"))
    # Year-end holidays 2026/27: Dec 25 and Jan 1 closed, treated
    # like a weekend (JST windows below).
    jst = now_utc.astimezone(ZoneInfo("Asia/Tokyo")).replace(tzinfo=None)
    for start, end in ((datetime(2026, 12, 25, 7), datetime(2026, 12, 28, 7)),
                       (datetime(2027, 1, 1, 7), datetime(2027, 1, 4, 7))):
        if start <= jst < end:
            return True
    return (et.weekday() == 5 or
            (et.weekday() == 4 and et.hour >= 17) or
            (et.weekday() == 6 and et.hour < 17))


def fetch_prices(now_utc) -> dict:
    target_time = now_utc.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)

    # 1. Yahoo finance より取得 (XAUUSD以外)
    prices = fetch_yahoo_prices(now_utc)

    # 2. Twelvedata より XAUUSD の取得を試みる
    gold = fetch_twelvedata_gold(now_utc)
    if gold is not None:
        prices['XAUUSD'] = gold

    # 3. 未取得のペアを Dukascopy (fetch_h1_close) でフォールバック
    # Weekend (Fri 17:00 ET - Sun 17:00 ET): market closed, prices do not
    # exist and the slow fallback only burns Actions minutes. Skip it.
    if is_weekend(now_utc):
        log("price: weekend, Dukascopy fallback skipped")
        log(f"price: {len(prices)}/10 pairs found")
        upsert_ohlc()
        return prices
    for pair in PAIRS:
        if pair not in prices:
            try:
                val = fetch_h1_close(pair, target_time)
                if val is not None:
                    prices[pair] = float(val)
            except Exception as e:
                log(f"[Fallback] Failed to fetch {pair} from Dukascopy: {e}")

    log(f"price: {len(prices)}/10 pairs found")
    upsert_ohlc()
    return prices


def upsert_ohlc():
    # Merge OHLC_BUFFER into data/ohlc.csv keyed by (bar_start_jst, pair).
    if not OHLC_BUFFER:
        return
    import csv as _csv
    import datetime as _dt
    rows = {}
    if os.path.exists(OHLC_PATH):
        with open(OHLC_PATH, encoding="utf-8") as f:
            for row in _csv.DictReader(f):
                rows[(row["bar_start_jst"], row["pair"])] = row
    for ts, pair, o, h, l, c in OHLC_BUFFER:
        if is_weekend(_dt.datetime.fromtimestamp(ts, timezone.utc)):
            continue
        bar_jst = _dt.datetime.fromtimestamp(ts, timezone.utc).astimezone(JST)
        key = (bar_jst.isoformat(timespec="seconds"), pair)
        rows[key] = {"bar_start_jst": key[0], "pair": pair,
                     "open": fmt_price(pair, o), "high": fmt_price(pair, h),
                     "low": fmt_price(pair, l), "close": fmt_price(pair, c)}
    # Keep OHLC_BUFFER: gap-row creation and price backfill in main()
    # still need the exact bars after fetch_prices returns. One
    # process = one run, so the buffer does not grow across runs.
    os.makedirs(os.path.dirname(OHLC_PATH), exist_ok=True)
    with open(OHLC_PATH, "w", newline="", encoding="utf-8") as f:
        writer = _csv.DictWriter(f, fieldnames=OHLC_HEADER)
        writer.writeheader()
        for key in sorted(rows):
            writer.writerow(rows[key])
    log(f"ohlc: {len(rows)} rows in {OHLC_PATH}")


# --------------------------------------------------------------------- main

def fmt_pct(v):
    return "" if v is None else f"{v:.2f}"


def fmt_price(pair, value):
    if value is None:
        return ""
    if pair.endswith("JPY") or pair == "XAUUSD":
        return f"{value:.3f}"
    return f"{value:.5f}"


def _hour_key(ts_str):
    # Extracts YYYY-MM-DD HH from ISO / spaced timestamp strings
    try:
        ts_clean = ts_str.replace("T", " ").strip()
        parts = ts_clean.split()
        if len(parts) >= 2:
            date_part = parts[0]
            time_part = parts[1]
            hour_part = time_part.split(":")[0]
            return f"{date_part} {hour_part}"
    except Exception:
        pass
    return ts_str

def _missing_target_cells(row):
    # Empty-cell check for the live columns (fxssi, ig, price_close).
    # The frozen myfxbook/dukascopy columns are ignored, and GBPAUD has
    # no FXSSI value by design, so it never counts as missing there.
    if len(row) < 7:
        return True
    if not row[4].strip() and row[1] != "GBPAUD":
        return True
    if not row[5].strip() and row[1] != "XAUUSD":
        return True
    if not row[6].strip():
        return True
    if len(row) < 8 or not row[7].strip():
        return True
    return False


def _apply_backfill(rows, hour_keys, prices, fxssi, ig, bigboss=None,
                    current_hour_key=None):
    # Fills missing (empty) cells in existing rows with retrieved values.
    # Price must be the exact bar (row hour - 1h): the prices dict only
    # holds the latest completed bar, so it is exact only for the current
    # hour's rows; older rows take the close from OHLC_BUFFER instead.
    ohlc_close = {(ts, pair): cl for ts, pair, o, h, l, cl in OHLC_BUFFER}
    filled_count = 0
    for row in rows:
        if len(row) < 8:
            row.extend([''] * (8 - len(row)))
        ts = row[0]
        pair = row[1]
        row_key = _hour_key(ts)
        if row_key in hour_keys:
            if not row[6].strip():
                exact = None
                try:
                    hour_jst = datetime.strptime(row_key, '%Y-%m-%d %H').replace(tzinfo=JST)
                    exact = ohlc_close.get(
                        (int((hour_jst - timedelta(hours=1)).timestamp()), pair))
                except Exception:
                    exact = None
                if exact is None and row_key == current_hour_key and prices:
                    exact = prices.get(pair)
                if exact is not None:
                    row[6] = fmt_price(pair, exact)
                    filled_count += 1
            if not row[4].strip() and fxssi and fxssi.get(pair) is not None:
                row[4] = fmt_pct(fxssi.get(pair))
                filled_count += 1
            if not row[5].strip() and ig and ig.get(pair) is not None:
                row[5] = fmt_pct(ig.get(pair))
                filled_count += 1
            if not row[7].strip() and bigboss and bigboss.get(pair) is not None:
                row[7] = fmt_pct(bigboss.get(pair))
                filled_count += 1
    return filled_count

def main():
    import datetime
    import csv

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    if is_weekend(now_utc):
        log("[main] Weekend (market closed), skipping collection.")
        return 0
    now_jst = now_utc.astimezone(JST)
    timestamp_jst = now_jst.isoformat(timespec="seconds")

    current_hour_key = f"{now_jst.strftime('%Y-%m-%d')} {now_jst.strftime('%H')}"
    prev_jst = now_jst - datetime.timedelta(hours=1)
    prev_hour_key = f"{prev_jst.strftime('%Y-%m-%d')} {prev_jst.strftime('%H')}"
    # Backfill window: current hour plus previous 3 hours, so two
    # consecutive source failures (e.g. IG 403) still get filled.
    backfill_keys = {
        (now_jst - datetime.timedelta(hours=h)).strftime('%Y-%m-%d %H')
        for h in range(4)
    }

    # Read existing CSV
    rows = []
    header = None
    csv_exists = os.path.exists(CSV_PATH) and os.path.getsize(CSV_PATH) > 0

    if csv_exists:
        with open(CSV_PATH, "r", encoding="utf-8") as f:
            reader = csv.reader(f)
            try:
                header = next(reader)
                rows = list(reader)
            except StopIteration:
                csv_exists = False

    header, rows, migrated = migrate_csv_rows(header, rows)
    if migrated:
        with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)
        log("[main] Migrated CSV to fxssi/ig schema "
            f"({len(rows)} existing rows kept).")

    current_hour_rows = [row for row in rows if len(row) >= 2 and _hour_key(row[0]) == current_hour_key]
    has_current_hour = len(current_hour_rows) > 0
    
    current_missing_cell = any(_missing_target_cells(row) for row in current_hour_rows)
    
    prev_hour_rows = [row for row in rows if len(row) >= 2 and _hour_key(row[0]) in backfill_keys
                      and _hour_key(row[0]) != current_hour_key]
    prev_missing_cell = any(_missing_target_cells(row) for row in prev_hour_rows)

    existing_keys = {_hour_key(row[0]) for row in rows if len(row) >= 2}
    missing_hour_keys = sorted(
        k for k in backfill_keys - existing_keys
        if not is_weekend(datetime.datetime.strptime(k, '%Y-%m-%d %H')
                          .replace(tzinfo=JST).astimezone(datetime.timezone.utc)))
    # C-3-c: Everything is full. No actions needed.
    if has_current_hour and len(current_hour_rows) >= 10 and not current_missing_cell and not prev_missing_cell and not missing_hour_keys:
        log("[main] Current hour and previous hour are complete. Exiting.")
        return 0

    # Setup data placeholders
    fxssi = None
    ig = None
    prices = None

    # Determine what needs fetching
    need_all_fetch = (not has_current_hour) or (len(current_hour_rows) < 10)
    need_backfill = has_current_hour and (current_missing_cell or prev_missing_cell)

    # Execute fetches
    fxssi = fetch_fxssi()
    ig = fetch_ig()
    bigboss = fetch_bigboss()
    prices = fetch_prices(now_utc)

    if need_backfill:
        filled = _apply_backfill(rows, backfill_keys, prices, fxssi, ig, bigboss,
                                current_hour_key=current_hour_key)
        if filled > 0:
            log(f"[main] Backfilled {filled} cells. Saving changes.")
            with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                if header:
                    writer.writerow(header)
                writer.writerows(rows)
        else:
            log("[main] Backfill executed, but no cells were modified.")

    # Create rows for whole hours GitHub dropped (no run that hour),
    # using current fetch values; price from the exact OHLC bar.
    gap_keys = [k for k in missing_hour_keys if k != current_hour_key]
    if gap_keys:
        ohlc_close = {(ts, pair): cl for ts, pair, o, h, l, cl in OHLC_BUFFER}
        for key in gap_keys:
            hour_jst = datetime.datetime.strptime(key, '%Y-%m-%d %H').replace(tzinfo=JST)
            ts_str = (hour_jst + datetime.timedelta(minutes=59)).isoformat(timespec="seconds")
            bar_epoch = int((hour_jst - datetime.timedelta(hours=1)).timestamp())
            for pair in PAIRS:
                rows.append([ts_str, pair, '', '',
                             fmt_pct(fxssi.get(pair) if fxssi else None),
                             fmt_pct(ig.get(pair) if ig else None),
                             fmt_price(pair, ohlc_close.get((bar_epoch, pair))),
                             fmt_pct(bigboss.get(pair) if bigboss else None)])
        rows.sort(key=lambda r: (r[0], r[1]))
        with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(header)
            writer.writerows(rows)
        log(f"[main] Created rows for dropped hours: {gap_keys}")

    if need_all_fetch:
        os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
        write_header = not os.path.exists(CSV_PATH) or os.path.getsize(CSV_PATH) == 0
        
        existing_pairs_for_hour = {row[1] for row in current_hour_rows}
        new_rows_count = 0
        
        with open(CSV_PATH, "a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if write_header:
                writer.writerow(CSV_HEADER)
            for pair in PAIRS:
                if pair in existing_pairs_for_hour:
                    continue
                fxssi_val = fxssi.get(pair) if fxssi else None
                ig_val = ig.get(pair) if ig else None
                bb_val = bigboss.get(pair) if bigboss else None
                p_val = prices.get(pair) if prices else None
                
                writer.writerow([
                    timestamp_jst,
                    pair,
                    '',  # myfxbook_long_pct: frozen
                    '',  # dukascopy_long_pct: frozen
                    fmt_pct(fxssi_val),
                    fmt_pct(ig_val),
                    fmt_price(pair, p_val),
                    fmt_pct(bb_val),
                ])
                new_rows_count += 1
        log(f"[main] Added {new_rows_count} missing records to {CSV_PATH}")
        
        # Double-check backfill for prev_hour if anything was missing
        if prev_missing_cell:
            with open(CSV_PATH, "r", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader)
                rows = list(reader)
            filled = _apply_backfill(rows, backfill_keys, prices, fxssi, ig, bigboss,
                                current_hour_key=current_hour_key)
            if filled > 0:
                with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(header)
                    writer.writerows(rows)
                log(f"[main] Finalized standard run and filled {filled} cells for {prev_hour_key}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
