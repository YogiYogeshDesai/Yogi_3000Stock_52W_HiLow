import os
import io
import gzip
import json
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
import pandas as pd
import gspread
import datetime as dt
import pytz

# ================= CONFIG =================
TOKEN_SHEET_NAME = "Upstox_Option_Chain"
TOKEN_TAB_NAME = "CurrentExp.Dec15"
TOKEN_CELL = "B1"

NEW_SHEET_NAME = "Upstox_3000Stock_52weekhi/low"
DASHBOARD_TAB = "Dashboard"
MASTER_TAB = "Master_Data"
REF_52W_TAB = "52W_Ref"

# માર્કેટ ટાઈમ (9:15 AM થી 3:35 PM IST) માટે False રાખ્યું છે
DEFAULT_FORCE_RUN = False
# ==========================================

def is_market_open():
    env_force = os.getenv("FORCE_RUN", "").lower() == "true"
    if DEFAULT_FORCE_RUN or env_force:
        return True

    ist = pytz.timezone("Asia/Kolkata")
    now = dt.datetime.now(ist)
    if now.weekday() >= 5:
        return False

    mins = now.hour * 60 + now.minute
    return 555 <= mins <= 935

def get_gspread_client():
    creds_json = json.loads(os.environ["GCP_CREDENTIALS"])
    return gspread.service_account_from_dict(creds_json)

def get_upstox_token(client):
    sheet = client.open(TOKEN_SHEET_NAME).worksheet(TOKEN_TAB_NAME)
    return sheet.acell(TOKEN_CELL).value.strip()

def get_or_create_worksheet(spreadsheet, title, rows=3500, cols=20):
    try:
        return spreadsheet.worksheet(title)
    except gspread.WorksheetNotFound:
        return spreadsheet.add_worksheet(title=title, rows=rows, cols=cols)

def fetch_nse_instruments():
    host = "assets" + "." + "upstox" + "." + "com"
    path = "/market-quote/instruments/exchange/NSE.json.gz"
    url = "https://" + host + path
    headers = {"User-Agent": "Mozilla/5.0"}
    res = requests.get(url, headers=headers, timeout=30)
    with gzip.GzipFile(fileobj=io.BytesIO(res.content)) as f:
        data = json.loads(f.read().decode("utf-8"))
    df = pd.DataFrame(data)
    eq_df = df[(df["segment"] == "NSE_EQ") & (df["instrument_type"] == "EQ")].copy()
    fno_symbols = set(df[df["segment"] == "NSE_FO"]["underlying_symbol"].dropna().unique())
    eq_df["FNO"] = eq_df["trading_symbol"].apply(lambda x: "FNO" if x in fno_symbols else "CASH")
    return eq_df[["instrument_key", "trading_symbol", "name", "FNO"]]

def fetch_single_52w(token, inst_key, symbol, from_date, to_date):
    host = "api" + "." + "upstox" + "." + "com"
    encoded_key = urllib.parse.quote(inst_key, safe="")
    url = f"https://{host}/v2/historical-candle/{encoded_key}/day/{to_date}/{from_date}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0"
    }
    try:
        r = requests.get(url, headers=headers, timeout=15)
        if r.status_code == 200:
            candles = r.json().get("data", {}).get("candles", [])
            if candles:
                # candle format: [timestamp, open, high, low, close, volume, oi]
                highs = [c[2] for c in candles if c[2] is not None and c[2] > 0]
                lows = [c[3] for c in candles if c[3] is not None and c[3] > 0]
                if highs and lows:
                    return symbol, round(max(highs), 2), round(min(lows), 2)
    except Exception:
        pass
    return symbol, 0, 0

def get_or_update_52w_ref(spreadsheet, token, eq_df):
    ref_ws = get_or_create_worksheet(spreadsheet, REF_52W_TAB, rows=3500, cols=5)
    ist = pytz.timezone("Asia/Kolkata")
    today_str = dt.datetime.now(ist).strftime("%Y-%m-%d")

    existing_vals = ref_ws.get_all_values()
    # જો 52W_Ref ટેબમાં આજની તારીખનો ડેટા પહેલેથી જ સેવ હોય, તો ફરી API કોલ નહીં કરે
    if len(existing_vals) > 10 and existing_vals[0][0] == f"REF_DATE:{today_str}":
        ref_map = {}
        for r in existing_vals[2:]:
            if len(r) >= 3 and r[0]:
                try:
                    ref_map[r[0]] = (float(r[1]), float(r[2]))
                except ValueError:
                    continue
        if len(ref_map) > 500:
            print(f"Loaded {len(ref_map)} symbols 52W data from {REF_52W_TAB} cache.")
            return ref_map

    print("Fetching 1-year historical data from Upstox to build 52W_Ref...")
    to_date = today_str
    from_date = (dt.datetime.now(ist) - dt.timedelta(days=366)).strftime("%Y-%m-%d")

    ref_rows = []
    ref_map = {}

    with ThreadPoolExecutor(max_workers=15) as executor:
        futures = {
            executor.submit(fetch_single_52w, token, row["instrument_key"], row["trading_symbol"], from_date, to_date): row["trading_symbol"]
            for _, row in eq_df.iterrows()
        }
        for future in as_completed(futures):
            sym, h52, l52 = future.result()
            if h52 > 0 and l52 > 0:
                ref_map[sym] = (h52, l52)
                ref_rows.append([sym, h52, l52])

    ref_rows.sort(key=lambda x: x[0])
    ref_ws.clear()
    ref_ws.update("A1", [[f"REF_DATE:{today_str}", f"Total Symbols: {len(ref_rows)}"]])
    ref_ws.update("A2", [["Symbol", "52W_High", "52W_Low"]] + ref_rows)
    print(f"Saved {len(ref_rows)} symbols into {REF_52W_TAB}.")
    return ref_map

def fetch_market_quotes(token, instrument_keys):
    host = "api" + "." + "upstox" + "." + "com"
    path = "/v2/market-quote/quotes"
    base_url = "https://" + host + path
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0"
    }
    all_quotes = {}
    batch_size = 450

    for i in range(0, len(instrument_keys), batch_size):
        batch = instrument_keys[i:i + batch_size]
        params = {"instrument_key": ",".join(batch)}
        r = requests.get(base_url, headers=headers, params=params, timeout=30)
        if r.status_code == 200:
            all_quotes.update(r.json().get("data", {}))
        time.sleep(0.3)
    return all_quotes

def main():
    if not is_market_open():
        print("Market closed (outside 9:15 AM - 3:35 PM IST). Skipping update.")
        return

    client = get_gspread_client()
    token = get_upstox_token(client)
    spreadsheet = client.open(NEW_SHEET_NAME)
    eq_df = fetch_nse_instruments()

    # 1. 52W High/Low રેફરન્સ ડેટા મેળવો (દિવસમાં 1 વાર Historical API થી)
    ref_map = get_or_update_52w_ref(spreadsheet, token, eq_df)

    # 2. લાઇવ માર્કેટ ક્વોટ્સ મેળવો
    quotes = fetch_market_quotes(token, eq_df["instrument_key"].tolist())

    rows = []
    for _, row in eq_df.iterrows():
        sym = row["trading_symbol"]
        q = quotes.get(f"NSE_EQ:{sym}") or quotes.get(row["instrument_key"])
        if not q:
            continue

        ohlc = q.get("ohlc") or {}
        ltp = q.get("last_price") or 0
        prev_close = ohlc.get("close") or 0
        open_p = ohlc.get("open") or 0
        high_p = ohlc.get("high") or 0
        low_p = ohlc.get("low") or 0
        vol = q.get("volume") or 0

        if ltp <= 0 or prev_close <= 0:
            continue

        # 52W High/Low ને લાઇવ High/Low સાથે પણ અપડેટ રાખો
        hist_h52, hist_l52 = ref_map.get(sym, (0, 0))
        w52_high = max(hist_h52, high_p) if hist_h52 > 0 else high_p
        w52_low = min(hist_l52, low_p) if (hist_l52 > 0 and low_p > 0) else (hist_l52 or low_p)

        chg_pct = round(((ltp - prev_close) / prev_close) * 100, 2)
        rec_from_low = round(((ltp - w52_low) / w52_low) * 100, 2) if w52_low > 0 else 0
        dist_from_high = round(((w52_high - ltp) / w52_high) * 100, 2) if w52_high > 0 else 0

        open_signal = ""
        if open_p == low_p and open_p > 0:
            open_signal = "OPEN=LOW"
        elif open_p == high_p and open_p > 0:
            open_signal = "OPEN=HIGH"

        rows.append([
            row["FNO"], sym, ltp, chg_pct, vol,
            open_p, high_p, low_p, open_signal,
            w52_high, w52_low, dist_from_high, rec_from_low
        ])

    headers = [
        "FNO", "Symbol", "LTP", "Change %", "Volume",
        "Open", "High", "Low", "O=H/L Signal",
        "52W High", "52W Low", "% From 52W High", "% Recover From 52W Low"
    ]

    out_df = pd.DataFrame(rows, columns=headers)
    out_df.sort_values(by="Change %", ascending=False, inplace=True)

    ist_now = dt.datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%d-%b-%Y %H:%M:%S")

    # 3. Master_Data ટેબ અપડેટ કરો
    master_ws = get_or_create_worksheet(spreadsheet, MASTER_TAB)
    master_ws.clear()
    master_ws.update("A1", [[f"Last Updated: {ist_now} IST", f"Total Stocks: {len(out_df)}"]])
    master_ws.update("A3", [headers] + out_df.values.tolist())

    # 4. Dashboard ટેબમાં Top 52W High નજીકના (3% ની અંદર) સ્ટોક્સ અપડેટ કરો
    dash_ws = get_or_create_worksheet(spreadsheet, DASHBOARD_TAB, rows=500, cols=20)
    near_52w_high = out_df[(out_df["% From 52W High"] <= 3.0) & (out_df["52W High"] > 0)].copy()
    near_52w_high.sort_values(by="% From 52W High", ascending=True, inplace=True)

    dash_ws.clear()
    dash_ws.update("A1", [[f"52W High Breakout Watch (Within 3%) | Updated: {ist_now} IST", f"Matches: {len(near_52w_high)}"]])
    dash_ws.update("A3", [headers] + near_52w_high.values.tolist())

    print(f"Updated Master_Data ({len(out_df)} stocks) & Dashboard ({len(near_52w_high)} breakout stocks).")

if __name__ == "__main__":
    main()
