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

def get_or_create_worksheet(spreadsheet, title, rows=3500, cols=15):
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
    return eq_df[["instrument_key", "trading_symbol"]]

def format_candle_date(ts_str):
    # "2026-07-16T00:00:00+05:30" -> "16/07/26"
    try:
        d = dt.datetime.strptime(ts_str[:10], "%Y-%m-%d")
        return d.strftime("%d/%m/%y")
    except Exception:
        return ts_str[:10]

def fetch_single_history(token, inst_key, symbol, from_date, to_date):
    host = "api" + "." + "upstox" + "." + "com"
    encoded_key = urllib.parse.quote(inst_key, safe="")
    url = f"https://{host}/v2/historical-candle/{encoded_key}/day/{to_date}/{from_date}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0"
    }

        err_msg = "max_retries"
    for attempt in range(2):
        try:
            r = requests.get(url, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(0.6)
                continue
            if r.status_code == 200:
                candles = r.json().get("data", {}).get("candles", [])
                if candles:
                    valid = [c for c in candles if c[2] is not None and c[3] is not None and c[2] > 0 and c[3] > 0]
                    if not valid:
                        return symbol, None, "no_valid_candles"

                    max_52w_c = max(valid, key=lambda c: c[2])
                    h52 = round(float(max_52w_c[2]), 2)
                    h52_date = format_candle_date(max_52w_c[0])

                    min_52w_c = min(valid, key=lambda c: c[3])
                    l52 = round(float(min_52w_c[3]), 2)
                    l52_date = format_candle_date(min_52w_c[0])

                    return symbol, [h52, h52_date, l52, l52_date], "ok"
                return symbol, None, "empty_candles"
            return symbol, None, f"http_{r.status_code}:{r.text[:80]}"
        except Exception as e:
            time.sleep(0.3)
            err_msg = str(e)
    return symbol, None, f"err:{err_msg}"

def get_or_update_52w_ref(spreadsheet, token, eq_df):
    ref_ws = get_or_create_worksheet(spreadsheet, REF_52W_TAB, rows=3500, cols=10)
    ist = pytz.timezone("Asia/Kolkata")
    now_ist = dt.datetime.now(ist)
    today_str = now_ist.strftime("%Y-%m-%d")

    existing_vals = ref_ws.get_all_values()
    if len(existing_vals) > 10 and existing_vals[0][0] == f"REF_V4:{today_str}":
        ref_map = {}
        for r in existing_vals[2:]:
            if len(r) >= 5 and r[0]:
                try:
                    ref_map[r[0]] = [float(r[1]), r[2], float(r[3]), r[4]]
                except ValueError:
                    continue
        if len(ref_map) > 1500:
            print(f"Loaded {len(ref_map)} symbols from {REF_52W_TAB} cache.")
            return ref_map

    to_date = today_str
    from_date = (now_ist - dt.timedelta(days=366)).strftime("%Y-%m-%d")

    # પહેલા 1 સ્ટોક (ABB અથવા પહેલો સ્ટોક) ટેસ્ટ કરીને લોગમાં પ્રિન્ટ કરો
    test_row = eq_df[eq_df["trading_symbol"] == "ABB"].iloc[0] if "ABB" in eq_df["trading_symbol"].values else eq_df.iloc[0]
    t_sym, t_stats, t_status = fetch_single_history(token, test_row["instrument_key"], test_row["trading_symbol"], from_date, to_date)
    print(f"Sample History Check ({t_sym} | {test_row['instrument_key']}): status={t_status}, data={t_stats}")

    ref_rows = []
    ref_map = {}

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {
            executor.submit(
                fetch_single_history, token, row["instrument_key"], row["trading_symbol"],
                from_date, to_date
            ): row["trading_symbol"]
            for _, row in eq_df.iterrows()
        }
        for future in as_completed(futures):
            sym, stats, _ = future.result()
            if stats:
                ref_map[sym] = stats
                ref_rows.append([sym] + stats)

    print(f"Total 52W History fetched: {len(ref_rows)} / {len(eq_df)}")
    if len(ref_rows) > 100:
        ref_rows.sort(key=lambda x: x[0])
        ref_headers = ["Symbol", "52W High", "52W High Date", "52W Low", "52W Low Date"]
        ref_ws.clear()
        ref_ws.update("A1", [[f"REF_V4:{today_str}", f"Total Symbols: {len(ref_rows)}"]])
        ref_ws.update("A2", [ref_headers] + ref_rows)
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

    ref_map = get_or_update_52w_ref(spreadsheet, token, eq_df)
    quotes = fetch_market_quotes(token, eq_df["instrument_key"].tolist())

    ist = pytz.timezone("Asia/Kolkata")
    now_ist = dt.datetime.now(ist)
    ist_now_str = now_ist.strftime("%d/%m/%y %H:%M:%S")
    today_date_label = now_ist.strftime("%d/%m/%y")

    rows = []
    for _, row in eq_df.iterrows():
        sym = row["trading_symbol"]
        q = quotes.get(f"NSE_EQ:{sym}") or quotes.get(row["instrument_key"])
        if not q:
            continue

        ohlc = q.get("ohlc") or {}
        ltp = round(float(q.get("last_price") or 0), 2)
        high_p = round(float(ohlc.get("high") or 0), 2)
        low_p = round(float(ohlc.get("low") or 0), 2)

        if ltp <= 0:
            continue

        stats = ref_map.get(sym)
        if stats:
            h52, h52_date, l52, l52_date = stats
            if high_p > h52:
                h52 = high_p
                h52_date = today_date_label
            if 0 < low_p < l52:
                l52 = low_p
                l52_date = today_date_label
        else:
            h52, h52_date = high_p, ""
            l52, l52_date = low_p, ""

        rows.append([sym, ltp, h52, h52_date, l52, l52_date])

    rows.sort(key=lambda x: x[0])

    headers = ["Symbol", "LTP", "52W High", "52W High Date", "52W Low", "52W Low Date"]

    master_ws = get_or_create_worksheet(spreadsheet, MASTER_TAB, rows=3500, cols=10)
    master_ws.clear()
    master_ws.update("B2", [[f"Last Updated: {ist_now_str} IST", f"Total Stocks: {len(rows)}"]])
    master_ws.update("B5", [headers] + rows, value_input_option="USER_ENTERED")

    last_row = 5 + len(rows)
    if len(rows) > 0:
        num_fmt = {"numberFormat": {"type": "NUMBER", "pattern": "0.00"}}
        master_ws.format(f"C6:D{last_row}", num_fmt)
        master_ws.format(f"F6:F{last_row}", num_fmt)

    print(f"Updated {MASTER_TAB} from cell B5 with {len(rows)} stocks.")

if __name__ == "__main__":
    main()
