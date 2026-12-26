import os
import io
import gzip
import json
import time
import requests
import pandas as pd
import gspread
from oauth2client.service_account import ServiceAccountCredentials
import datetime as dt
import pytz

# ================= CONFIG =================
TOKEN_SHEET_NAME = "Upstox_Option_Chain"
TOKEN_TAB_NAME = "CurrentExp.Dec15"
TOKEN_CELL = "B1"

NEW_SHEET_NAME = "Upstox_3000Stock_52weekhi/low"
DASHBOARD_TAB = "Dashboard"
MASTER_TAB = "Master_Data"

# માર્કેટ ટાઈમ (9:15 AM થી 3:35 PM IST) માટે False રાખ્યું છે
DEFAULT_FORCE_RUN = False
# ==========================================

def is_market_open():
    # GitHub Actions માંથી force_run True હોય તો માર્કેટ બંધ હોય તો પણ ચાલશે
    env_force = os.getenv("FORCE_RUN", "").lower() == "true"
    if DEFAULT_FORCE_RUN or env_force:
        return True

    ist = pytz.timezone("Asia/Kolkata")
    now = dt.datetime.now(ist)
    if now.weekday() >= 5:  # શનિવાર-રવિવાર બંધ
        return False

    mins = now.hour * 60 + now.minute
    # 9:15 AM (555) થી 3:35 PM (935) IST
    return 555 <= mins <= 935

def get_gspread_client():
    creds_json = json.loads(os.environ["GCP_CREDENTIALS"])
    scope = [
        "https://google.com",
        "https://googleapis.com"
    ]
    creds = ServiceAccountCredentials.from_json_keyfile_dict(creds_json, scope)
    return gspread.authorize(creds)

def get_gspread_client():
    creds_json = json.loads(os.environ["GCP_CREDENTIALS"])
    scope = [
        "https://google.com",
        "https://googleapis.com",
        "https://googleapis.com",
        "https://googleapis.com"
    ]
    creds = ServiceAccountCredentials.from_json_keyfile_dict(creds_json, scope)
    return gspread.authorize(creds)

def fetch_nse_instruments():
    url = "https://upstox.com"
    res = requests.get(url, timeout=30)
    with gzip.GzipFile(fileobj=io.BytesIO(res.content)) as f:
        data = json.loads(f.read().decode("utf-8"))
    df = pd.DataFrame(data)
    eq_df = df[(df["segment"] == "NSE_EQ") & (df["instrument_type"] == "EQ")].copy()
    fno_symbols = set(df[df["segment"] == "NSE_FO"]["underlying_symbol"].dropna().unique())
    eq_df["FNO"] = eq_df["trading_symbol"].apply(lambda x: "FNO" if x in fno_symbols else "CASH")
    return eq_df[["instrument_key", "trading_symbol", "name", "FNO"]]

def fetch_market_quotes(token, instrument_keys):
    base_url = "https://upstox.com"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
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

def get_or_create_worksheet(spreadsheet, title, rows=3500, cols=20):
    try:
        return spreadsheet.worksheet(title)
    except gspread.WorksheetNotFound:
        return spreadsheet.add_worksheet(title=title, rows=rows, cols=cols)

def main():
    if not is_market_open():
        print("Market closed (outside 9:15 AM - 3:35 PM IST). Skipping update.")
        return

    client = get_gspread_client()
    token = get_upstox_token(client)
    eq_df = fetch_nse_instruments()
    quotes = fetch_market_quotes(token, eq_df["instrument_key"].tolist())

    rows = []
    for _, row in eq_df.iterrows():
        sym = row["trading_symbol"]
        q = quotes.get(f"NSE_EQ:{sym}") or quotes.get(row["instrument_key"])
        if not q:
            continue

        ohlc = q.get("ohlc", {})
        ltp = q.get("last_price", 0)
        prev_close = ohlc.get("close", 0)
        open_p = ohlc.get("open", 0)
        high_p = ohlc.get("high", 0)
        low_p = ohlc.get("low", 0)
        vol = q.get("volume", 0)
        w52_high = q.get("fifty_two_week_high", 0)
        w52_low = q.get("fifty_two_week_low", 0)

        if ltp <= 0 or prev_close <= 0:
            continue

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

    spreadsheet = client.open(NEW_SHEET_NAME)
    ist_now = dt.datetime.now(pytz.timezone("Asia/Kolkata")).strftime("%d-%b-%Y %H:%M:%S")

    # 1. Master_Data ટેબમાં તમામ ~3000 સ્ટોક્સ અપડેટ કરો
    master_ws = get_or_create_worksheet(spreadsheet, MASTER_TAB)
    master_ws.clear()
    master_ws.update("A1", [[f"Last Updated: {ist_now} IST", f"Total Stocks: {len(out_df)}"]])
    master_ws.update("A3", [headers] + out_df.values.tolist())

    # 2. Dashboard ટેબમાં Top 52W High નજીકના / Strong સ્ટોક્સ અપડેટ કરો
    dash_ws = get_or_create_worksheet(spreadsheet, DASHBOARD_TAB, rows=500, cols=20)
    near_52w_high = out_df[(out_df["% From 52W High"] <= 3.0) & (out_df["52W High"] > 0)].copy()
    dash_ws.clear()
    dash_ws.update("A1", [[f"52W High Breakout Watch (Within 3%) | Updated: {ist_now} IST"]])
    dash_ws.update("A3", [headers] + near_52w_high.values.tolist())

    print(f"Updated Master_Data ({len(out_df)} stocks) & Dashboard ({len(near_52w_high)} stocks).")

if __name__ == "__main__":
    main()

