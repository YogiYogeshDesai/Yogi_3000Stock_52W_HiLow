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
RECOVERY_TAB = "Low_To_Recovery"
HIGH_BREAKOUT_TAB = "Near_52W_High"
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

def get_or_create_worksheet(spreadsheet, title, rows=3500, cols=16):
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
    eq_df["FNO"] = eq_df["trading_symbol"].apply(lambda x: "FNO" if x in fno_symbols else "")
    return eq_df[["instrument_key", "trading_symbol", "FNO"]]

def format_candle_date(ts_str):
    try:
        d = dt.datetime.strptime(ts_str[:10], "%Y-%m-%d")
        return d.strftime("%d/%m/%y")
    except Exception:
        return ts_str[:10]
def fetch_single_history(token, inst_key, symbol, from_date, to_date, week_cutoff, month_cutoff):
    host = "api" + "." + "upstox" + "." + "com"
    encoded_key = urllib.parse.quote(inst_key, safe="")
    url = f"https://{host}/v2/historical-candle/{encoded_key}/day/{to_date}/{from_date}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0"
    }

    for attempt in range(3):
        try:
            time.sleep(0.15)
            r = requests.get(url, headers=headers, timeout=15)
            if r.status_code == 429:
                time.sleep(1.5 * (attempt + 1))
                continue
            if r.status_code == 200:
                candles = r.json().get("data", {}).get("candles", [])
                if candles:
                    valid = [c for c in candles if c[2] is not None and c[3] is not None and c[2] > 0 and c[3] > 0]
                    if not valid:
                        return symbol, None

                    max_52w_c = max(valid, key=lambda c: c[2])
                    h52 = round(float(max_52w_c[2]), 2)
                    h52_date = format_candle_date(max_52w_c[0])

                    min_52w_c = min(valid, key=lambda c: c[3])
                    l52 = round(float(min_52w_c[3]), 2)
                    l52_date = format_candle_date(min_52w_c[0])

                    month_c = [c for c in valid if c[0][:10] >= month_cutoff] or valid[:22]
                    m_high = round(float(max(c[2] for c in month_c)), 2)
                    m_low = round(float(min(c[3] for c in month_c)), 2)

                    week_c = [c for c in valid if c[0][:10] >= week_cutoff] or valid[:5]
                    w_high = round(float(max(c[2] for c in week_c)), 2)
                    w_low = round(float(min(c[3] for c in week_c)), 2)

                    return symbol, [w_high, w_low, m_high, m_low, h52, h52_date, l52, l52_date]
            break
        except Exception:
            time.sleep(0.5)
    return symbol, None

def get_or_update_52w_ref(spreadsheet, token, eq_df):
    ref_ws = get_or_create_worksheet(spreadsheet, REF_52W_TAB, rows=3500, cols=12)
    ist = pytz.timezone("Asia/Kolkata")
    now_ist = dt.datetime.now(ist)
    today_str = now_ist.strftime("%Y-%m-%d")

    existing_vals = ref_ws.get_all_values()
    ref_map = {}

    if len(existing_vals) > 2 and existing_vals[0][0] == f"REF_WM52:{today_str}":
        for r in existing_vals[2:]:
            if len(r) >= 9 and r[0]:
                try:
                    ref_map[r[0]] = [
                        float(r[1]), float(r[2]),
                        float(r[3]), float(r[4]),
                        float(r[5]), r[6],
                        float(r[7]), r[8]
                    ]
                except ValueError:
                    continue

    missing_df = eq_df[~eq_df["trading_symbol"].isin(ref_map.keys())].head(650)

    if len(missing_df) == 0:
        print(f"All {len(ref_map)} symbols loaded from {REF_52W_TAB} cache (fast mode).")
        return ref_map

    print(f"Cached: {len(ref_map)} | Fetching next {len(missing_df)} symbols (Week/Month/52W)...")
    to_date = today_str
    from_date = (now_ist - dt.timedelta(days=366)).strftime("%Y-%m-%d")
    week_cutoff = (now_ist - dt.timedelta(days=7)).strftime("%Y-%m-%d")
    month_cutoff = (now_ist - dt.timedelta(days=30)).strftime("%Y-%m-%d")

    new_count = 0
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {
            executor.submit(
                fetch_single_history, token, row["instrument_key"], row["trading_symbol"],
                from_date, to_date, week_cutoff, month_cutoff
            ): row["trading_symbol"]
            for _, row in missing_df.iterrows()
        }
        for future in as_completed(futures):
            sym, stats = future.result()
            if stats:
                ref_map[sym] = stats
                new_count += 1

    print(f"Fetched {new_count} new symbols. Total cached now: {len(ref_map)}")
    if len(ref_map) > 0:
        ref_rows = [[sym] + val for sym, val in sorted(ref_map.items())]
        ref_headers = ["Symbol", "Week High", "Week Low", "Month High", "Month Low", "52W High", "52W High Date", "52W Low", "52W Low Date"]
        ref_ws.clear()
        ref_ws.update("A1", [[f"REF_WM52:{today_str}", f"Total Symbols: {len(ref_rows)}"]])
        ref_ws.update("A2", [ref_headers] + ref_rows)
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

def calc_days_ago(date_str, today_date):
    if not date_str:
        return ""
    try:
        d = dt.datetime.strptime(date_str, "%d/%m/%y").date()
        return int(max(0, (today_date - d).days))
    except Exception:
        return ""

def parse_dmy(date_str):
    if not date_str:
        return dt.datetime.min
    try:
        return dt.datetime.strptime(date_str, "%d/%m/%y")
    except Exception:
        return dt.datetime.min

def apply_sheet_formatting(spreadsheet, ws, last_row, status_col_idx, last_col_idx=12):
    sheet_id = ws.id
    meta = spreadsheet.fetch_sheet_metadata()
    requests_body = []
    for s in meta.get("sheets", []):
        if s["properties"]["sheetId"] == sheet_id:
            existing_rules = s.get("conditionalFormats", [])
            for idx in range(len(existing_rules) - 1, -1, -1):
                requests_body.append({
                    "deleteConditionalFormatRule": {"sheetId": sheet_id, "index": idx}
                })

    # 1. Summary Header (Row 2: B2:G2) ફોર્મેટિંગ
    requests_body.append({
        "repeatCell": {
            "range": {
                "sheetId": sheet_id,
                "startRowIndex": 1, "endRowIndex": 2,
                "startColumnIndex": 1, "endColumnIndex": 7
            },
            "cell": {
                "userEnteredFormat": {
                    "backgroundColor": {"red": 0.16, "green": 0.24, "blue": 0.36},
                    "textFormat": {"foregroundColor": {"red": 1.0, "green": 1.0, "blue": 1.0}, "bold": True, "fontSize": 9},
                    "horizontalAlignment": "CENTER",
                    "verticalAlignment": "MIDDLE",
                    "wrapStrategy": "WRAP"
                }
            },
            "fields": "userEnteredFormat(backgroundColor,textFormat,horizontalAlignment,verticalAlignment,wrapStrategy)"
        }
    })

    # 2. Summary Values (Row 3: B3:G3) ફોર્મેટિંગ
    requests_body.append({
        "repeatCell": {
            "range": {
                "sheetId": sheet_id,
                "startRowIndex": 2, "endRowIndex": 3,
                "startColumnIndex": 1, "endColumnIndex": 7
            },
            "cell": {
                "userEnteredFormat": {
                    "backgroundColor": {"red": 0.94, "green": 0.96, "blue": 0.99},
                    "textFormat": {"foregroundColor": {"red": 0.10, "green": 0.15, "blue": 0.25}, "bold": True, "fontSize": 11},
                    "horizontalAlignment": "CENTER",
                    "verticalAlignment": "MIDDLE"
                }
            },
            "fields": "userEnteredFormat(backgroundColor,textFormat,horizontalAlignment,verticalAlignment)"
        }
    })

    # Summary Box (B2:G3) ને બોર્ડર આપો
    border_style = {"style": "SOLID", "width": 1, "color": {"red": 0.75, "green": 0.80, "blue": 0.88}}
    requests_body.append({
        "updateBorders": {
            "range": {
                "sheetId": sheet_id,
                "startRowIndex": 1, "endRowIndex": 3,
                "startColumnIndex": 1, "endColumnIndex": 7
            },
            "top": border_style, "bottom": border_style,
            "left": border_style, "right": border_style,
            "innerHorizontal": border_style, "innerVertical": border_style
        }
    })

    # 3. Main Table Header (Row 5: B5 થી છેલ્લા કોલમ સુધી) ફોર્મેટિંગ
    requests_body.append({
        "repeatCell": {
            "range": {
                "sheetId": sheet_id,
                "startRowIndex": 4, "endRowIndex": 5,
                "startColumnIndex": 1, "endColumnIndex": last_col_idx
            },
            "cell": {
                "userEnteredFormat": {
                    "backgroundColor": {"red": 0.12, "green": 0.31, "blue": 0.47},
                    "textFormat": {"foregroundColor": {"red": 1.0, "green": 1.0, "blue": 1.0}, "bold": True, "fontSize": 10},
                    "horizontalAlignment": "CENTER",
                    "verticalAlignment": "MIDDLE",
                    "wrapStrategy": "WRAP"
                }
            },
            "fields": "userEnteredFormat(backgroundColor,textFormat,horizontalAlignment,verticalAlignment,wrapStrategy)"
        }
    })

    def add_text_rule(col_start, col_end, text_val, bg_rgb, fg_rgb, bold=True):
        requests_body.append({
            "addConditionalFormatRule": {
                "rule": {
                    "ranges": [{
                        "sheetId": sheet_id,
                        "startRowIndex": 5,
                        "endRowIndex": last_row,
                        "startColumnIndex": col_start,
                        "endColumnIndex": col_end
                    }],
                    "booleanRule": {
                        "condition": {
                            "type": "TEXT_EQ",
                            "values": [{"userEnteredValue": text_val}]
                        },
                        "format": {
                            "backgroundColor": bg_rgb,
                            "textFormat": {"foregroundColor": fg_rgb, "bold": bold}
                        }
                    }
                },
                "index": 0
            }
        })

    # 4. FNO માટે વાદળી બેકગ્રાઉન્ડ
    add_text_rule(1, 2, "FNO", {"red": 0.85, "green": 0.92, "blue": 0.99}, {"red": 0.05, "green": 0.25, "blue": 0.55})

    # 5. Status કોલમ માટે કલર રૂલ્સ
    if status_col_idx is not None:
        green_bg = {"red": 0.85, "green": 0.92, "blue": 0.83}
        green_fg = {"red": 0.10, "green": 0.42, "blue": 0.15}
        yellow_bg = {"red": 1.0, "green": 0.95, "blue": 0.80}
        yellow_fg = {"red": 0.55, "green": 0.38, "blue": 0.0}
        red_bg = {"red": 0.96, "green": 0.80, "blue": 0.80}
        red_fg = {"red": 0.65, "green": 0.10, "blue": 0.10}

        add_text_rule(status_col_idx, status_col_idx + 1, "Strong Recovery", green_bg, green_fg)
        add_text_rule(status_col_idx, status_col_idx + 1, "NEW 52W HIGH", green_bg, green_fg)
        add_text_rule(status_col_idx, status_col_idx + 1, "Recovering", yellow_bg, yellow_fg, bold=False)
        add_text_rule(status_col_idx, status_col_idx + 1, "Within 3% of High", yellow_bg, yellow_fg, bold=False)
        add_text_rule(status_col_idx, status_col_idx + 1, "Near 52W Low", red_bg, red_fg)

    if requests_body:
        spreadsheet.batch_update({"requests": requests_body})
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
    today_date = now_ist.date()
    ist_now_str = now_ist.strftime("%d/%m/%y %H:%M:%S")
    today_date_label = now_ist.strftime("%d/%m/%y")

    rows = []
    recovery_rows = []
    breakout_rows = []

    new_52w_high_cnt = 0
    new_52w_low_cnt = 0
    strong_rec_cnt = 0

    for _, row in eq_df.iterrows():
        sym = row["trading_symbol"]
        fno_tag = row["FNO"]
        q = quotes.get(f"NSE_EQ:{sym}") or quotes.get(row["instrument_key"])
        if not q:
            continue

        ohlc = q.get("ohlc") or {}
        ltp = round(float(q.get("last_price") or 0), 2)
        prev_close = round(float(ohlc.get("close") or 0), 2)
        high_p = round(float(ohlc.get("high") or 0), 2)
        low_p = round(float(ohlc.get("low") or 0), 2)

        if ltp <= 0:
            continue

        chg_pct = round(((ltp - prev_close) / prev_close) * 100, 2) if prev_close > 0 else 0.0

        stats = ref_map.get(sym)
        if stats:
            w_high, w_low, m_high, m_low, h52, h52_date, l52, l52_date = stats

            if high_p > 0:
                w_high = round(max(w_high, high_p), 2)
                m_high = round(max(m_high, high_p), 2)
                if high_p >= h52:
                    h52 = high_p
                    h52_date = today_date_label

            if low_p > 0:
                w_low = round(min(w_low, low_p), 2)
                m_low = round(min(m_low, low_p), 2)
                if low_p <= l52:
                    l52 = low_p
                    l52_date = today_date_label
        else:
            w_high, w_low = high_p, low_p
            m_high, m_low = high_p, low_p
            h52, h52_date = high_p, ""
            l52, l52_date = low_p, ""

        low_days_ago = calc_days_ago(l52_date, today_date)

        if h52_date == today_date_label and h52 > 0:
            new_52w_high_cnt += 1
        if l52_date == today_date_label and l52 > 0:
            new_52w_low_cnt += 1

        rows.append([
            fno_tag, sym, ltp,
            w_high, w_low,
            m_high, m_low,
            h52, h52_date,
            l52, l52_date, low_days_ago
        ])

        if l52 > 0:
            rec_rs = round(ltp - l52, 2)
            rec_pct = round(((ltp - l52) / l52) * 100, 2)
            dist_high_pct = round(((h52 - ltp) / h52) * 100, 2) if h52 > 0 else 999.0

            if rec_pct <= 5.0:
                status = "Near 52W Low"
            elif rec_pct >= 20.0:
                status = "Strong Recovery"
                strong_rec_cnt += 1
            else:
                status = "Recovering"

            recovery_rows.append([
                fno_tag, sym, ltp, l52, l52_date, low_days_ago,
                h52, h52_date, rec_rs, rec_pct, dist_high_pct, status
            ])

            if h52 > 0 and dist_high_pct <= 3.0:
                bo_status = "NEW 52W HIGH" if h52_date == today_date_label else "Within 3% of High"
                breakout_rows.append([
                    fno_tag, sym, ltp, chg_pct, h52, h52_date,
                    dist_high_pct, l52, rec_pct, bo_status
                ])

    num_fmt = {"numberFormat": {"type": "NUMBER", "pattern": "0.00"}}
    int_fmt = {"numberFormat": {"type": "NUMBER", "pattern": "0"}}
    summary_header = [["Updated (IST)", "Total Stocks", "New 52W High", "New 52W Low", "Strong Recovery (>20%)", "Near 52W High (<=3%)"]]
    summary_values = [[ist_now_str, len(rows), new_52w_high_cnt, new_52w_low_cnt, strong_rec_cnt, len(breakout_rows)]]

    # 1. Master_Data અપડેટ
    rows.sort(key=lambda x: (-parse_dmy(x[10]).toordinal(), x[1]))
    master_headers = [
        "FNO", "Symbol", "LTP",
        "Week High", "Week Low",
        "Month High", "Month Low",
        "52W High", "52W High Date",
        "52W Low", "52W Low Date", "Low Days Ago"
    ]
    master_ws = get_or_create_worksheet(spreadsheet, MASTER_TAB, rows=3500, cols=16)
    master_ws.clear()
    master_ws.update("B2", summary_header + summary_values)
    master_ws.update("B5", [master_headers] + rows, value_input_option="USER_ENTERED")
    if rows:
        lr = 5 + len(rows)
        master_ws.format(f"D6:I{lr}", num_fmt)
        master_ws.format(f"K6:K{lr}", num_fmt)
        master_ws.format(f"M6:M{lr}", int_fmt)
        apply_sheet_formatting(spreadsheet, master_ws, lr, None, 13)

    # 2. Low_To_Recovery અપડેટ (52W High Date સાથે)
    recovery_rows.sort(key=lambda x: (-x[9], x[1]))
    rec_headers = [
        "FNO", "Symbol", "LTP", "52W Low", "52W Low Date", "Low Days Ago",
        "52W High", "52W High Date", "Recovery Rs.", "Recovery %", "From 52W High %", "Status"
    ]
    rec_ws = get_or_create_worksheet(spreadsheet, RECOVERY_TAB, rows=3500, cols=15)
    rec_ws.clear()
    rec_ws.update("B2", summary_header + summary_values)
    rec_ws.update("B5", [rec_headers] + recovery_rows, value_input_option="USER_ENTERED")
    if recovery_rows:
        rr = 5 + len(recovery_rows)
        rec_ws.format(f"D6:E{rr}", num_fmt)
        rec_ws.format(f"G6:G{rr}", int_fmt)
        rec_ws.format(f"H6:H{rr}", num_fmt)
        rec_ws.format(f"J6:L{rr}", num_fmt)
        apply_sheet_formatting(spreadsheet, rec_ws, rr, 12, 13)

    # 3. Near_52W_High બ્રેકઆઉટ ટેબ અપડેટ
    breakout_rows.sort(key=lambda x: (x[6], -x[3], x[1]))
    bo_headers = [
        "FNO", "Symbol", "LTP", "Day Chg %", "52W High", "52W High Date",
        "From 52W High %", "52W Low", "Recovery %", "Breakout Status"
    ]
    bo_ws = get_or_create_worksheet(spreadsheet, HIGH_BREAKOUT_TAB, rows=1500, cols=14)
    bo_ws.clear()
    bo_ws.update("B2", summary_header + summary_values)
    bo_ws.update("B5", [bo_headers] + breakout_rows, value_input_option="USER_ENTERED")
    if breakout_rows:
        br = 5 + len(breakout_rows)
        bo_ws.format(f"D6:F{br}", num_fmt)
        bo_ws.format(f"H6:J{br}", num_fmt)
        apply_sheet_formatting(spreadsheet, bo_ws, br, 10, 11)

    print(f"Updated Master ({len(rows)}), Recovery ({len(recovery_rows)}), Near_52W_High ({len(breakout_rows)}).")

if __name__ == "__main__":
    main()

