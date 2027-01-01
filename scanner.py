# -*- coding: utf-8 -*-
"""
台股自動掃描策略機器人 (Scanner Bot) - V60.5 黑龍放寬量能與雙軌獨立版

【版本資訊】
Base Version: V60.0
Update V59.4 ~ V59.8:
1. 新增策略 D「DKQS轉多」、策略 E「底部變色」。
2. 整合 TWSE/TPEX 官方行情 ＋ yfinance 60m 即時分時彙整，解決美服 1d 日線延遲。
3. 直接由官方最新掛牌清單產生代碼，消除下市代碼 404 並補齊新股。
Update V59.9:
1. 策略 A 拆分為雙軌：軌道 1「拉回佈局」＋ 軌道 2「黑龍洗盤」。
2. 策略 E 回歸純粹富途 JGZB888 藍線地板第一槍，以未截斷密碼原值破除 0 值鈍化並加嚴地板防追高。
3. 歷史績效追蹤補上 30 日里程碑 (perf_30d)。
Update V60.0:
1. 移除策略 A、B 的墓碑線排除與 20 日扣抵值排除。
2. 策略 A 軌道 1 多頭排列還原為 MA10 > MA20 > MA60。
3. 策略 B 成交量門檻改看 5 日均量 >= 1000 張。
Update V60.1:
1. 策略 A 軌道 1 與軌道 2 量能徹底脫鉤。
2. 軌道 1 (拉回佈局)：量能微放寬至 <= 1.15 倍 5 日均量 或 較昨日量縮。
3. 軌道 2 (黑龍洗盤)：量能放寬至 0.5 ~ 2.5 倍 5 日均量；開高壓回黑 K、收盤容許 -3% ~ +5% (不強制收紅)、
   收盤守前低、拿掉 1% 下影線與 5% 均線糾結門檻。
"""

import yfinance as yf
import pandas as pd
import twstock
import requests
import urllib3
import json
import os
import math
import numpy as np
from datetime import datetime, time as dt_time, timedelta
import pytz
import time

try:
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except Exception:
    pass

# ==========================================
# 1. 資料庫管理
# ==========================================
DB_INDUSTRY = 'cmoney_industry_cache.json'
DB_HISTORY = 'history.json'
DATA_JSON = 'data.json'

def load_json(filename):
    if os.path.exists(filename):
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                return json.load(f)
        except:
            return {}
    return {}

def save_json(filename, data):
    with open(filename, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

# ==========================================
# 1.5 官方收盤報價 + yfinance 60m 分時彙整補齊
# ==========================================
def _to_float(val):
    try:
        s = str(val).replace(',', '').strip()
        if not s or s in ('--', '---', 'X', 'N/A', 'nan', 'None'):
            return None
        return float(s)
    except Exception:
        return None

def _parse_tw_date(date_str):
    try:
        s = str(date_str).replace('/', '').replace('-', '').strip()
        if len(s) == 8 and s.isdigit():
            return pd.Timestamp(datetime.strptime(s, "%Y%m%d").date())
        if len(s) == 7 and s.isdigit():
            year = int(s[:3]) + 1911
            return pd.Timestamp(datetime(year, int(s[3:5]), int(s[5:7])).date())
    except Exception:
        pass
    return None

def _to_tw_naive_index(idx):
    """安全轉換為台灣時區日期 (避免 UTC 直接去時區造成日期少一天)"""
    if idx.tz is not None:
        return idx.tz_convert('Asia/Taipei').tz_localize(None)
    return idx

def fetch_official_daily_quotes():
    """
    抓取證交所 (TWSE) 與櫃買中心 (TPEX) 最新官方 OHLCV 與最新掛牌代碼。
    """
    quotes = {}
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'application/json, text/plain, */*',
        'Referer': 'https://www.twse.com.tw/zh/trading/historical/stock-day-all.html'
    }

    # 1. 上市 (TWSE RWD)
    twse_cnt = 0
    try:
        res = requests.get(
            "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY_ALL?response=json",
            headers=headers, timeout=20, verify=False
        )
        if res.ok and res.text.strip().startswith('{'):
            payload = res.json()
            q_date = _parse_tw_date(payload.get("date", ""))
            if payload.get("stat") == "OK" and q_date is not None and payload.get("data"):
                for row in payload["data"]:
                    if len(row) < 8: continue
                    code = str(row[0]).strip()
                    if len(code) != 4 or not code.isdigit(): continue
                    name = str(row[1]).strip()
                    vol = _to_float(row[2])
                    o = _to_float(row[4])
                    h = _to_float(row[5])
                    l = _to_float(row[6])
                    c = _to_float(row[7])
                    if None not in (o, h, l, c, vol) and c > 0:
                        quotes[code] = {
                            "date": q_date, "market": "TW", "name": name,
                            "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
                        }
                        twse_cnt += 1
                print(f"✅ 已取得 TWSE RWD 官方行情 (日期: {q_date.strftime('%Y/%m/%d')}, 筆數: {twse_cnt})")
    except Exception as e:
        print(f"⚠️ TWSE RWD 無法連線，切換 OpenAPI: {e}")

    # 1b. 上市備援 (TWSE OpenAPI)
    if twse_cnt == 0:
        try:
            res = requests.get(
                "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL",
                headers=headers, timeout=20, verify=False
            )
            if res.ok:
                rows = res.json()
                twse_date_str = ""
                for row in rows:
                    code = str(row.get("Code", "")).strip()
                    if len(code) != 4 or not code.isdigit(): continue
                    name = str(row.get("Name", "")).strip()
                    q_date = _parse_tw_date(row.get("Date", ""))
                    if q_date is None: continue
                    vol = _to_float(row.get("TradeVolume"))
                    o = _to_float(row.get("OpeningPrice"))
                    h = _to_float(row.get("HighestPrice"))
                    l = _to_float(row.get("LowestPrice"))
                    c = _to_float(row.get("ClosingPrice"))
                    if None not in (o, h, l, c, vol) and c > 0:
                        quotes[code] = {
                            "date": q_date, "market": "TW", "name": name,
                            "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
                        }
                        twse_cnt += 1
                        twse_date_str = q_date.strftime('%Y/%m/%d')
                print(f"✅ 已取得 TWSE OpenAPI 行情 (日期: {twse_date_str}, 筆數: {twse_cnt}) [若日期延遲將由 yfinance 60m 自動補齊]")
        except Exception as e:
            print(f"⚠️ TWSE OpenAPI 抓取失敗: {e}")

    # 2. 上櫃 (TPEX OpenAPI)
    try:
        res = requests.get(
            "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes",
            headers=headers, timeout=20, verify=False
        )
        if res.ok:
            rows = res.json()
            tpex_cnt = 0
            tpex_date_str = ""
            for row in rows:
                code = str(row.get("SecuritiesCompanyCode", "")).strip()
                if len(code) != 4 or not code.isdigit(): continue
                name = str(row.get("CompanyName", "")).strip()
                q_date = _parse_tw_date(row.get("Date", ""))
                if q_date is None: continue
                vol = _to_float(row.get("TradingShares"))
                o = _to_float(row.get("Open"))
                h = _to_float(row.get("High"))
                l = _to_float(row.get("Low"))
                c = _to_float(row.get("Close"))
                if None not in (o, h, l, c, vol) and c > 0:
                    quotes[code] = {
                        "date": q_date, "market": "TWO", "name": name,
                        "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
                    }
                    tpex_cnt += 1
                    tpex_date_str = q_date.strftime('%Y/%m/%d')
            print(f"✅ 已取得 TPEX 官方行情 (日期: {tpex_date_str}, 筆數: {tpex_cnt})")
    except Exception as e:
        print(f"⚠️ TPEX OpenAPI 抓取失敗: {e}")

    return quotes

def extract_ticker_df(data, ticker, batch_len):
    if data is None or data.empty:
        return pd.DataFrame()
    df = pd.DataFrame()
    if batch_len > 1:
        if isinstance(data.columns, pd.MultiIndex) and ticker in data.columns.levels[0]:
            df = data[ticker].copy()
    else:
        df = data.copy()
    if df.empty:
        return df
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.droplevel(0)
    return df

def resample_intraday_to_daily(df_intra, required_cols):
    """
    將 yfinance 60m 即時分時資料依台灣日期彙整為日 K 棒。
    Yahoo 分時端點為即時串流，收盤當下即有當日完整價格，不受 1d 歷史表延遲影響。
    """
    if df_intra is None or df_intra.empty:
        return pd.DataFrame()
    if not all(col in df_intra.columns for col in required_cols):
        return pd.DataFrame()

    df_clean = df_intra[required_cols].dropna(subset=['Open', 'High', 'Low', 'Close']).copy()
    if df_clean.empty:
        return pd.DataFrame()

    df_clean.index = _to_tw_naive_index(df_clean.index)
    df_clean['Volume'] = df_clean['Volume'].fillna(0)

    daily = df_clean.groupby(df_clean.index.normalize()).agg({
        'Open': 'first',
        'High': 'max',
        'Low': 'min',
        'Close': 'last',
        'Volume': 'sum'
    }).dropna(subset=['Open', 'High', 'Low', 'Close'])

    daily = daily[daily['Close'] > 0]
    return daily

def merge_recent_daily(df_long, df_recent_daily, required_cols):
    """
    將 60m 彙整出的最新日 K 棒補齊或更新進 2 年歷史 DataFrame。
    """
    if df_recent_daily is None or df_recent_daily.empty:
        return df_long

    df_long = df_long.copy()
    df_long.index = _to_tw_naive_index(df_long.index).normalize()
    df_long = df_long[~df_long.index.duplicated(keep='last')]

    last_long_date = df_long.index[-1]
    newer_rows = df_recent_daily[df_recent_daily.index > last_long_date]
    if not newer_rows.empty:
        df_long = pd.concat([df_long, newer_rows[required_cols]]).sort_index()
        df_long = df_long[~df_long.index.duplicated(keep='last')]
    elif df_recent_daily.index[-1] == last_long_date:
        idx = df_long.index[-1]
        for col in ['Open', 'High', 'Low', 'Close']:
            df_long.loc[idx, col] = df_recent_daily[col].iloc[-1]
        if df_recent_daily['Volume'].iloc[-1] > 0 and df_long.loc[idx, 'Volume'] <= 0:
            df_long.loc[idx, 'Volume'] = df_recent_daily['Volume'].iloc[-1]

    return df_long

def merge_official_quote(df, raw_code, official_quotes):
    """
    若官方收盤日期 >= 目前 DataFrame 最新日期，則補齊或以官方精準收盤 OHLCV 覆核。
    若官方日期較舊 (例如 TWSE OpenAPI 停在昨日)，則保留 60m 抓到的今日最新 K 棒不覆蓋。
    """
    if df.empty or raw_code not in official_quotes:
        return df

    df.index = _to_tw_naive_index(df.index).normalize()

    q = official_quotes[raw_code]
    q_date = q["date"].normalize()
    last_date = pd.Timestamp(df.index[-1]).normalize()

    if q_date > last_date:
        new_row = pd.DataFrame(
            [{"Open": q["Open"], "High": q["High"], "Low": q["Low"], "Close": q["Close"], "Volume": q["Volume"]}],
            index=[q_date]
        )
        df = pd.concat([df, new_row]).sort_index()
        df = df[~df.index.duplicated(keep='last')]
    elif q_date == last_date:
        idx = df.index[-1]
        df.loc[idx, "Open"] = q["Open"]
        df.loc[idx, "High"] = q["High"]
        df.loc[idx, "Low"] = q["Low"]
        df.loc[idx, "Close"] = q["Close"]
        df.loc[idx, "Volume"] = q["Volume"]

    return df

# ==========================================
# 2. 產業分類解析邏輯
# ==========================================
def get_stock_group(code, db_data):
    group = "其他"
    if code in db_data:
        raw_data = db_data[code]
        if isinstance(raw_data, dict):
            if 'sub' in raw_data and raw_data['sub']: group = raw_data['sub']
            elif 'main' in raw_data and raw_data['main']: group = raw_data['main']
            elif 'industry' in raw_data: group = raw_data['industry']
        elif isinstance(raw_data, str):
            group = raw_data
    elif code in twstock.codes:
        if code in twstock.codes and twstock.codes[code].group:
            group = twstock.codes[code].group.replace("工業", "").replace("業", "")
    
    if not isinstance(group, str): group = str(group)
    return group

def get_all_tickers(official_quotes=None):
    """
    優先使用 TWSE / TPEX 即時官方掛牌名單 (排除已下市與轉市舊代碼，補齊新股)；
    若官方端點異常則自動退回 twstock 清單。
    """
    twse_codes = []
    tpex_codes = []

    if official_quotes:
        for code, info in official_quotes.items():
            if info.get("market") == "TW":
                twse_codes.append(code)
            elif info.get("market") == "TWO":
                tpex_codes.append(code)

    ticker_list = []
    if len(twse_codes) >= 500:
        ticker_list.extend([f"{code}.TW" for code in sorted(set(twse_codes))])
    else:
        for code in twstock.twse:
            if len(code) == 4 and code.isdigit():
                ticker_list.append(f"{code}.TW")

    if len(tpex_codes) >= 300:
        ticker_list.extend([f"{code}.TWO" for code in sorted(set(tpex_codes))])
    else:
        for code in twstock.tpex:
            if len(code) == 4 and code.isdigit():
                ticker_list.append(f"{code}.TWO")

    print(f"📋 本次掃描全市場標的數: {len(ticker_list)} 檔 (上市: {sum(1 for t in ticker_list if t.endswith('.TW'))}, 上櫃: {sum(1 for t in ticker_list if t.endswith('.TWO'))})")
    return ticker_list

# ==========================================
# 3. 策略邏輯 (V60.1)
# ==========================================

def check_strategy_original(df):
    """
    策略 A：拉回佈局 (V60.5 四軌獨立版：溫和拉回 ＋ 黑龍洗盤 ＋ 月線/布林反包 ＋ 低檔糾結紅劍站回)
    - 軌道 1 (拉回佈局)：MA10 > MA20 > MA60；低波動量縮整理。
    - 軌道 2 (黑龍洗盤)：量能 0.5~2.5 倍 5 日均量；開高壓回黑 K、收盤容許 -3%~+5%、收盤守前低。
    - 軌道 3 (反包洗盤)：昨日洗盤黑 K ＋ 今日實質紅 K (>=2%) 吞噬昨日實體、低點踩月線或布林下通道。
    - 軌道 4 (紅劍站回)：多排或極致糾結 (<5%) 剛翻揚；前日壓在短均線下或盤中回測均線，今日紅劍站穩三線，
                        具預熱量能 (MV5 >= 0.9*MV20) 且當日不爆量 (0.35~1.4倍)，專抓 2471 11/09 與 6690 11/30 型態。
    """
    if len(df) < 310: return False, None

    close = df['Close']
    open_p = df['Open']
    high = df['High']
    volume = df['Volume']
    low = df['Low']

    ma5 = close.rolling(5).mean()
    ma10 = close.rolling(10).mean()
    ma12 = close.rolling(12).mean()
    ma20 = close.rolling(20).mean()
    ma60 = close.rolling(60).mean()
    ma120 = close.rolling(120).mean()
    ma240 = close.rolling(240).mean()
    ma300 = close.rolling(300).mean()
    std20 = close.rolling(20).std()

    vol_ma5 = volume.rolling(5).mean()
    vol_ma20 = volume.rolling(20).mean()

    curr_c = float(close.iloc[-1])
    curr_o = float(open_p.iloc[-1])
    curr_h = float(high.iloc[-1])
    curr_v = float(volume.iloc[-1])
    curr_l = float(low.iloc[-1])

    prev_c = float(close.iloc[-2])
    prev_o = float(open_p.iloc[-2])
    prev_l = float(low.iloc[-2])
    prev_v = float(volume.iloc[-2])
    prev2_c = float(close.iloc[-3])
    if prev_c <= 0 or curr_c <= 0 or prev_l <= 0: return False, None

    curr_ma5 = float(ma5.iloc[-1])
    prev_ma5 = float(ma5.iloc[-2])
    curr_ma10 = float(ma10.iloc[-1])
    prev_ma10 = float(ma10.iloc[-2])
    curr_ma12 = float(ma12.iloc[-1])
    curr_ma20 = float(ma20.iloc[-1])
    prev_ma20 = float(ma20.iloc[-2])
    curr_ma60 = float(ma60.iloc[-1])
    curr_ma120 = float(ma120.iloc[-1])
    curr_ma240 = float(ma240.iloc[-1])
    curr_ma300 = float(ma300.iloc[-1])
    curr_std20 = float(std20.iloc[-1])

    curr_vol_ma5 = float(vol_ma5.iloc[-1])
    curr_vol_ma20 = float(vol_ma20.iloc[-1])

    # === 1. 基本過濾 (長線保護 + 流動性) ===
    check_vals = [
        curr_ma5, prev_ma5, curr_ma10, prev_ma10, curr_ma12, curr_ma20, prev_ma20,
        curr_ma60, curr_ma120, curr_ma240, curr_ma300, curr_std20, curr_vol_ma5, curr_vol_ma20
    ]
    if any(math.isnan(v) or v <= 0 for v in check_vals): return False, None
    if curr_vol_ma5 < 1000000: return False, None
    if curr_c <= curr_ma120 or curr_c <= curr_ma60: return False, None

    # === 2. 指標與布林通道計算 ===
    bias_ma60 = (curr_c - curr_ma60) / curr_ma60
    bias_ma20 = (curr_c - curr_ma20) / curr_ma20
    mas = [curr_ma5, curr_ma10, curr_ma20]
    ma_divergence = (max(mas) - min(mas)) / min(mas)
    daily_range_pct = (curr_h - curr_l) / prev_c
    entity_pct = abs(curr_c - curr_o) / prev_c
    upper_shadow_pct = (curr_h - max(curr_c, curr_o)) / prev_c
    daily_chg = (curr_c - prev_c) / prev_c
    vol_ratio = curr_v / curr_vol_ma5

    curr_bb_lower = curr_ma20 - (curr_std20 * 2)
    above_ma300 = curr_c >= curr_ma300

    # ==========================================
    # 軌道 1：原版溫和拉回佈局
    # ==========================================
    not_break_prev_low = not ((prev_l - curr_l) / prev_l > 0.015)
    vol_ok_pullback = (vol_ratio <= 1.15) or (prev_v > 0 and curr_v < prev_v)
    cond_pullback = (
        above_ma300
        and not_break_prev_low
        and vol_ok_pullback
        and (curr_c > curr_ma12)
        and (curr_ma10 > curr_ma20) and (curr_ma20 > curr_ma60)
        and bias_ma60 < 0.25
        and ma_divergence < 0.08
        and daily_range_pct < 0.045
        and entity_pct < 0.025
    )

    # ==========================================
    # 軌道 2：標準黑龍洗盤
    # ==========================================
    vol_ok_dragon = (0.50 <= vol_ratio <= 2.50)
    support_ok_dragon = (
        (curr_c > curr_ma20)
        or (curr_c >= curr_ma5 and curr_c >= curr_ma20 * 0.97)
    )
    near_ma5_dragon = (curr_ma5 * 0.96 <= curr_c <= curr_ma5 * 1.08)

    cond_black_dragon = (
        above_ma300
        and (curr_c > curr_ma240)
        and (curr_ma10 >= curr_ma60 * 0.98)
        and bias_ma60 < 0.40
        and bias_ma20 <= 0.12
        and vol_ok_dragon
        and (curr_o > prev_c)
        and (curr_c < curr_o)
        and (-0.03 <= daily_chg <= 0.05)
        and (entity_pct <= 0.07)
        and (curr_c >= prev_l)
        and support_ok_dragon
        and near_ma5_dragon
    )

    # ==========================================
    # 軌道 3：月線 / 布林下通道兩日反包起漲
    # ==========================================
    prev_is_washout = (prev_c < prev_o) or (prev_c < prev2_c)
    curr_is_strong_red = (curr_c > curr_o) and (daily_chg >= 0.02)
    engulf_body = curr_c >= max(prev_o, prev_c)

    bar_range = curr_h - curr_l
    close_near_high = (bar_range > 0) and (((curr_h - curr_c) / bar_range) <= 0.35)

    two_day_low = min(curr_l, prev_l)
    touched_ma20_or_lower_bb = (
        (two_day_low <= curr_ma20 * 1.03)
        and (two_day_low >= curr_bb_lower * 0.97)
    )
    reclaimed_ma20 = (
        (curr_c > curr_ma20)
        and (curr_c >= curr_ma5 * 0.98)
        and (bias_ma20 <= 0.18)
    )

    cond_rebound_engulf = (
        above_ma300
        and (curr_c > curr_ma240)
        and (bias_ma60 < 0.45)
        and (0.55 <= vol_ratio <= 2.50)
        and prev_is_washout
        and curr_is_strong_red
        and engulf_body
        and close_near_high
        and touched_ma20_or_lower_bb
        and reclaimed_ma20
    )

    # ==========================================
    # 軌道 4：低位階糾結 / 多排紅劍試盤站回 (2471 11/09 ＋ 6690 11/30)
    # ==========================================
    strict_bull_ma = (curr_ma5 > curr_ma10 > curr_ma20 > curr_ma60) and (curr_ma20 >= prev_ma20)
    coiled_ready_ma = (
        (ma_divergence < 0.05)
        and (curr_ma5 >= prev_ma5)
        and (curr_ma20 >= prev_ma20 * 0.995)
    )
    ma_ready_sword = strict_bull_ma or coiled_ready_ma

    # 昨日仍壓在任一短均線下方，或今日盤中低點回測均線帶，且今日收盤一舉站上 5/10/20MA
    prev_under_short_ma = prev_c <= max(prev_ma5, prev_ma10, prev_ma20)
    low_touched_ma_band = curr_l <= max(mas) * 1.015
    reclaimed_all_short_ma = (curr_c > curr_ma5) and (curr_c > curr_ma10) and (curr_c > curr_ma20)

    # 籌碼預熱 (MV5 接近或大於 MV20) ＋ 試盤當天不爆天量
    vol_warmup_sword = curr_vol_ma5 >= curr_vol_ma20 * 0.90
    vol_ok_sword = vol_warmup_sword and (0.35 <= vol_ratio <= 1.40)

    cond_red_sword = (
        (curr_c > curr_ma240)                     # 站上年線保護
        and ma_ready_sword                        # 多頭排列 或 極致糾結剛翻揚
        and (ma_divergence < 0.08)                # 短均線維持起漲位階不發散
        and (bias_ma60 < 0.20)                    # 季線乖離 < 20% (防高檔出貨)
        and (bias_ma20 < 0.09)                    # 緊貼月線 9% 內 (留給起漲長紅緩衝)
        and (prev_under_short_ma or low_touched_ma_band)
        and reclaimed_all_short_ma                # 今日收盤站上 5/10/20MA
        and (curr_c >= curr_o)                    # 實體紅 K 或紅十字
        and (0.005 <= daily_chg <= 0.085)         # 實質收紅 (+0.5% ~ +8.5%，擋漲停)
        and (entity_pct <= 0.075)                 # 紅 K 實體 <= 7.5%
        and (upper_shadow_pct >= 0.010)           # 至少 1.0% 上影線 (防 1.5% 邊緣漏抓)
        and (daily_range_pct <= 0.12)             # 容許紅劍上影線振幅至 12%
        and (curr_l >= curr_ma20 * 0.97)          # 盤中回測守住月線支撐帶
        and vol_ok_sword
    )
    if cond_pullback or cond_black_dragon or cond_rebound_engulf or cond_red_sword:
        if cond_pullback:
            tag_name = "拉回佈局"
        elif cond_black_dragon:
            tag_name = "黑龍洗盤"
        elif cond_rebound_engulf:
            tag_name = "反包洗盤"
        else:
            tag_name = "紅劍站回"
        return True, {
            "tag": tag_name,
            "price": round(curr_c, 2),
            "ma5": round(curr_ma5, 2),
            "ma10": round(curr_ma10, 2),
            "ma20": round(curr_ma20, 2),
            "ma300": round(curr_ma300, 2)
        }

    return False, None
def check_strategy_vcp_pro(df):
    """
    策略 B：Strict VCP (V60.0)
    - 已移除墓碑線排除與 20 日扣抵值排除
    - 成交量門檻改看 5日均量 >= 1000張 (避開縮量矛盾與 60m 漏尾盤量問題)
    """
    try:
        close = df['Close']
        low = df['Low']
        volume = df['Volume']

        if len(close) < 310: return False, None

        ma10 = close.rolling(10).mean()
        ma20 = close.rolling(20).mean()
        ma50 = close.rolling(50).mean()
        ma150 = close.rolling(150).mean()
        ma200 = close.rolling(200).mean()
        ma60 = close.rolling(60).mean()
        ma300 = close.rolling(300).mean()
        
        ma120 = close.rolling(120).mean()
        ma240 = close.rolling(240).mean()
        
        std20 = close.rolling(20).std()
        bb_upper = ma20 + (std20 * 2)
        bb_lower = ma20 - (std20 * 2)
        bb_width = (bb_upper - bb_lower) / ma20

        vol_ma5 = volume.rolling(5).mean()
        vol_ma20 = volume.rolling(20).mean()

        curr_c = float(close.iloc[-1])
        curr_l = float(low.iloc[-1])
        prev_l = float(low.iloc[-2])

        curr_ma20 = float(ma20.iloc[-1])
        curr_ma50 = float(ma50.iloc[-1])
        curr_ma150 = float(ma150.iloc[-1])
        curr_ma200 = float(ma200.iloc[-1])
        curr_ma60 = float(ma60.iloc[-1])
        curr_ma300 = float(ma300.iloc[-1])
        curr_ma120 = float(ma120.iloc[-1])
        curr_ma240 = float(ma240.iloc[-1])
        curr_bb_width = float(bb_width.iloc[-1])
        curr_vol_ma5 = float(vol_ma5.iloc[-1])
        curr_vol_ma20 = float(vol_ma20.iloc[-1])

        # === 0. 破底防線 ===
        if prev_l > 0 and (prev_l - curr_l) / prev_l > 0.015: return False, None

        # === 1. 硬指標與長線多頭排列 ===
        if math.isnan(curr_ma300) or curr_c < curr_ma300: return False, None
        if math.isnan(curr_ma60) or curr_c <= curr_ma60: return False, None
        if math.isnan(curr_ma120) or math.isnan(curr_ma240): return False, None
        if not (curr_ma60 > curr_ma120 > curr_ma240): return False, None

        # === 2. 量能門檻與遞減 (改看 5日均量 >= 1000張 且 5日均量 <= 20日均量) ===
        if math.isnan(curr_vol_ma5) or math.isnan(curr_vol_ma20): return False, None
        if curr_vol_ma5 < 1000000: return False, None
        if curr_vol_ma5 > curr_vol_ma20: return False, None

        # === 3. 趨勢與 52 週位階 ===
        if curr_c < curr_ma200: return False, None
        if curr_ma200 <= float(ma200.iloc[-20]): return False, None
        if curr_c < curr_ma150: return False, None

        high_52w = close.iloc[-250:].max()
        low_52w = close.iloc[-250:].min()
        if curr_c < low_52w * 1.3: return False, None
        if curr_c < high_52w * 0.75: return False, None

        # === 4. 波動收縮 ===
        if curr_bb_width > 0.15: return False, None
        if curr_c < curr_ma20 * 0.98: return False, None

        def calc_retrace(series):
            peak = series.max()
            trough = series.min()
            return (peak - trough) / peak if peak > 0 else 1.0

        r1 = calc_retrace(close.iloc[-60:])
        r2 = calc_retrace(close.iloc[-20:])
        r3 = calc_retrace(close.iloc[-10:])
        
        if not (r1 > r2 > r3): return False, None

    except Exception:
        return False, None

    return True, {
        "tag": "Strict-VCP",
        "price": round(curr_c, 2),
        "ma5": round(close.rolling(5).mean().iloc[-1], 2),
        "ma10": round(ma10.iloc[-1], 2),
        "ma20": round(curr_ma20, 2),
        "ma150": round(curr_ma150, 2),
        "ma200": round(curr_ma200, 2),
        "ma300": round(curr_ma300, 2),
        "bb_width": round(curr_bb_width * 100, 1)
    }

def check_strategy_n_shape(df):
    """
    策略 C：N字形上攻 (V59.3 純粹窒息量樞紐版)
    專抓收盤價在兩年新高下緣 (放寬至9%)，且今日量縮一半以上、未大幅偏離 5MA 的蓄勢極品
    """
    try:
        if len(df) < 250: return False, None

        close = df['Close']
        high = df['High']
        low = df['Low']
        volume = df['Volume']

        curr_c = float(close.iloc[-1])
        curr_v = float(volume.iloc[-1])
        prev_v = float(volume.iloc[-2])
        
        ma5 = close.rolling(5).mean()
        ma10 = close.rolling(10).mean()
        ma20 = close.rolling(20).mean()
        ma60 = close.rolling(60).mean()
        ma120 = close.rolling(120).mean()
        ma240 = close.rolling(240).mean()
        ma300 = close.rolling(300).mean()

        curr_ma5 = float(ma5.iloc[-1])
        curr_ma10 = float(ma10.iloc[-1])
        curr_ma20 = float(ma20.iloc[-1])
        curr_ma60 = float(ma60.iloc[-1])
        curr_ma120 = float(ma120.iloc[-1])
        curr_ma240 = float(ma240.iloc[-1])
        curr_ma300 = float(ma300.iloc[-1])

        if math.isnan(curr_ma240) or curr_c < curr_ma240: return False, None
        if not (curr_ma60 > curr_ma120): return False, None

        highs_window = high.iloc[-30:-3]
        if len(highs_window) == 0: return False, None
        
        peak_high = float(highs_window.max())
        peak_pos_in_slice = np.argmax(highs_window.values)
        peak_abs_pos = len(df) - 30 + peak_pos_in_slice

        pullback_zone = low.iloc[peak_abs_pos : -1]
        if len(pullback_zone) < 2: return False, None
        pullback_low = float(pullback_zone.min())

        historical_high = float(high.max())
        if peak_high < historical_high * 0.97: return False, None

        if pullback_low <= 0: return False, None
        if peak_high / pullback_low < 1.08: return False, None

        near_peak = (curr_c >= peak_high * 0.91) and (curr_c <= peak_high * 1.02)
        short_trend_up = (curr_c > curr_ma5) and (curr_c > curr_ma10)

        ma5_bias = (curr_c - curr_ma5) / curr_ma5 if curr_ma5 > 0 else 1.0
        not_overextended = ma5_bias <= 0.025
        volume_contraction = curr_v <= (prev_v * 0.5)

        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if vol_ma5 < 800000: return False, None

        if near_peak and short_trend_up and not_overextended and volume_contraction:
            return True, {
                "tag": "N字形",
                "price": round(curr_c, 2),
                "ma5": round(curr_ma5, 2),
                "ma10": round(curr_ma10, 2),
                "ma20": round(curr_ma20, 2),
                "ma300": round(curr_ma300, 2) if not math.isnan(curr_ma300) else 0.0
            }

        return False, None
    except Exception:
        return False, None

def check_strategy_dkqs(df):
    """
    策略 D：DKQS轉多 (富途牛牛 12/50 EXPMA 綠帶翻紅帶)
    """
    try:
        if len(df) < 250: return False, None

        close = df['Close']
        volume = df['Volume']

        exp1 = close.ewm(span=12, adjust=False).mean()
        exp2 = close.ewm(span=50, adjust=False).mean()

        curr_c = float(close.iloc[-1])
        curr_exp1, prev_exp1 = float(exp1.iloc[-1]), float(exp1.iloc[-2])
        curr_exp2, prev_exp2 = float(exp2.iloc[-1]), float(exp2.iloc[-2])

        ma5 = close.rolling(5).mean()
        ma10 = close.rolling(10).mean()
        ma20 = close.rolling(20).mean()
        ma240 = close.rolling(240).mean()
        ma300 = close.rolling(300).mean()

        curr_ma5 = float(ma5.iloc[-1])
        curr_ma10 = float(ma10.iloc[-1])
        curr_ma20 = float(ma20.iloc[-1])
        curr_ma240 = float(ma240.iloc[-1])
        curr_ma300 = float(ma300.iloc[-1])

        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if vol_ma5 < 800000: return False, None
        if math.isnan(curr_ma240) or curr_c < curr_ma240: return False, None

        just_turned_red = (prev_exp1 <= prev_exp2) and (curr_exp1 > curr_exp2)
        white_up = curr_exp1 > prev_exp1

        bias_exp1 = (curr_c - curr_exp1) / curr_exp1 if curr_exp1 > 0 else 1.0
        above_and_safe = (curr_c > curr_exp1) and (bias_exp1 <= 0.05)

        if just_turned_red and white_up and above_and_safe:
            return True, {
                "tag": "DKQS轉多",
                "price": round(curr_c, 2),
                "ma5": round(curr_ma5, 2),
                "ma10": round(curr_ma10, 2),
                "ma20": round(curr_ma20, 2),
                "ma300": round(curr_ma300, 2) if not math.isnan(curr_ma300) else 0.0
            }

        return False, None
    except Exception:
        return False, None

def check_strategy_jgzb_bottom(df):
    """
    策略 E：底部變色 (JGZB888 藍線止跌＋站回5MA第一根帶量紅K版)
    1. 基礎防線：5日均量 >= 800 張，收盤價 > MA(271)。
    2. 超賣背景：近 5 個交易日內曾亮藍線 (密碼數值 < 10 且 收盤 > MA271)，且今日密碼數值 < 25。
    3. 動能轉折：近 2 日處於空頭動能區，今日動能柱縮腳翻揚 (X_4 > 昨日) 且密碼原值勾頭向上。
    4. 止跌表態防接刀：收實體紅K (+1.5% ~ +6.5%)、站上 5MA (乖離 0% ~ +4%)、
                       收盤突破近 3 日最高收盤、今日量 > 昨日量、距 10 日最低收盤 <= 8%。
    """
    try:
        if len(df) < 280: return False, None

        close = df['Close']
        open_p = df['Open']
        high = df['High']
        low = df['Low']
        volume = df['Volume']

        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if math.isnan(vol_ma5) or vol_ma5 < 800000: return False, None

        xma271 = close.rolling(271).mean()
        curr_c = float(close.iloc[-1])
        curr_o = float(open_p.iloc[-1])
        prev_c = float(close.iloc[-2])
        curr_v = float(volume.iloc[-1])
        prev_v = float(volume.iloc[-2])
        curr_xma271 = float(xma271.iloc[-1])
        if prev_c <= 0 or curr_c <= 0 or math.isnan(curr_xma271): return False, None

        # 原公式動能：X_4 與空頭動能
        x_1 = (close * 2 + high + low) / 4 * 10
        x_2 = x_1.ewm(span=13, adjust=False).mean() - x_1.ewm(span=34, adjust=False).mean()
        x_3 = x_2.ewm(span=5, adjust=False).mean()
        x_4 = 2 * (x_2 - x_3) * 5.5

        # 原公式密碼數值
        llv55 = low.rolling(55).min()
        hhv55 = high.rolling(55).max()
        denom = (hhv55 - llv55).replace(0, np.nan)
        rsv55 = (close - llv55) / denom * 100
        k55 = rsv55.ewm(alpha=1/5, adjust=False).mean()
        d55 = k55.ewm(alpha=1/3, adjust=False).mean()
        x_16 = 3 * k55 - 2 * d55
        pw_raw = x_16.ewm(span=3, adjust=False).mean()
        pw = pw_raw.clip(lower=0, upper=100)

        curr_pw = float(pw.iloc[-1])
        curr_pw_raw, prev_pw_raw = float(pw_raw.iloc[-1]), float(pw_raw.iloc[-2])
        curr_x4, prev_x4 = float(x_4.iloc[-1]), float(x_4.iloc[-2])

        ma5 = close.rolling(5).mean()
        ma10 = close.rolling(10).mean()
        ma20 = close.rolling(20).mean()
        curr_ma5 = float(ma5.iloc[-1])
        curr_ma10 = float(ma10.iloc[-1])
        curr_ma20 = float(ma20.iloc[-1])

        check_vals = [curr_pw, curr_pw_raw, prev_pw_raw, curr_x4, prev_x4, curr_ma5, curr_ma10, curr_ma20]
        if any(math.isnan(v) for v in check_vals) or curr_ma5 <= 0:
            return False, None

        # === 1. 超賣藍線背景：近 5 日內曾亮藍線，今日仍在低檔且守年線 MA271 ===
        recent_blue_line = bool(((pw.iloc[-5:] < 10) & (close.iloc[-5:] > xma271.iloc[-5:])).any())
        in_low_zone = recent_blue_line and (curr_pw < 25) and (curr_c > curr_xma271)

        # === 2. 動能止跌翻揚 ===
        had_bear_mom = bool((x_4.iloc[-3:-1] < 0).any())
        is_mom_turn = had_bear_mom and (curr_x4 > prev_x4) and (curr_pw_raw > prev_pw_raw)

        # === 3. 右側表態防接刀：站上 5MA ＋ 實體紅K ＋ 突破近 3 日收盤 ＋ 出量 ===
        min_close_10d = float(close.iloc[-10:].min())
        prev_3d_max_close = float(close.iloc[-4:-1].max())
        if min_close_10d <= 0: return False, None

        rebound_from_low = (curr_c - min_close_10d) / min_close_10d
        bias_ma5 = (curr_c - curr_ma5) / curr_ma5
        daily_chg = (curr_c - prev_c) / prev_c

        is_reversing_up = (
            (curr_c > curr_o)                      # 必須收實體紅K
            and (0.015 <= daily_chg <= 0.065)      # 實質反攻 (+1.5% ~ +6.5%)，擋陰跌也不追漲停
            and (curr_c > curr_ma5)                # 必須站回 5 日線之上，徹底斬斷下跌接刀
            and (bias_ma5 <= 0.04)                 # 剛站上 5MA 4% 內，不追已噴出標的
            and (curr_c > prev_3d_max_close)       # 收盤突破前 3 日最高收盤價
            and (prev_v > 0 and curr_v > prev_v)   # 量能比昨日放大，確認有買盤承接
            and (rebound_from_low <= 0.08)         # 距近 10 日最低收盤 <= 8%
        )

        if in_low_zone and is_mom_turn and is_reversing_up:
            curr_ma300 = float(close.rolling(300).mean().iloc[-1]) if len(df) >= 300 else float('nan')

            return True, {
                "tag": "底部變色",
                "price": round(curr_c, 2),
                "ma5": round(curr_ma5, 2),
                "ma10": round(curr_ma10, 2),
                "ma20": round(curr_ma20, 2),
                "ma300": round(curr_ma300, 2) if not math.isnan(curr_ma300) else 0.0
            }

        return False, None
    except Exception:
        return False, None

# ==========================================
# 4. 更新歷史績效 (改為 K棒數計算)
# ==========================================
def update_history_roi(history_db, official_quotes=None, start_str=None, end_str=None):
    print("正在更新歷史名單績效 (K-Bar ROI Tracking)...")
    tickers_to_check = set()
    
    for date_str, stocks in history_db.items():
        for stock in stocks:
            symbol = stock['id'] + ('.TW' if stock['type'] == '上市' else '.TWO')
            tickers_to_check.add(symbol)

    if not tickers_to_check: return history_db

    print(f"追蹤股票數量: {len(tickers_to_check)}，下載 2 年歷史資料...")
    
    close_df = None
    close_60m_daily = None
    try:
        if start_str and end_str:
            data = yf.download(list(tickers_to_check), start=start_str, end=end_str, auto_adjust=True, threads=True, progress=False)
        else:
            data = yf.download(list(tickers_to_check), period="2y", auto_adjust=True, threads=True, progress=False)
        
        if isinstance(data, pd.DataFrame):
            if 'Close' in data.columns and isinstance(data.columns, pd.MultiIndex):
                close_df = data['Close']
            elif 'Close' in data.columns:
                if len(tickers_to_check) == 1:
                    ticker = list(tickers_to_check)[0]
                    close_df = pd.DataFrame({ticker: data['Close']})
                else:
                    close_df = data['Close']
            else:
                close_df = data
        
        if close_df is not None:
            close_df.index = _to_tw_naive_index(close_df.index).normalize()

        try:
            data_60m = yf.download(list(tickers_to_check), period="5d", interval="60m", auto_adjust=True, threads=True, progress=False)
            if isinstance(data_60m, pd.DataFrame) and not data_60m.empty:
                c60 = None
                if 'Close' in data_60m.columns and isinstance(data_60m.columns, pd.MultiIndex):
                    c60 = data_60m['Close']
                elif 'Close' in data_60m.columns:
                    if len(tickers_to_check) == 1:
                        ticker = list(tickers_to_check)[0]
                        c60 = pd.DataFrame({ticker: data_60m['Close']})
                    else:
                        c60 = data_60m['Close']
                if c60 is not None and not c60.empty:
                    c60 = c60.copy()
                    c60.index = _to_tw_naive_index(c60.index)
                    close_60m_daily = c60.groupby(c60.index.normalize()).last()
        except Exception:
            close_60m_daily = None
            
    except Exception as e:
        print(f"Error downloading history data: {e}")
        return history_db

    if close_df is None or close_df.empty:
        print("⚠️ 無法取得歷史股價資料，跳過 ROI 更新。")
        return history_db

    def get_stock_series(ticker_symbol, dataframe):
        try:
            target_col = None
            if ticker_symbol in dataframe.columns:
                target_col = ticker_symbol
            elif ticker_symbol.split('.')[0] in dataframe.columns:
                target_col = ticker_symbol.split('.')[0]
            else:
                simple_code = ticker_symbol.split('.')[0]
                for col in dataframe.columns:
                    if simple_code == str(col).split('.')[0]:
                        target_col = col
                        break
            
            if not target_col: return None
            return dataframe[target_col].dropna()
        except: return None

    def parse_record_date(date_str):
        formats = ["%Y/%m/%d", "%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"]
        for fmt in formats:
            try: return datetime.strptime(date_str, fmt).date()
            except ValueError: continue
        return None

    for date_str, stocks in history_db.items():
        record_date_obj = parse_record_date(date_str)
        if not record_date_obj: continue
        
        record_ts = pd.Timestamp(record_date_obj)

        for stock in stocks:
            symbol = stock['id'] + ('.TW' if stock['type'] == '上市' else '.TWO')
            buy_price = float(stock['buy_price'])
            
            series = get_stock_series(symbol, close_df)
            if series is None or series.empty: continue

            series.index = _to_tw_naive_index(series.index).normalize()
            series = series[~series.index.duplicated(keep='last')]

            if close_60m_daily is not None and not close_60m_daily.empty:
                s60 = get_stock_series(symbol, close_60m_daily)
                if s60 is not None and not s60.empty:
                    s60.index = _to_tw_naive_index(s60.index).normalize()
                    newer = s60[s60.index > series.index[-1]]
                    if not newer.empty:
                        series = pd.concat([series, newer]).sort_index()
                        series = series[~series.index.duplicated(keep='last')]
                    elif s60.index[-1] == series.index[-1]:
                        series.iloc[-1] = s60.iloc[-1]

            if official_quotes and stock['id'] in official_quotes:
                q = official_quotes[stock['id']]
                q_date = q["date"].normalize()
                last_date = pd.Timestamp(series.index[-1]).normalize()
                if q_date > last_date:
                    series = pd.concat([series, pd.Series([q["Close"]], index=[q_date])]).sort_index()
                    series = series[~series.index.duplicated(keep='last')]
                elif q_date == last_date:
                    series.iloc[-1] = q["Close"]

            try:
                start_idx = series.index.searchsorted(record_ts)
                if start_idx >= len(series): continue
            except Exception: continue

            current_idx = len(series) - 1
            bars_held = current_idx - start_idx
            stock['days_held'] = int(bars_held) 

            latest_price = float(series.iloc[-1])
            roi = round(((latest_price - buy_price) / buy_price) * 100, 2)
            
            stock['latest_price'] = round(latest_price, 2)
            stock['roi'] = roi
            
            if len(series) >= 2:
                prev_price = float(series.iloc[-2])
                stock['daily_change'] = round(((latest_price - prev_price) / prev_price) * 100, 2)

            targets = [
                (1, 'perf_1d'),
                (5, 'perf_5d'),
                (10, 'perf_10d'),
                (20, 'perf_20d'),
                (30, 'perf_30d'),
                (60, 'perf_60d'),
                (120, 'perf_120d')
            ]

            for bar_threshold, field_name in targets:
                if bars_held >= bar_threshold:
                    target_idx = start_idx + bar_threshold
                    if target_idx < len(series):
                        lock_price = float(series.iloc[target_idx])
                        lock_roi = round(((lock_price - buy_price) / buy_price) * 100, 2)
                        stock[field_name] = lock_roi

    print("歷史績效更新完成 (K-Bar Based)。")
    return history_db

# ==========================================
# 5. 主程式
# ==========================================
def run_scanner():
    tw_tz = pytz.timezone('Asia/Taipei')
    now = datetime.now(tw_tz)
    start_str = (now - timedelta(days=740)).strftime('%Y-%m-%d')
    end_str = (now + timedelta(days=2)).strftime('%Y-%m-%d')

    official_quotes = fetch_official_daily_quotes()
    
    industry_db = load_json(DB_INDUSTRY)
    history_db = load_json(DB_HISTORY)
    
    history_db = update_history_roi(history_db, official_quotes, start_str, end_str)
    save_json(DB_HISTORY, history_db)
    print("✅ history.json 已更新最新報價與 ROI。")

    full_list = get_all_tickers(official_quotes)
    print(f"開始掃描全市場... 時間: {now.strftime('%H:%M:%S')}")
    
    daily_results = []
    batch_size = 100 
    required_cols = ['Close', 'Volume', 'Low', 'High', 'Open']
    
    for i in range(0, len(full_list), batch_size):
        batch = full_list[i:i+batch_size]
        try:
            data = yf.download(batch, start=start_str, end=end_str, group_by='ticker', threads=True, progress=False, auto_adjust=True)
            try:
                data_60m = yf.download(batch, period="5d", interval="60m", group_by='ticker', threads=True, progress=False, auto_adjust=True)
            except Exception:
                data_60m = pd.DataFrame()
            
            for ticker in batch:
                try:
                    raw_code = ticker.split('.')[0]
                    df = extract_ticker_df(data, ticker, len(batch))
                    if df.empty or not all(col in df.columns for col in required_cols): continue

                    df = df.dropna(subset=required_cols)
                    if df.empty: continue

                    df_intra = extract_ticker_df(data_60m, ticker, len(batch))
                    df_recent_daily = resample_intraday_to_daily(df_intra, required_cols)
                    df = merge_recent_daily(df, df_recent_daily, required_cols)
                    df = merge_official_quote(df, raw_code, official_quotes)

                    is_match_1, info_1 = check_strategy_original(df)
                    is_match_2, info_2 = check_strategy_vcp_pro(df)
                    is_match_3, info_3 = check_strategy_n_shape(df)
                    is_match_4, info_4 = check_strategy_dkqs(df)
                    is_match_5, info_5 = check_strategy_jgzb_bottom(df)
                    
                    final_match = False
                    final_info = {}
                    strategy_tags = []

                    if is_match_1:
                        final_match = True
                        final_info = info_1
                        strategy_tags.append(info_1["tag"])
                    if is_match_2:
                        final_match = True
                        if not final_info: final_info = info_2
                        strategy_tags.append("Strict-VCP")
                    if is_match_3:
                        final_match = True
                        if not final_info: final_info = info_3
                        strategy_tags.append("N字形")
                    if is_match_4:
                        final_match = True
                        if not final_info: final_info = info_4
                        strategy_tags.append("DKQS轉多")
                    if is_match_5:
                        final_match = True
                        if not final_info: final_info = info_5
                        strategy_tags.append("底部變色")
                    
                    if final_match:
                        name = raw_code
                        if raw_code in twstock.codes: name = twstock.codes[raw_code].name
                        elif raw_code in official_quotes and official_quotes[raw_code].get("name"):
                            name = official_quotes[raw_code]["name"]
                        group = get_stock_group(raw_code, industry_db)
                        if raw_code not in industry_db: industry_db[raw_code] = group
                        
                        try:
                            prev_c = df['Close'].iloc[-2]
                            change_rate = round((final_info['price'] - prev_c) / prev_c * 100, 2)
                        except:
                            change_rate = 0.0
                            
                        tags_str = " & ".join(strategy_tags)
                        
                        note_ma300 = round(final_info.get('ma300', 0), 2)
                        note_str = f"{tags_str} / MA300 {note_ma300}"

                        stock_entry = {
                            "id": raw_code,
                            "name": name,
                            "group": group,
                            "type": "上櫃" if ".TWO" in ticker else "上市",
                            "price": final_info['price'], 
                            "ma5": final_info['ma5'],
                            "ma10": final_info['ma10'],
                            "changeRate": change_rate,
                            "isValid": True,
                            "note": note_str,
                            "buy_price": final_info['price'], 
                            "latest_price": final_info['price'], 
                            "roi": 0.0, 
                            "daily_change": change_rate,
                            "perf_1d": None, "perf_5d": None, "perf_10d": None,
                            "perf_20d": None, "perf_30d": None, "perf_60d": None, "perf_120d": None
                        }
                        daily_results.append(stock_entry)
                        k_date = pd.Timestamp(df.index[-1]).strftime('%Y/%m/%d')
                        print(f" -> Found: {raw_code} {name} [{tags_str}] (K棒:{k_date}, 價:{final_info['price']})")
                        
                except Exception: continue
        except Exception: continue
        time.sleep(1.0)

    save_json(DB_INDUSTRY, industry_db)
    
    print(f"掃描結束，共發現 {len(daily_results)} 檔。更新 data.json...")
    data_payload = {
        "date": now.strftime("%Y/%m/%d %H:%M:%S"),
        "source": "GitHub Actions",
        "list": daily_results
    }
    save_json(DATA_JSON, data_payload)

    current_time = now.time()
    market_open = dt_time(9, 0, 0)
    market_close = dt_time(13, 30, 0)
    is_market_session = market_open <= current_time <= market_close

    if is_market_session:
        print(f"⚠️ 現在是盤中時間 ({current_time.strftime('%H:%M')})，跳過 History 新增歸檔。")
    else:
        if current_time > market_close:
            record_date_str = now.strftime("%Y/%m/%d")
        else:
            yesterday = now - timedelta(days=1)
            record_date_str = yesterday.strftime("%Y/%m/%d")

        print(f"✅ 盤後時段，準備將新資料歸檔至 History: {record_date_str}")
        
        if daily_results:
            existing_ids = set()
            for date_key, stocks in history_db.items():
                for s in stocks:
                    existing_ids.add(s['id'])
            
            unique_results = []
            for stock in daily_results:
                if stock['id'] in existing_ids:
                    print(f" ⟳ Skip duplicate in history: {stock['id']} {stock['name']}")
                else:
                    unique_results.append(stock)
            
            if unique_results:
                history_db[record_date_str] = unique_results
                sorted_history = dict(sorted(history_db.items(), reverse=True))
                save_json(DB_HISTORY, sorted_history)
                print(f"History.json 新增 {len(unique_results)} 筆資料 (已過濾重複)。")
            else:
                print("今日所有掃描結果均已存在於歷史紀錄中，不新增任何資料。")
        else:
            print("今日無符合策略標的，不新增 History。")

    return daily_results

if __name__ == "__main__":
    run_scanner()
