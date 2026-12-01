# -*- coding: utf-8 -*-
"""
台股自動掃描策略機器人 (Scanner Bot) - V59.7 上市櫃當日報價雙重補齊版

【版本資訊】
Base Version: V58.4
Update V58.5:
1. [MA定義確認] 代碼中的 MA (rolling) 本身即為 K棒定義，無需修改。
2. [ROI優化] 將歷史績效追蹤從「日曆天」改為「K棒數 (Trading Days)」。
Update V58.8:
1. [策略C極限壓縮] 距離前高的容忍值縮小至 -1% ~ +2%，只抓「貼臉前高」。
Update V58.9:
1. [位階過濾殺手鐧] 新增「歷史新高」位階過濾，近期前高必須是近兩年最高點。
2. [長天期多頭確認] 新增 MA60 > MA120 條件。
Update V59.0:
1. [防追高與量縮樞紐] 新增「不可脫離五日線太遠 (乖離<2.5%)」且「今日比昨日量縮」。
Update V59.1:
1. [極致量縮與柄部放寬] 將量縮條件加嚴為「今日成交量 <= 昨日的 50%」。
2. 將逼近前高的條件放寬至「距離前高 -9% ~ +2% 以內」。
Update V59.3 (回歸純粹型態):
1. [移除不必要條件] 移除 V59.2 的歷史 5 倍爆量條件，避免過度擬合。
2. [確立核心過濾] 嚴格執行「前高距離 -9% ~ +2%」搭配「成交量縮減 50% 以上」的純粹窒息量樞紐點。
Update V59.4:
1. [策略新增] 新增策略 D「DKQS轉多」(富途牛牛 12/50 EXPMA 綠帶翻紅帶起漲第一槍)。
Update V59.5:
1. [策略新增] 新增策略 E「底部變色」(JGZB888 藍線低位變色 ＋ 密碼數值勾頭 ＋ 空頭動能縮減)。
Update V59.6:
1. [報價同步修正] 新增證交所 (TWSE) 與櫃買中心 (TPEX) 官方當日行情補齊機制。
Update V59.7:
1. [TWSE SSL 修正] 針對證交所與櫃買中心 API 加上 verify=False，解決 GitHub Actions OpenSSL 憑證報錯導致上市股未更新的問題。
2. [yfinance 5日短區間補齊] 新增 period="5d" 補抓機制，繞過 yfinance 長區間快取漏掉最後一根 K 棒的 Bug (盤中與盤後皆有效)。

【新增排除條件 (兩策略皆適用)】
1. 墓碑線排除：當日K線只有上引線(>0.2%)，沒有下引線(<0.1%)。
2. 破底排除：當日最低價小於前日最低價 1.5% 以上。
3. 扣抵值排除：當日收盤價 < 20交易日前收盤價 (確保趨勢向上)。

【保留策略說明】
1. 策略 A (拉回佈局): 
  1. 長線保護：收盤 > MA300, MA120, MA60。
  2. 多頭排列：MA10 > MA60 > MA120 > MA240。
  3. 位階安全：乖離率 < 25%。
  4. 均線糾結：差異 < 8%。
  5. 量縮整理：成交量 < 5日均量。
  6. 支撐確認：收盤 > MA12。
  7. K線收斂：當日振幅 < 4.5% 且 實體幅度 < 2.5%。
  8. 流動性：5日均量 > 1000張。
  9. 趨勢支撐：當日收盤 > 20日均線扣抵值。
2. 策略 B (Strict VCP):
  1. 硬指標過濾：股價 > MA300 & > MA60 & 成交量 > 1000張。
  2. 多頭排列：MA60 > MA120 > MA240。
  3. 價格位階：靠近 52 週新高。
  4. 波動收縮：布林帶寬度 < 15%。
  5. 量能遞減：5日均量 < 20日均量。
  6. 回檔收縮：r1(60日) > r2(20日) > r3(10日)。
  7. 趨勢支撐：當日收盤 > 20日均線扣抵值。
3. 策略 C (N字形上攻 - 純粹窒息量樞紐版):
  1. 長線保護：股價必須在年線之上，且 MA60 > MA120。
  2. 創高位階：尋找近30天前高，且該前高必須是「近兩年來的最高點」。
  3. 實質回檔：前高之後的低點，跌落超過 8%。
  4. 柄部起漲：今日收盤價距離前高在 -9% 到 +2% 以內。
  5. 短線轉強：今日收盤價站穩 5MA 與 10MA 之上。
  6. 窒息量防追高：今日成交量 <= 昨日成交量的 50%，且距離 5MA 乖離不超過 2.5%。
4. 策略 D (DKQS轉多):
  1. 基礎防線：5日均量 >= 800張，且收盤價 > 年線 (MA240)。
  2. 綠帶翻紅帶：昨日 EXPMA(12) <= EXPMA(50)，今日 EXPMA(12) > EXPMA(50)。
  3. 白線翻揚：今日 EXPMA(12) > 昨日 EXPMA(12)。
  4. 站穩防追高：今日收盤價 > EXPMA(12)，且距離 EXPMA(12) 乖離率 <= 5%。
5. 策略 E (底部變色 - JGZB888 藍線勾頭版):
  1. 基礎防線：5日均量 >= 800張。
  2. 低位變色藍線：密碼數值 < 10 且 收盤價 > MA(271)。
  3. 底部動能轉折：密碼數值 > 昨日密碼數值 且 空頭動能 > 昨日空頭動能 (賣壓減弱)。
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
# 1.5 官方收盤報價 + yfinance 5d 雙重補齊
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

def fetch_official_daily_quotes():
    """
    抓取證交所 (TWSE) 與櫃買中心 (TPEX) 最新一個交易日的官方 OHLCV。
    使用 verify=False 避免 GitHub Actions 新版 OpenSSL 報 Missing Subject Key Identifier。
    """
    quotes = {}
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}

    # 1. 上市 (TWSE RWD)
    twse_cnt = 0
    try:
        res = requests.get(
            "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY_ALL?response=json",
            headers=headers, timeout=20, verify=False
        )
        if res.ok:
            payload = res.json()
            q_date = _parse_tw_date(payload.get("date", ""))
            if payload.get("stat") == "OK" and q_date is not None and payload.get("data"):
                for row in payload["data"]:
                    if len(row) < 8: continue
                    code = str(row[0]).strip()
                    if len(code) != 4: continue
                    vol = _to_float(row[2])
                    o = _to_float(row[4])
                    h = _to_float(row[5])
                    l = _to_float(row[6])
                    c = _to_float(row[7])
                    if None not in (o, h, l, c, vol) and c > 0:
                        quotes[code] = {
                            "date": q_date, "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
                        }
                        twse_cnt += 1
                print(f"✅ 已取得 TWSE RWD 官方行情 (日期: {q_date.strftime('%Y/%m/%d')}, 筆數: {twse_cnt})")
    except Exception as e:
        print(f"⚠️ TWSE RWD 抓取失敗，嘗試 OpenAPI: {e}")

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
                    if len(code) != 4: continue
                    q_date = _parse_tw_date(row.get("Date", ""))
                    if q_date is None: continue
                    vol = _to_float(row.get("TradeVolume"))
                    o = _to_float(row.get("OpeningPrice"))
                    h = _to_float(row.get("HighestPrice"))
                    l = _to_float(row.get("LowestPrice"))
                    c = _to_float(row.get("ClosingPrice"))
                    if None not in (o, h, l, c, vol) and c > 0:
                        quotes[code] = {
                            "date": q_date, "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
                        }
                        twse_cnt += 1
                        twse_date_str = q_date.strftime('%Y/%m/%d')
                print(f"✅ 已取得 TWSE OpenAPI 行情 (日期: {twse_date_str}, 筆數: {twse_cnt})")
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
                if len(code) != 4: continue
                q_date = _parse_tw_date(row.get("Date", ""))
                if q_date is None: continue
                vol = _to_float(row.get("TradingShares"))
                o = _to_float(row.get("Open"))
                h = _to_float(row.get("High"))
                l = _to_float(row.get("Low"))
                c = _to_float(row.get("Close"))
                if None not in (o, h, l, c, vol) and c > 0:
                    quotes[code] = {
                        "date": q_date, "Open": o, "High": h, "Low": l, "Close": c, "Volume": vol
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

def merge_recent_yf(df_long, df_recent, required_cols):
    """
    繞過 yfinance 長區間快取漏掉最後一根交易日的問題：
    以 period='5d' 抓到的最新 K 棒補齊或更新 2y DataFrame。
    """
    if df_recent is None or df_recent.empty:
        return df_long
    if not all(col in df_recent.columns for col in required_cols):
        return df_long
    df_recent = df_recent.dropna(subset=required_cols)
    if df_recent.empty:
        return df_long

    if df_long.index.tz is not None:
        df_long.index = df_long.index.tz_localize(None)
    if df_recent.index.tz is not None:
        df_recent.index = df_recent.index.tz_localize(None)

    df_long = df_long.copy()
    df_long.index = df_long.index.normalize()
    df_recent = df_recent[required_cols].copy()
    df_recent.index = df_recent.index.normalize()

    last_long_date = df_long.index[-1]
    newer_rows = df_recent[df_recent.index > last_long_date]
    if not newer_rows.empty:
        df_long = pd.concat([df_long, newer_rows]).sort_index()
        df_long = df_long[~df_long.index.duplicated(keep='last')]
    elif df_recent.index[-1] == last_long_date:
        idx = df_long.index[-1]
        for col in required_cols:
            df_long.loc[idx, col] = df_recent[col].iloc[-1]

    return df_long

def merge_official_quote(df, raw_code, official_quotes):
    """
    將官方最新日 K 棒補齊或更新進 DataFrame。
    若為盤中執行且 yfinance 5d 已有較新的即時日期，則保留即時資料不覆蓋。
    """
    if df.empty or raw_code not in official_quotes:
        return df

    if df.index.tz is not None:
        df.index = df.index.tz_localize(None)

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

def get_all_tickers():
    twse = twstock.twse
    tpex = twstock.tpex
    ticker_list = []
    for code in twse:
        if len(code) == 4: ticker_list.append(f"{code}.TW")
    for code in tpex:
        if len(code) == 4: ticker_list.append(f"{code}.TWO")
    return ticker_list

# ==========================================
# 3. 策略邏輯 (V59.7)
# ==========================================

def check_strategy_original(df):
    """
    策略 A：拉回佈局 (含交易日扣抵值過濾)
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
    
    vol_ma5 = volume.rolling(5).mean()
    
    curr_c = float(close.iloc[-1])
    curr_o = float(open_p.iloc[-1])
    curr_h = float(high.iloc[-1])
    curr_v = float(volume.iloc[-1])
    curr_l = float(low.iloc[-1])
    
    prev_c = float(close.iloc[-2])
    prev_l = float(low.iloc[-2])
    
    curr_ma5 = float(ma5.iloc[-1])
    curr_ma10 = float(ma10.iloc[-1])
    curr_ma12 = float(ma12.iloc[-1])
    curr_ma20 = float(ma20.iloc[-1])
    curr_ma60 = float(ma60.iloc[-1])
    curr_ma120 = float(ma120.iloc[-1]) 
    curr_ma240 = float(ma240.iloc[-1])
    curr_ma300 = float(ma300.iloc[-1])
    
    curr_vol_ma5 = float(vol_ma5.iloc[-1])

    # === 0. 風控排除 ===
    upper_shadow = curr_h - max(curr_c, curr_o)
    lower_shadow = min(curr_c, curr_o) - curr_l
    if (upper_shadow / curr_c > 0.002) and (lower_shadow / curr_c < 0.001): return False, None
    if prev_l > 0 and (prev_l - curr_l) / prev_l > 0.015: return False, None
    deduction_20 = float(close.iloc[-20])
    if curr_c < deduction_20: return False, None

    # === 1. 基本過濾 ===
    if math.isnan(curr_ma300): return False, None 
    if curr_c < curr_ma300: return False, None    
    if curr_vol_ma5 < 1000000: return False, None 

    # === 2. 策略核心 ===
    if curr_c <= curr_ma120 or curr_c <= curr_ma60: return False, None
    if math.isnan(curr_ma240): return False, None
    if not (curr_ma10 > curr_ma60 > curr_ma120 > curr_ma240): return False, None
    
    bias_ma60 = (curr_c - curr_ma60) / curr_ma60
    if bias_ma60 >= 0.25: return False, None
    
    mas = [curr_ma5, curr_ma10, curr_ma20]
    ma_divergence = (max(mas) - min(mas)) / min(mas)
    if ma_divergence >= 0.08: return False, None
    
    if curr_v >= curr_vol_ma5: return False, None
    if curr_c <= curr_ma12: return False, None
    
    daily_range_pct = (curr_h - curr_l) / prev_c
    if daily_range_pct >= 0.045: return False, None
    entity_pct = abs(curr_c - curr_o) / prev_c
    if entity_pct >= 0.025: return False, None

    return True, {
        "tag": "拉回佈局",
        "price": round(curr_c, 2),
        "ma5": round(close.rolling(5).mean().iloc[-1], 2),
        "ma10": round(curr_ma10, 2),
        "ma20": round(curr_ma20, 2),
        "ma300": round(curr_ma300, 2)
    }

def check_strategy_vcp_pro(df):
    """
    策略 B：Strict VCP
    """
    try:
        close = df['Close']
        open_p = df['Open']
        high = df['High']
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

        curr_c = float(close.iloc[-1])
        curr_o = float(open_p.iloc[-1])
        curr_h = float(high.iloc[-1])
        curr_l = float(low.iloc[-1])
        curr_v = float(volume.iloc[-1])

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

        # === 0. 風控排除 ===
        upper_shadow = curr_h - max(curr_c, curr_o)
        lower_shadow = min(curr_c, curr_o) - curr_l
        if (upper_shadow / curr_c > 0.002) and (lower_shadow / curr_c < 0.001): return False, None
        if prev_l > 0 and (prev_l - curr_l) / prev_l > 0.015: return False, None
        deduction_20 = float(close.iloc[-20])
        if curr_c < deduction_20: return False, None

        if math.isnan(curr_ma300) or curr_c < curr_ma300: return False, None
        if math.isnan(curr_ma60) or curr_c <= curr_ma60: return False, None
        if math.isnan(curr_ma120) or math.isnan(curr_ma240): return False, None
        if not (curr_ma60 > curr_ma120 > curr_ma240): return False, None
        if curr_v < 1000000: return False, None

        if curr_c < curr_ma200: return False, None
        if curr_ma200 <= float(ma200.iloc[-20]): return False, None
        if curr_c < curr_ma150: return False, None

        high_52w = close.iloc[-250:].max()
        low_52w = close.iloc[-250:].min()
        if curr_c < low_52w * 1.3: return False, None
        if curr_c < high_52w * 0.75: return False, None

        if curr_bb_width > 0.15: return False, None
        if curr_c < curr_ma20 * 0.98: return False, None

        vol_ma5 = volume.rolling(5).mean()
        vol_ma20 = volume.rolling(20).mean()
        if float(vol_ma5.iloc[-1]) > float(vol_ma20.iloc[-1]): return False, None
        if float(vol_ma5.iloc[-1]) < 300000: return False, None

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
        prev_v = float(volume.iloc[-2]) # 取得昨日成交量
        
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

        # ==========================================
        # 🛡️ 條件零：絕對多頭排列
        # ==========================================
        if math.isnan(curr_ma240) or curr_c < curr_ma240: return False, None
        if not (curr_ma60 > curr_ma120): return False, None

        # ==========================================
        # 🎯 條件一：找出 N 字形的「左側高點 (近期前高)」與「底部回檔」
        # ==========================================
        highs_window = high.iloc[-30:-3]
        if len(highs_window) == 0: return False, None
        
        peak_high = float(highs_window.max())
        peak_pos_in_slice = np.argmax(highs_window.values)
        peak_abs_pos = len(df) - 30 + peak_pos_in_slice

        pullback_zone = low.iloc[peak_abs_pos : -1]
        if len(pullback_zone) < 2: return False, None
        pullback_low = float(pullback_zone.min())

        # ==========================================
        # ⭐ 條件二：創歷史新高位階確認
        # ==========================================
        historical_high = float(high.max())
        if peak_high < historical_high * 0.97: return False, None

        # ==========================================
        # 🎯 條件三：有實質洗盤回檔 (高低點落差至少大於 8%)
        # ==========================================
        if pullback_low <= 0: return False, None
        if peak_high / pullback_low < 1.08: return False, None

        # ==========================================
        # 🎯 條件四：柄部起漲 (放寬距離至 9%)
        # ==========================================
        # 今天的收盤價，必須距離前高在 -9% 到 +2% 以內，涵蓋了洗盤剛站上均線的甜蜜點
        near_peak = (curr_c >= peak_high * 0.91) and (curr_c <= peak_high * 1.02)

        # ==========================================
        # 🎯 條件五：短線重回多頭
        # ==========================================
        short_trend_up = (curr_c > curr_ma5) and (curr_c > curr_ma10)

        # ==========================================
        # ⭐ 條件六：極致窒息量與防追高樞紐
        # ==========================================
        # 1. 乖離率 <= 2.5% (緊貼五日線)
        ma5_bias = (curr_c - curr_ma5) / curr_ma5 if curr_ma5 > 0 else 1.0
        not_overextended = ma5_bias <= 0.025
        
        # 2. 今日成交量必須 <= 昨日成交量的一半 (縮量 50% 以上)
        volume_contraction = curr_v <= (prev_v * 0.5)

        # ==========================================
        # 🎯 條件七：成交量基礎過濾
        # ==========================================
        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if vol_ma5 < 800000: return False, None

        # 綜合判定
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

        # 精準還原富途 EXPMA(CLOSE, 12) 與 EXPMA(CLOSE, 50)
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

        # 1. 基礎防線：5日均量 >= 800 張、收盤在年線之上
        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if vol_ma5 < 800000: return False, None
        if math.isnan(curr_ma240) or curr_c < curr_ma240: return False, None

        # 2. 綠帶剛翻紅帶 (昨日 EXP1 <= EXP2，今日 EXP1 > EXP2)
        just_turned_red = (prev_exp1 <= prev_exp2) and (curr_exp1 > curr_exp2)

        # 3. 白線翻揚 (EXP1 向上)
        white_up = curr_exp1 > prev_exp1

        # 4. 收盤站穩白線且防追高 (乖離率 <= 5%)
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
    策略 E：底部變色 (JGZB888 藍線 ＋ 底部勾頭 ＋ 空頭動能縮減)
    """
    try:
        if len(df) < 280: return False, None

        close = df['Close']
        high = df['High']
        low = df['Low']
        volume = df['Volume']

        # 基礎防線：5日均量 >= 800 張
        vol_ma5 = float(volume.rolling(5).mean().iloc[-1])
        if vol_ma5 < 800000: return False, None

        # 1. XMA271 := MA(CLOSE, 271)
        xma271 = close.rolling(271).mean()
        curr_c = float(close.iloc[-1])
        curr_xma271 = float(xma271.iloc[-1])
        if math.isnan(curr_xma271): return False, None

        # 2. 空頭動能計算
        x_1 = (close * 2 + high + low) / 4 * 10
        x_2 = x_1.ewm(span=13, adjust=False).mean() - x_1.ewm(span=34, adjust=False).mean()
        x_3 = x_2.ewm(span=5, adjust=False).mean()
        x_4 = 2 * (x_2 - x_3) * 5.5
        bear_mom = x_4.clip(upper=0)

        # 3. 密碼數值計算 (還原通達信 SMA 權重平滑)
        llv55 = low.rolling(55).min()
        hhv55 = high.rolling(55).max()
        denom = (hhv55 - llv55).replace(0, np.nan)
        rsv55 = (close - llv55) / denom * 100
        k55 = rsv55.ewm(alpha=1/5, adjust=False).mean()
        d55 = k55.ewm(alpha=1/3, adjust=False).mean()
        x_16 = 3 * k55 - 2 * d55
        pw_raw = x_16.ewm(span=3, adjust=False).mean()
        pw = pw_raw.clip(lower=0, upper=100)

        curr_pw, prev_pw = float(pw.iloc[-1]), float(pw.iloc[-2])
        curr_bear, prev_bear = float(bear_mom.iloc[-1]), float(bear_mom.iloc[-2])

        if any(math.isnan(v) for v in [curr_pw, prev_pw, curr_bear, prev_bear]):
            return False, None

        # 4. 方案 2 核心判定：低位變色藍線 + 底部條件 (勾頭且空頭動能縮減)
        is_blue_line = (curr_pw < 10) and (curr_c > curr_xma271)
        is_bottom_hook = (curr_pw > prev_pw) and (curr_bear > prev_bear)

        if is_blue_line and is_bottom_hook:
            curr_ma5 = float(close.rolling(5).mean().iloc[-1])
            curr_ma10 = float(close.rolling(10).mean().iloc[-1])
            curr_ma20 = float(close.rolling(20).mean().iloc[-1])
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
    
    # 這裡只需要下載資料，不需要算今天日期 (因為是看 K 棒相對位置)
    for date_str, stocks in history_db.items():
        for stock in stocks:
            symbol = stock['id'] + ('.TW' if stock['type'] == '上市' else '.TWO')
            tickers_to_check.add(symbol)

    if not tickers_to_check: return history_db

    print(f"追蹤股票數量: {len(tickers_to_check)}，下載 2 年歷史資料...")
    
    close_df = None
    close_5d_df = None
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
        
        if close_df is not None and close_df.index.tz is not None:
            close_df.index = close_df.index.tz_localize(None)

        # 同步抓 5d 補齊 yfinance 2y 漏掉的最後一根
        data_5d = yf.download(list(tickers_to_check), period="5d", auto_adjust=True, threads=True, progress=False)
        if isinstance(data_5d, pd.DataFrame) and not data_5d.empty:
            if 'Close' in data_5d.columns and isinstance(data_5d.columns, pd.MultiIndex):
                close_5d_df = data_5d['Close']
            elif 'Close' in data_5d.columns:
                if len(tickers_to_check) == 1:
                    ticker = list(tickers_to_check)[0]
                    close_5d_df = pd.DataFrame({ticker: data_5d['Close']})
                else:
                    close_5d_df = data_5d['Close']
            if close_5d_df is not None and close_5d_df.index.tz is not None:
                close_5d_df.index = close_5d_df.index.tz_localize(None)
            
    except Exception as e:
        print(f"Error downloading history data: {e}")
        return history_db

    if close_df is None or close_df.empty:
        print("⚠️ 無法取得歷史股價資料，跳過 ROI 更新。")
        return history_db

    # Helper: 取得該股票的 Series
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

    # Helper: 解析日期
    def parse_record_date(date_str):
        formats = ["%Y/%m/%d", "%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"]
        for fmt in formats:
            try: return datetime.strptime(date_str, fmt).date()
            except ValueError: continue
        return None

    # 開始遍歷歷史紀錄
    for date_str, stocks in history_db.items():
        record_date_obj = parse_record_date(date_str)
        if not record_date_obj: continue
        
        # 將 datetime.date 轉為 pd.Timestamp 以便比對 Index
        record_ts = pd.Timestamp(record_date_obj)

        for stock in stocks:
            symbol = stock['id'] + ('.TW' if stock['type'] == '上市' else '.TWO')
            buy_price = float(stock['buy_price'])
            
            series = get_stock_series(symbol, close_df)
            if series is None or series.empty: continue

            series.index = series.index.normalize()

            # 先用 yfinance 5d 補齊最後一根
            if close_5d_df is not None and not close_5d_df.empty:
                s5 = get_stock_series(symbol, close_5d_df)
                if s5 is not None and not s5.empty:
                    s5.index = s5.index.normalize()
                    newer = s5[s5.index > series.index[-1]]
                    if not newer.empty:
                        series = pd.concat([series, newer]).sort_index()
                        series = series[~series.index.duplicated(keep='last')]

            # 再用 TWSE / TPEX 官方當日最新收盤價覆核補齊
            if official_quotes and stock['id'] in official_quotes:
                q = official_quotes[stock['id']]
                q_date = q["date"].normalize()
                last_date = pd.Timestamp(series.index[-1]).normalize()
                if q_date > last_date:
                    series = pd.concat([series, pd.Series([q["Close"]], index=[q_date])]).sort_index()
                    series = series[~series.index.duplicated(keep='last')]
                elif q_date == last_date:
                    series.iloc[-1] = q["Close"]

            # 1. 找到進場日在 series 中的位置 (Index Location)
            try:
                start_idx = series.index.searchsorted(record_ts)
                
                if start_idx >= len(series): continue
                
                found_date = series.index[start_idx]
                if (found_date - record_ts).days > 7: pass

            except Exception: continue

            # 2. 計算目前持有幾根 K 棒
            current_idx = len(series) - 1
            bars_held = current_idx - start_idx
            
            # 存回 stock 物件，方便前端參考
            stock['days_held'] = int(bars_held) 

            # 3. 更新最新報價與 ROI
            latest_price = float(series.iloc[-1])
            roi = round(((latest_price - buy_price) / buy_price) * 100, 2)
            
            stock['latest_price'] = round(latest_price, 2)
            stock['roi'] = roi
            
            if len(series) >= 2:
                prev_price = float(series.iloc[-2])
                stock['daily_change'] = round(((latest_price - prev_price) / prev_price) * 100, 2)

            # 4. 里程碑鎖定 (基於 K 棒數)
            targets = [
                (1, 'perf_1d'),
                (5, 'perf_5d'),
                (10, 'perf_10d'),
                (20, 'perf_20d'),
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

    # 先抓取 TWSE / TPEX 官方最新日行情 (已修正 SSL verify=False)
    official_quotes = fetch_official_daily_quotes()
    
    industry_db = load_json(DB_INDUSTRY)
    history_db = load_json(DB_HISTORY)
    
    history_db = update_history_roi(history_db, official_quotes, start_str, end_str)
    save_json(DB_HISTORY, history_db)
    print("✅ history.json 已更新最新報價與 ROI。")

    full_list = get_all_tickers()
    print(f"開始掃描全市場... 時間: {now.strftime('%H:%M:%S')}")
    
    daily_results = []
    batch_size = 100 
    required_cols = ['Close', 'Volume', 'Low', 'High', 'Open']
    
    for i in range(0, len(full_list), batch_size):
        batch = full_list[i:i+batch_size]
        try:
            data = yf.download(batch, start=start_str, end=end_str, group_by='ticker', threads=True, progress=False, auto_adjust=True)
            data_5d = yf.download(batch, period="5d", interval="1d", group_by='ticker', threads=True, progress=False, auto_adjust=True)
            
            for ticker in batch:
                try:
                    raw_code = ticker.split('.')[0]
                    df = extract_ticker_df(data, ticker, len(batch))
                    if df.empty or not all(col in df.columns for col in required_cols): continue

                    df = df.dropna(subset=required_cols)
                    if df.empty: continue

                    # 雙重補齊：先用 yfinance 5d 繞過長區間快取，再用官方收盤價覆核
                    df_5d = extract_ticker_df(data_5d, ticker, len(batch))
                    df = merge_recent_yf(df, df_5d, required_cols)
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
                        strategy_tags.append("拉回佈局")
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
