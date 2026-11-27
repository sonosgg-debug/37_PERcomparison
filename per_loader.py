"""
per_loader.py
한국 및 미국 주식 종목의 PER(Price-to-Earnings Ratio) 시계열 데이터를 수집하고 정제하는 모듈.
- 오라클 서버 SQLite 캐시 DB(krx_market_cache.db) 및 KIS 공용 토큰(kis_token.json) 연동
- 한국 상장 2,772개 전 종목 초고속 로드 (0.01초)
- 한국 및 미국/해외 주식 전 종목: 일별 종가 및 직전 4개 분기 EPS 기반 분기 롤링 TTM(Trailing Twelve Months) PER 통일 산출
- 12M 선행 PER(Fwd.12M PER): 1순위 FnGuide 스냅샷(NTM) -> 2순위 yfinance forwardPE(NTM) -> 3순위 네이버 추정PER(FY1) -> 4순위 KIS OpenAPI
"""

import sys
# Python 3.12+ 및 Streamlit Cloud 환경에서 pykrx의 pkg_resources 모듈 임포트 에러 방지용 shim
try:
    import pkg_resources
except Exception:
    try:
        import setuptools.command
        import pkg_resources
    except Exception:
        import types
        pkg_mock = types.ModuleType("pkg_resources")
        pkg_mock.resource_filename = lambda *args, **kwargs: ""
        pkg_mock.resource_string = lambda *args, **kwargs: b""
        pkg_mock.Requirement = type("Requirement", (), {"parse": lambda s: s})
        pkg_mock.get_distribution = lambda *args, **kwargs: type("Dist", (), {"version": "1.0.0"})()
        sys.modules["pkg_resources"] = pkg_mock

import os
import io
import time
import json
import sqlite3
import datetime
from pathlib import Path
import requests
try:
    from bs4 import BeautifulSoup
except Exception:
    BeautifulSoup = None
import pandas as pd
import numpy as np
import FinanceDataReader as fdr
from dotenv import load_dotenv
import yfinance as yf

KST = datetime.timezone(datetime.timedelta(hours=9))
BASE_DIR = Path(__file__).resolve().parent

# 환경변수 사전 주입 (pykrx 임포트 전에 KRX_ID/PW 주입)
def _init_env():
    if not os.getenv("KRX_ID") or not os.getenv("KRX_PW"):
        load_dotenv()
        env_candidates = [
            BASE_DIR / ".env",
            BASE_DIR.parent / "00 API Key" / "KRX ID&PW.txt",
            Path(r"D:\AI Investing\00 API Key\KRX ID&PW.txt"),
            Path("/home/ubuntu/apps/.env")
        ]
        for p in env_candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line.startswith("KRX_ID=") or line.startswith("ID :") or line.startswith("ID:"):
                                os.environ["KRX_ID"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                            elif line.startswith("KRX_PW=") or line.startswith("PW :") or line.startswith("PW:"):
                                os.environ["KRX_PW"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                except Exception:
                    pass
_init_env()

# -----------------------------------------------------------------------------
# 1. 오라클 서버 SQLite 캐시 DB 경로 및 상태 확인
# -----------------------------------------------------------------------------
def get_krx_db_path() -> Path:
    """오라클 서버 및 로컬 환경의 krx_market_cache.db 위치 탐색"""
    env_db = os.getenv("KRX_CACHE_DB_PATH")
    if env_db and os.path.exists(env_db):
        return Path(env_db)

    # 1) 오라클 서버 경로
    server_db = Path("/home/ubuntu/apps/data/krx_market_cache.db")
    if server_db.exists():
        return server_db

    # 2) 로컬 PC 경로 (00 Bookmarks/data)
    local_db = BASE_DIR.parent / "00 Bookmarks" / "data" / "krx_market_cache.db"
    if local_db.exists():
        return local_db

    # 3) 앱 내부 data 폴더
    app_db = BASE_DIR / "data" / "krx_market_cache.db"
    if app_db.exists():
        return app_db

    return local_db

def get_db_status() -> dict:
    """캐시 DB 연결 상태 및 최신 수집 일자 확인"""
    db_path = get_krx_db_path()
    if not db_path.exists():
        return {"connected": False, "path": str(db_path), "latest_date": None, "stock_count": 0}
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cur = conn.cursor()
        cur.execute("SELECT MAX(date), COUNT(DISTINCT ticker) FROM stock_daily_market")
        row = cur.fetchone()
        latest_date, count = row if row else (None, 0)
        conn.close()
        return {
            "connected": True,
            "path": str(db_path),
            "latest_date": latest_date,
            "stock_count": count or 0
        }
    except Exception as e:
        return {"connected": False, "path": str(db_path), "error": str(e), "latest_date": None, "stock_count": 0}

# -----------------------------------------------------------------------------
# 2. 한투(KIS) 공용 토큰 확인 및 상태 반환
# -----------------------------------------------------------------------------
def get_kis_token_status() -> dict:
    """공용 KIS 토큰(kis_token.json) 유효성 및 만료 시간 확인"""
    candidates = [
        os.getenv("KIS_TOKEN_FILE"),
        "/home/ubuntu/apps/kis_token.json",
        str(BASE_DIR.parent / "00 API Key" / "kis_token.json"),
        r"D:\AI Investing\00 API Key\kis_token.json",
        str(BASE_DIR / "data" / "kis_token.json")
    ]
    now_ts = time.time()
    for p in candidates:
        if p and os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    tok = json.load(f)
                exp = tok.get("expires_at", 0)
                if tok.get("access_token") and exp > now_ts + 60:
                    exp_dt = datetime.datetime.fromtimestamp(exp)
                    hours_left = round((exp - now_ts) / 3600, 1)
                    return {
                        "available": True,
                        "path": p,
                        "expires_at": exp_dt.strftime("%Y-%m-%d %H:%M"),
                        "hours_left": hours_left
                    }
            except Exception:
                pass
    return {"available": False, "path": None, "expires_at": None, "hours_left": 0}

def get_kis_access_token() -> str:
    """공용 KIS 토큰 문자열 반환"""
    status = get_kis_token_status()
    if status["available"]:
        try:
            with open(status["path"], "r", encoding="utf-8") as f:
                return json.load(f).get("access_token")
        except Exception:
            pass
    return None

def _load_kis_credentials():
    """KIS AppKey 및 AppSecret 자동 로드"""
    if not os.getenv("KIS_APP_KEY") or not os.getenv("KIS_APP_SECRET"):
        load_dotenv()
        candidates = [
            Path("/home/ubuntu/apps/.env"),
            BASE_DIR.parent / "00 API Key" / "한국투자증권 API_kis.txt",
            Path(r"D:\AI Investing\00 API Key\한국투자증권 API_kis.txt"),
            BASE_DIR / ".env"
        ]
        for p in candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if "appkey" in line.lower() or "app_key" in line.lower() or line.startswith("KIS_APP_KEY="):
                                val = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                                os.environ["KIS_APP_KEY"] = val
                            elif "appsecret" in line.lower() or "app_secret" in line.lower() or line.startswith("KIS_APP_SECRET="):
                                val = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                                os.environ["KIS_APP_SECRET"] = val
                except Exception:
                    pass

# -----------------------------------------------------------------------------
# 3. KRX 백그라운드 자동 인증 (중앙 자격증명 자동 감지)
# -----------------------------------------------------------------------------
_krx_auth_initialized = False

def setup_krx_auth():
    """백그라운드 자동 KRX 로그인 세션 설정"""
    global _krx_auth_initialized
    if _krx_auth_initialized:
        return

    # 환경변수 주입 시도
    if not os.getenv("KRX_ID") or not os.getenv("KRX_PW"):
        load_dotenv()
        env_candidates = [
            BASE_DIR / ".env",
            BASE_DIR.parent / "00 API Key" / "KRX ID&PW.txt",
            Path(r"D:\AI Investing\00 API Key\KRX ID&PW.txt"),
            Path("/home/ubuntu/apps/.env")
        ]
        for p in env_candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line.startswith("KRX_ID=") or line.startswith("ID :") or line.startswith("ID:"):
                                os.environ["KRX_ID"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                            elif line.startswith("KRX_PW=") or line.startswith("PW :") or line.startswith("PW:"):
                                os.environ["KRX_PW"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                except Exception:
                    pass

    # Streamlit Cloud 배포 시 Secrets 연동
    try:
        import streamlit as st
        if hasattr(st, 'secrets'):
            if 'KRX_ID' in st.secrets and not os.getenv('KRX_ID'):
                os.environ['KRX_ID'] = str(st.secrets['KRX_ID'])
            if 'KRX_PW' in st.secrets and not os.getenv('KRX_PW'):
                os.environ['KRX_PW'] = str(st.secrets['KRX_PW'])
    except Exception:
        pass

    login_id = os.getenv("KRX_ID")
    login_pw = os.getenv("KRX_PW")
    if login_id and login_pw:
        try:
            import pykrx.website.comm.auth as krx_auth
            if hasattr(krx_auth, "login_krx"):
                krx_auth.login_krx(login_id, login_pw)
            _krx_auth_initialized = True
        except Exception as e:
            print(f"[KRX Auth Notice] {e}")

# pykrx 안전 로딩 (setuptools/pkg_resources 부재 시에도 앱 크래시 방지)
try:
    from pykrx import stock
    HAS_PYKRX = True
except Exception as e:
    stock = None
    HAS_PYKRX = False
    print(f"pykrx 로딩 건너뜀 (yfinance 폴백 가동): {e}")

# 백그라운드 자동 인증 초기화
setup_krx_auth()

# 주요 미국 및 글로벌 주식 프리셋 (한글명 + 티커)
MAJOR_US_STOCKS = [
    "마이크론 (MU)",
    "샌디스크 (SNDK)",
    "TSMC (TSM)",
    "엔비디아 (NVDA)",
    "애플 (AAPL)",
    "마이크로소프트 (MSFT)",
    "테슬라 (TSLA)",
    "아마존 (AMZN)",
    "알파벳A (GOOGL)",
    "메타 (META)",
    "브로드컴 (AVGO)",
    "ASML (ASML)",
    "AMD (AMD)",
    "퀄컴 (QCOM)",
    "인텔 (INTC)",
    "웨스턴디지털 (WDC)",
    "버크셔해서웨이 (BRK-B)",
    "일라이릴리 (LLY)",
    "JP모건 (JPM)",
    "월마트 (WMT)",
    "비자 (V)",
    "엑슨모빌 (XOM)",
    "넷플릭스 (NFLX)",
    "코스트코 (COST)",
    "팔란티어 (PLTR)",
    "아이온큐 (IONQ)"
]

# 한국거래소(KRX) 정규 휴장일 (2024~2027)
KRX_HOLIDAYS = {
    # 2024
    '20240101', '20240209', '20240212', '20240301', '20240410', '20240501', '20240506',
    '20240515', '20240606', '20240815', '20240916', '20240917', '20240918', '20241001',
    '20241003', '20241009', '20241225', '20241231',
    # 2025
    '20250101', '20250128', '20250129', '20250130', '20250303', '20250501', '20250505',
    '20250506', '20250606', '20250815', '20251003', '20251006', '20251007', '20251008',
    '20251009', '20251225', '20251231',
    # 2026
    '20260101', '20260216', '20260217', '20260218', '20260302', '20260501', '20260505',
    '20260525', '20260603', '20260606', '20260817', '20260924', '20260925', '20261005',
    '20261009', '20261225', '20261231',
    # 2027
    '20270101', '20270208', '20270209', '20270210', '20270301', '20270503', '20270505',
    '20270513', '20270607', '20270816', '20270914', '20270915', '20270916', '20271004',
    '20271011', '20271225', '20271231'
}

# 미국 증시(NYSE, NASDAQ) 정규 휴장일 (2024~2027)
US_HOLIDAYS = {
    # 2024
    '20240101', '20240115', '20240219', '20240329', '20240527', '20240619', '20240704',
    '20240902', '20241128', '20241225',
    # 2025
    '20250101', '20250120', '20250217', '20250418', '20250526', '20250619', '20250704',
    '20250901', '20251127', '20251225',
    # 2026
    '20260101', '20260119', '20260216', '20260403', '20260525', '20260619', '20260703',
    '20260907', '20261126', '20261225',
    # 2027
    '20270101', '20270118', '20270215', '20270326', '20270531', '20270618', '20270705',
    '20270906', '20271125', '20271224'
}

def is_krx_trading_day(date_val) -> bool:
    clean = str(date_val).replace('-', '').strip()[:8]
    try:
        dt = datetime.datetime.strptime(clean, "%Y%m%d")
        return (dt.weekday() < 5) and (clean not in KRX_HOLIDAYS)
    except Exception:
        return False

def is_us_trading_day(date_val) -> bool:
    clean = str(date_val).replace('-', '').strip()[:8]
    try:
        dt = datetime.datetime.strptime(clean, "%Y%m%d")
        return (dt.weekday() < 5) and (clean not in US_HOLIDAYS)
    except Exception:
        return False

def is_any_market_trading_day(date_val) -> bool:
    return is_krx_trading_day(date_val) or is_us_trading_day(date_val)

# -----------------------------------------------------------------------------
# 4. 상장 종목 목록 로더 (SQLite 캐시 DB 우선 로드)
# -----------------------------------------------------------------------------
def load_krx_data(cache_file="krx_cache.csv"):
    """
    KRX 상장종목 목록을 로드하여 반환합니다.
    1순위: 오라클 서버/로컬 SQLite DB(stock_daily_market) 2,772개 종목 (0.01초 즉시 로드)
    2순위: 로컬 krx_cache.csv 파일
    3순위: FDR(FinanceDataReader) 온라인 수집
    4순위: 내장 대표주 목록
    """
    # 1. SQLite DB 우선 조회 (2,772개 종목 초고속 즉시 반환)
    db_path = get_krx_db_path()
    if db_path.exists():
        try:
            conn = sqlite3.connect(str(db_path), timeout=5.0)
            query = """
            SELECT ticker as Code, name as Name, market as Market 
            FROM stock_daily_market 
            WHERE date = (SELECT MAX(date) FROM stock_daily_market)
            ORDER BY ticker
            """
            df = pd.read_sql_query(query, conn)
            conn.close()
            if not df.empty and 'Code' in df.columns and 'Name' in df.columns:
                df['Code'] = df['Code'].astype(str).str.zfill(6)
                return df
        except Exception as e:
            print(f"[DB Notice] load_krx_data fallback: {e}")

    # 2. 로컬 캐시 CSV
    current_dir = os.path.dirname(os.path.abspath(__file__))
    full_cache_path = os.path.join(current_dir, cache_file)

    if os.path.exists(full_cache_path):
        try:
            df = pd.read_csv(full_cache_path, dtype={'Code': str}, encoding='utf-8-sig')
            if not df.empty and 'Code' in df.columns and 'Name' in df.columns:
                return df
        except Exception:
            try:
                df = pd.read_csv(full_cache_path, dtype={'Code': str}, encoding='cp949')
                if not df.empty and 'Code' in df.columns and 'Name' in df.columns:
                    return df
            except Exception:
                pass

    # 3. FDR 온라인 수집 시도
    try:
        df = fdr.StockListing('KRX')
        df_cleaned = df[['Code', 'Name', 'Market']].copy()
        df_cleaned.to_csv(full_cache_path, index=False, encoding='utf-8-sig')
        return df_cleaned
    except Exception:
        pass

    # 4. 최소 폴백 데이터
    fallback_data = [
        {"Code": "005930", "Name": "삼성전자", "Market": "KOSPI"},
        {"Code": "000660", "Name": "SK하이닉스", "Market": "KOSPI"},
        {"Code": "005935", "Name": "삼성전자우", "Market": "KOSPI"},
        {"Code": "035420", "Name": "NAVER", "Market": "KOSPI"},
        {"Code": "035720", "Name": "카카오", "Market": "KOSPI"},
        {"Code": "005380", "Name": "현대차", "Market": "KOSPI"},
        {"Code": "000270", "Name": "기아", "Market": "KOSPI"},
        {"Code": "207940", "Name": "삼성바이오로직스", "Market": "KOSPI"},
        {"Code": "068270", "Name": "셀트리온", "Market": "KOSPI"},
        {"Code": "051910", "Name": "LG화학", "Market": "KOSPI"},
        {"Code": "373220", "Name": "LG에너지솔루션", "Market": "KOSPI"},
        {"Code": "006400", "Name": "삼성SDI", "Market": "KOSPI"},
    ]
    return pd.DataFrame(fallback_data)

def build_stock_options(krx_df):
    """
    사이드바 종목 선택 옵션 리스트를 생성합니다.
    """
    krx_options = []
    if not krx_df.empty:
        krx_options = (krx_df['Name'] + " (" + krx_df['Code'] + ")").tolist()
    
    options = ["선택 안 함"] + krx_options + MAJOR_US_STOCKS + ["[직접 입력]"]
    return options

def resolve_stock_selection(selected_display, custom_input, krx_df):
    """
    사용자가 선택하거나 입력한 종목을 분석하여 (symbol, display_name, market_type) 튜플을 반환합니다.
    - market_type: 'KR' (한국 주식 6자리 코드), 'US' (미국/글로벌 티커)
    """
    target = ""
    if selected_display == "[직접 입력]":
        if custom_input and custom_input.strip():
            target = custom_input.strip()
    elif selected_display and selected_display != "선택 안 함":
        target = selected_display.strip()

    if not target:
        return None, None, None

    # 1. 괄호 형식 파싱 (예: "삼성전자 (005930)" 또는 "마이크론 (MU)")
    if "(" in target and target.endswith(")"):
        code_part = target.split("(", 1)[1].rstrip(")").strip()
        name_part = target.split("(", 1)[0].strip()

        # 한국 6자리 코드 판별
        if code_part.isdigit() and len(code_part) == 6:
            return code_part, name_part, "KR"
        else:
            return code_part.upper(), name_part, "US"

    # 2. 한국 주식 한글명 검색
    if not krx_df.empty:
        match = krx_df[krx_df['Name'].str.lower() == target.lower()]
        if not match.empty:
            code = match.iloc[0]['Code']
            name = match.iloc[0]['Name']
            return code, name, "KR"

    # 3. 6자리 숫자 코드
    clean_code = target.upper()
    if clean_code.endswith('.KS') or clean_code.endswith('.KQ'):
        clean_code = clean_code[:-3]
    if clean_code.isdigit() and len(clean_code) == 6:
        name = f"한국주식({clean_code})"
        if not krx_df.empty:
            match = krx_df[krx_df['Code'] == clean_code]
            if not match.empty:
                name = match.iloc[0]['Name']
        return clean_code, name, "KR"

    # 4. 해외 티커
    symbol = target.upper()
    display_name = symbol
    try:
        tk_info = yf.Ticker(symbol).info
        short_name = tk_info.get('shortName') or tk_info.get('longName')
        if short_name:
            display_name = f"{short_name} ({symbol})"
    except Exception:
        display_name = symbol

    return symbol, display_name, "US"

# -----------------------------------------------------------------------------
# 5. 개별 종목 주가(OHLCV) 로더 (네이버 모바일 금융 API)
# -----------------------------------------------------------------------------
def fetch_stock_ohlcv(start_date: str, end_date: str, ticker: str) -> pd.DataFrame:
    """네이버 모바일 금융 API 기반 주가 데이터 로드 (KRX 비접속, 240영업일 보장)"""
    clean_code = str(ticker).replace('.KS', '').replace('.KQ', '').strip().zfill(6)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    all_items = []
    try:
        for page in range(1, 5):
            url = f"https://m.stock.naver.com/api/stock/{clean_code}/price?pageSize=60&page={page}"
            r = requests.get(url, headers=headers, timeout=3)
            if r.status_code == 200:
                items = r.json()
                if items and isinstance(items, list):
                    all_items.extend(items)
                else:
                    break
            else:
                break
    except Exception as e:
        print(f"[Naver API Notice] {clean_code}: {e}")

    if all_items:
        clean_start = str(start_date).replace('-', '')
        clean_end = str(end_date).replace('-', '')
        records = []
        for it in all_items:
            try:
                d_str = it['localTradedAt'].replace('-', '')
                if clean_start <= d_str <= clean_end:
                    close_p = float(str(it['closePrice']).replace(',', ''))
                    open_p = float(str(it.get('openPrice', close_p)).replace(',', ''))
                    high_p = float(str(it.get('highPrice', close_p)).replace(',', ''))
                    low_p = float(str(it.get('lowPrice', close_p)).replace(',', ''))
                    vol = float(str(it.get('accumulatedTradingVolume', 0)).replace(',', ''))
                    records.append({
                        '날짜': it['localTradedAt'],
                        '시가': open_p,
                        '고가': high_p,
                        '저가': low_p,
                        '종가': close_p,
                        'Close': close_p,
                        '거래량': vol
                    })
            except Exception:
                continue

        if records:
            df = pd.DataFrame(records)
            df['날짜'] = pd.to_datetime(df['날짜'])
            df.set_index('날짜', inplace=True)
            df.sort_index(inplace=True)
            return df

    return pd.DataFrame()

# -----------------------------------------------------------------------------
# 6. TTM PER 시계열 산출 (분기 롤링 Reported EPS 기반 통일)
# -----------------------------------------------------------------------------
def fetch_ttm_per_series(symbol, start_date, end_date):
    """
    일별 종가와 직전 4개 분기 Reported EPS(또는 Diluted EPS)를 결합하여
    일별 롤링 TTM(Trailing Twelve Months) PER 시계열을 정밀 산출합니다.
    (한국 및 미국/해외 주식 공통 적용)
    """
    # 여유 기간을 두어 주가 및 분기 공시 데이터 로드
    buf_start = (pd.to_datetime(start_date) - pd.Timedelta(days=90)).strftime('%Y-%m-%d')
    buf_end = (pd.to_datetime(end_date) + pd.Timedelta(days=3)).strftime('%Y-%m-%d')

    clean_sym = symbol.replace('.KS', '').replace('.KQ', '').strip()
    is_kr = symbol.endswith('.KS') or symbol.endswith('.KQ') or clean_sym.isdigit()

    if is_kr:
        # 1) Naver Mobile API 우선 시도 (초고속, 논블로킹)
        df_naver = fetch_stock_ohlcv(buf_start, buf_end, clean_sym)
        if df_naver is not None and not df_naver.empty and 'Close' in df_naver.columns:
            prices = df_naver['Close'].dropna()
            if prices.index.tz is not None:
                prices.index = prices.index.tz_localize(None)
            prices.index = prices.index.normalize()
        else:
            try:
                df_fdr = fdr.DataReader(clean_sym, buf_start, buf_end)
                if df_fdr is not None and not df_fdr.empty and 'Close' in df_fdr.columns:
                    prices = df_fdr['Close'].dropna()
                    if prices.index.tz is not None:
                        prices.index = prices.index.tz_localize(None)
                    prices.index = prices.index.normalize()
                else:
                    prices = pd.Series(dtype=float)
            except Exception:
                prices = pd.Series(dtype=float)
    else:
        tk = yf.Ticker(symbol)
        try:
            hist = tk.history(start=buf_start, end=buf_end)
            if not hist.empty:
                hist.index = hist.index.tz_localize(None).normalize()
                prices = hist['Close'].dropna()
            else:
                prices = pd.Series(dtype=float)
        except Exception:
            prices = pd.Series(dtype=float)

    if prices.empty:
        return pd.Series(dtype=float)

    # Ticker 객체 (분기 EPS 공시 조회용)
    tk = yf.Ticker(symbol)

    # 1. 분기별 Reported EPS 공시 데이터 우선 확인 (earnings_dates)
    ed = None
    try:
        ed = tk.earnings_dates
    except Exception:
        pass

    if ed is not None and not ed.empty and 'Reported EPS' in ed.columns:
        eps_series = ed['Reported EPS'].dropna().sort_index()
        if len(eps_series) >= 4:
            eps_series.index = eps_series.index.tz_localize(None).normalize()
            eps_series = eps_series[~eps_series.index.duplicated(keep='last')]
            ttm_eps_dates = eps_series.rolling(window=4).sum().dropna()

            if not ttm_eps_dates.empty:
                combined_index = prices.index.union(ttm_eps_dates.index).sort_values()
                ttm_eps_daily = ttm_eps_dates.reindex(combined_index).ffill()
                align_df = pd.DataFrame({'price': prices, 'ttm_eps': ttm_eps_daily.reindex(prices.index)}).dropna()
                align_df = align_df[align_df['ttm_eps'] > 0.01]
                if not align_df.empty:
                    per_series = align_df['price'] / align_df['ttm_eps']
                    per_series = per_series.loc[pd.to_datetime(start_date):pd.to_datetime(end_date)]
                    per_series = per_series[(per_series > 0) & (per_series < 2000)]
                    if not per_series.empty:
                        return per_series

    # 2. quarterly_income_stmt 의 Diluted EPS 또는 Basic EPS 시도
    try:
        stmt = tk.quarterly_income_stmt
        eps_row = None
        if stmt is not None and not stmt.empty:
            if 'Diluted EPS' in stmt.index:
                eps_row = stmt.loc['Diluted EPS']
            elif 'Basic EPS' in stmt.index:
                eps_row = stmt.loc['Basic EPS']

        if eps_row is not None:
            eps_q = eps_row.dropna().sort_index()
            if len(eps_q) >= 4:
                eps_q.index = pd.to_datetime(eps_q.index).normalize()
                eps_q = eps_q[~eps_q.index.duplicated(keep='last')]
                ttm_eps_q = eps_q.rolling(window=4).sum().dropna()
                if not ttm_eps_q.empty:
                    combined_index = prices.index.union(ttm_eps_q.index).sort_values()
                    ttm_eps_daily = ttm_eps_q.reindex(combined_index).ffill()
                    align_df = pd.DataFrame({'price': prices, 'ttm_eps': ttm_eps_daily.reindex(prices.index)}).dropna()
                    align_df = align_df[align_df['ttm_eps'] > 0.01]
                    if not align_df.empty:
                        per_series = align_df['price'] / align_df['ttm_eps']
                        per_series = per_series.loc[pd.to_datetime(start_date):pd.to_datetime(end_date)]
                        per_series = per_series[(per_series > 0) & (per_series < 2000)]
                        if not per_series.empty:
                            return per_series
    except Exception:
        pass

    # 3. 최후의 수단: info의 trailingPE 상수비율 적용
    try:
        trailing_pe = tk.info.get('trailingPE')
        if trailing_pe and trailing_pe > 0:
            latest_price = prices.iloc[-1]
            approx_eps = latest_price / trailing_pe
            per_series = prices / approx_eps
            per_series = per_series.loc[pd.to_datetime(start_date):pd.to_datetime(end_date)]
            return per_series
    except Exception:
        pass

    return pd.Series(dtype=float)

def fetch_korean_per_series(code, start_date, end_date):
    """
    한국 주식의 일별 분기 롤링 TTM PER 시계열을 산출합니다.
    (미국 주식과 100% 동일한 직전 4개 분기 EPS 합산 TTM 기준)
    """
    clean_code = str(code).strip().upper()
    if clean_code.endswith('.KS') or clean_code.endswith('.KQ'):
        candidate_symbols = [clean_code]
    else:
        # KOSPI / KOSDAQ 구분 판별
        krx_df = load_krx_data()
        is_kosdaq = False
        if not krx_df.empty:
            match = krx_df[krx_df['Code'] == clean_code]
            if not match.empty:
                mkt = str(match.iloc[0].get('Market', '')).upper()
                if 'KOSDAQ' in mkt:
                    is_kosdaq = True

        if is_kosdaq:
            candidate_symbols = [f"{clean_code}.KQ", f"{clean_code}.KS"]
        else:
            candidate_symbols = [f"{clean_code}.KS", f"{clean_code}.KQ"]

    for sym in candidate_symbols:
        s = fetch_ttm_per_series(sym, start_date, end_date)
        if s is not None and not s.empty:
            return s

    # 극히 드문 예외(신규상장 등 분기 공시 데이터가 전혀 없는 경우): pykrx 비상 폴백
    if HAS_PYKRX and stock is not None:
        try:
            start_str = pd.to_datetime(start_date).strftime('%Y%m%d')
            end_str = pd.to_datetime(end_date).strftime('%Y%m%d')
            df = stock.get_market_fundamental_by_date(start_str, end_str, clean_code)
            if df is not None and not df.empty and 'PER' in df.columns:
                per_series = df['PER'].copy()
                per_series = per_series[per_series > 0]
                if not per_series.empty:
                    per_series.index = pd.to_datetime(per_series.index).normalize()
                    return per_series
        except Exception:
            pass

    return pd.Series(dtype=float)

def fetch_us_per_series(symbol, start_date, end_date):
    """
    미국 및 해외 주식의 일별 분기 롤링 TTM PER 시계열을 산출합니다.
    """
    return fetch_ttm_per_series(symbol, start_date, end_date)

# -----------------------------------------------------------------------------
# 7. 12개월 선행 PER(Fwd.12M PER / NTM 기준) 수집
# -----------------------------------------------------------------------------
def fetch_forward_per(symbol, market_type):
    """
    해당 종목의 12개월 선행 PER(Fwd.12M PER / 12MF PER) 수치를 수집합니다.
    - 한국 종목:
      1순위: FnGuide 기업스냅샷 12M Fwd PER (NTM 기준 - 미국 주식과 100% 동일한 잣대 비교)
      2순위: yfinance forwardPE (NTM 기준)
      3순위: 네이버 모바일 금융 추정PER (FY1 기준 폴백)
      4순위: KIS OpenAPI TR FHKST01010100 (현재 PER 폴백)
    - 미국/해외 종목:
      yfinance forwardPE (NTM 기준)
    """
    if market_type == 'KR':
        clean_code = str(symbol).replace('.KS', '').replace('.KQ', '').strip().zfill(6)
        
        # 1. FnGuide 스냅샷 조회 시도 (NTM 기준 12M Fwd PER)
        try:
            url = f"https://wcomp.fnguide.com/CompanyInfo/Snapshot?cmp_cd={clean_code}"
            headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
            r = requests.get(url, headers=headers, timeout=4)
            if r.status_code == 200:
                soup = BeautifulSoup(r.text, 'html.parser')
                btn = soup.find(id='h_12m')
                if btn:
                    ul = btn.find_parent('ul')
                    if ul:
                        lis = ul.find_all('li')
                        if len(lis) >= 2:
                            val = lis[1].get_text(strip=True).replace(',', '')
                            if val and val not in ['-', 'N/A']:
                                return round(float(val), 2)
        except Exception:
            pass

        # 2. yfinance 폴백 시도 (NTM 기준)
        try:
            cand_tickers = [f"{clean_code}.KS", f"{clean_code}.KQ"]
            for cand in cand_tickers:
                tk = yf.Ticker(cand)
                fpe = tk.info.get('forwardPE')
                if fpe and fpe > 0:
                    return round(float(fpe), 2)
        except Exception:
            pass

        # 3. 네이버 모바일 금융 추정PER 시도 (FY1 연간 추정치 기준 폴백)
        try:
            url = f"https://m.stock.naver.com/api/stock/{clean_code}/integration"
            headers = {'User-Agent': 'Mozilla/5.0'}
            r = requests.get(url, headers=headers, timeout=3)
            if r.status_code == 200:
                data = r.json()
                for item in data.get('totalInfos', []):
                    if '추정PER' in item.get('key', ''):
                        val_str = item.get('value', '').replace('배', '').replace(',', '').strip()
                        if val_str and val_str not in ['-', 'N/A']:
                            return round(float(val_str), 2)
        except Exception:
            pass

        # 4. KIS OpenAPI 현재 PER 폴백
        try:
            token = get_kis_access_token()
            _load_kis_credentials()
            app_key = os.getenv("KIS_APP_KEY")
            app_secret = os.getenv("KIS_APP_SECRET")
            if token and app_key and app_secret:
                url = "https://openapi.koreainvestment.com:9443/uapi/domestic-stock/v1/quotations/inquire-price"
                headers = {
                    "content-type": "application/json; charset=utf-8",
                    "authorization": f"Bearer {token}",
                    "appkey": app_key,
                    "appsecret": app_secret,
                    "tr_id": "FHKST01010100",
                    "custtype": "P"
                }
                params = {"fid_cond_mrkt_div_code": "J", "fid_input_iscd": clean_code}
                r = requests.get(url, headers=headers, params=params, timeout=3)
                if r.status_code == 200:
                    out = r.json().get("output", {})
                    per_val = out.get("per")
                    if per_val and float(per_val) > 0:
                        return round(float(per_val), 2)
        except Exception:
            pass
    else:
        # 미국 및 해외 종목: yfinance forwardPE
        try:
            tk = yf.Ticker(symbol)
            fpe = tk.info.get('forwardPE')
            if fpe and fpe > 0:
                return round(float(fpe), 2)
        except Exception:
            pass

    return None

# -----------------------------------------------------------------------------
# 8. 기간 계산 및 종합 데이터 로딩
# -----------------------------------------------------------------------------
def get_period_dates(period_str):
    """
    기간 문자열('1M', '3M', '6M', '1Y', '3Y')에 대응하는 (start_date, end_date)를 반환합니다.
    """
    end_date = datetime.datetime.now(KST).date()
    days_map = {
        '1M': 30,
        '3M': 90,
        '6M': 180,
        '1Y': 365,
        '3Y': 365 * 3
    }
    days = days_map.get(period_str, 90)
    start_date = end_date - datetime.timedelta(days=days)
    return start_date, end_date

def load_all_per_data(selected_targets, period_str):
    """
    선택된 종목 리스트에 대해 PER 시계열 데이터를 수집하고 정렬된 데이터프레임과 통계 요약을 생성합니다.
    - selected_targets: [(symbol, display_name, market_type), ...]
    - period_str: '1M', '3M', '6M', '1Y', '3Y'
    - 한미 교차 시장 휴장일 결측을 보존하고, [휴장, 직전 종가] 상태를 명시적으로 식별합니다.
    """
    start_date, end_date = get_period_dates(period_str)
    series_dict = {}
    fwd_per_dict = {}
    errors = {}
    market_map = {}

    for symbol, display_name, market_type in selected_targets:
        market_map[display_name] = market_type
        # 1. 일별 PER 시계열 수집
        try:
            if market_type == 'KR':
                s = fetch_korean_per_series(symbol, start_date, end_date)
            else:
                s = fetch_us_per_series(symbol, start_date, end_date)

            if s is not None and not s.empty:
                s = s.round(2)
                series_dict[display_name] = s
            else:
                errors[display_name] = f"'{display_name}'의 유효한 PER 데이터를 수집하지 못했습니다."
        except Exception as e:
            errors[display_name] = f"'{display_name}' 데이터 수집 중 오류: {e}"

        # 2. 선행 Fwd(12MF) PER 수집
        try:
            fwd_val = fetch_forward_per(symbol, market_type)
            fwd_per_dict[display_name] = fwd_val
        except Exception:
            fwd_per_dict[display_name] = None

    if not series_dict:
        return pd.DataFrame(), pd.DataFrame(), errors, pd.DataFrame()

    # 날짜 인덱스 통합 데이터프레임 (Outer Join)
    raw_df = pd.DataFrame(series_dict)
    raw_df.index = pd.to_datetime(raw_df.index)
    raw_df.sort_index(inplace=True)

    # 양국 시장 중 최소 한 곳이라도 개장한 날 보존
    raw_df = raw_df.dropna(how='all')

    # 휴장 상태 플래그 (True면 해당 일자에 해당 자산 시장이 휴장/결측)
    holiday_flags = raw_df.isna()

    # 서로 다른 휴장일 간 ffill 적용 후 bfill
    combined_df = raw_df.ffill().bfill()

    # 통계 요약표 계산
    summary_rows = []
    for col in combined_df.columns:
        s = combined_df[col].dropna()
        if s.empty:
            continue
        cur_val = s.iloc[-1]
        start_val = s.iloc[0]
        min_val = s.min()
        max_val = s.max()
        avg_val = s.mean()
        change_pct = ((cur_val - start_val) / start_val) * 100 if start_val != 0 else 0.0

        # 백분위 위치 (0 ~ 100%): 0에 가까우면 최저 수준, 100에 가까우면 최고 수준
        if max_val > min_val:
            percentile = ((cur_val - min_val) / (max_val - min_val)) * 100
        else:
            percentile = 50.0

        # 밸류에이션 상태 판정
        if percentile <= 25:
            val_status = "저평가 구간 (하위 25%)"
        elif percentile <= 75:
            val_status = "적정/평균 구간"
        else:
            val_status = "고평가 구간 (상위 25%)"

        fwd_pe = fwd_per_dict.get(col)

        # 최근 실제 거래일 및 최종 휴장 여부 산출
        raw_s = raw_df[col].dropna()
        m_type = market_map.get(col, 'KR')
        actual_trade_date = raw_s.index[-1].strftime('%Y-%m-%d') if not raw_s.empty else ""
        is_latest_holiday = bool(holiday_flags[col].iloc[-1]) if (not holiday_flags.empty and col in holiday_flags) else False

        if is_latest_holiday:
            holiday_label = "[국내 휴장, 직전 종가]" if m_type == 'KR' else "[미국 휴장, 직전 종가]"
        else:
            holiday_label = "정상 거래"

        summary_rows.append({
            "종목명": col,
            "현재 PER": round(cur_val, 2),
            "Fwd(12MF) PER": round(fwd_pe, 2) if fwd_pe is not None else np.nan,
            "시작 PER": round(start_val, 2),
            "기간 평균 PER": round(avg_val, 2),
            "기간 최저 PER": round(min_val, 2),
            "기간 최고 PER": round(max_val, 2),
            "PER 변동률 (%)": round(change_pct, 2),
            "기간 위치 (%)": round(percentile, 1),
            "밸류에이션 구간": val_status,
            "최근 거래일": actual_trade_date,
            "거래 상태": holiday_label,
            "is_holiday": is_latest_holiday,
            "market_type": m_type
        })

    summary_df = pd.DataFrame(summary_rows)
    return combined_df, summary_df, errors, holiday_flags

def generate_excel_download(combined_df, summary_df):
    """
    일별 PER 데이터 및 요약 통계를 엑셀 파일 바이너리로 변환합니다.
    """
    output = io.BytesIO()
    with pd.ExcelWriter(output, engine='openpyxl') as writer:
        if not summary_df.empty:
            summary_df.to_excel(writer, sheet_name='PER_통계_요약', index=False)
        
        if not combined_df.empty:
            export_df = combined_df.copy()
            export_df.index = export_df.index.strftime('%Y-%m-%d')
            export_df.index.name = '날짜'
            export_df.reset_index(inplace=True)
            export_df.to_excel(writer, sheet_name='일별_PER_데이터', index=False)

    return output.getvalue()

def get_latest_expected_trading_day(target_date: str = None, market: str = 'KRX', **kwargs) -> str:
    """
    가장 최근 거래 완료된 실제 영업일 YYYY-MM-DD 반환.
    """
    if 'market' in kwargs:
        market = kwargs['market']
    if 'target_date' in kwargs:
        target_date = kwargs['target_date']

    if target_date and any(m in str(target_date).upper() for m in ['KRX', 'KOSPI', 'KOSDAQ', 'US', 'NASDAQ', 'S&P', 'ANY', 'KOREA', 'AMERICA']):
        market = target_date
        target_date = None

    mkt = market.upper() if market else 'KRX'
    if any(u in mkt for u in ['US', 'NASDAQ', 'S&P', 'AMERICA']):
        checker = is_us_trading_day
    elif mkt == 'ANY':
        checker = is_any_market_trading_day
    else:
        checker = is_krx_trading_day

    now_kst = datetime.datetime.now(KST)

    if target_date:
        clean_date = str(target_date).replace('-', '').strip()
        try:
            dt = datetime.datetime.strptime(clean_date, "%Y%m%d")
            while True:
                d_str = dt.strftime("%Y%m%d")
                if checker(d_str):
                    return f"{d_str[:4]}-{d_str[4:6]}-{d_str[6:]}"
                dt -= datetime.timedelta(days=1)
        except Exception:
            return str(target_date)

    if any(u in mkt for u in ['US', 'NASDAQ', 'S&P', 'AMERICA']):
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        now_edt = now_utc - datetime.timedelta(hours=4)
        candidate = now_edt if now_edt.hour >= 16 else (now_edt - datetime.timedelta(days=1))
    else:
        if now_kst.hour > 15 or (now_kst.hour == 15 and now_kst.minute >= 45):
            candidate = now_kst
        else:
            candidate = now_kst - datetime.timedelta(days=1)

    for _ in range(30):
        d_str = candidate.strftime("%Y%m%d")
        if checker(d_str):
            return f"{d_str[:4]}-{d_str[4:6]}-{d_str[6:]}"
        candidate -= datetime.timedelta(days=1)

    return now_kst.strftime("%Y-%m-%d")
