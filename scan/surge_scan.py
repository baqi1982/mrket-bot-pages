"""10년간 저점 대비 고점 5배 이상 급등 종목 스캔 (코스피·코스닥, 장중 저가/고가 기준).

- win6m : 어느 시점이든 6개월(약 126거래일) 안에 저가→고가 5배 이상
- any   : 10년 안 어느 저점에서든 이후 고점까지 5배 이상 (기간 무관)
결과: scan/results/surge_6m.csv, surge_any.csv, scan_log.txt
"""
import os, sys, time, traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import FinanceDataReader as fdr

END = datetime.now()
START = END - timedelta(days=365 * 10 + 3)
WIN = 126          # 6개월 ≈ 126거래일
THRESH = 5.0
OUT = os.path.join(os.path.dirname(__file__), "results")
os.makedirs(OUT, exist_ok=True)
log_lines = []
OHLCV = []


def log(msg):
    print(msg, flush=True)
    log_lines.append(msg)


def get_listing():
    frames = []
    for mk in ("KOSPI", "KOSDAQ"):
        try:
            df = fdr.StockListing(mk)
            df["MarketName"] = mk
            frames.append(df)
            log(f"listing {mk}: {len(df)}")
        except Exception as e:
            log(f"listing {mk} fail: {e}")
    if not frames:
        df = fdr.StockListing("KRX")
        frames.append(df)
    lst = pd.concat(frames, ignore_index=True)
    code_col = "Code" if "Code" in lst.columns else "Symbol"
    lst = lst.rename(columns={code_col: "Code"})
    if "MarketName" not in lst.columns:
        lst["MarketName"] = lst.get("Market", "")
    lst["Code"] = lst["Code"].astype(str).str.zfill(6)
    lst = lst[lst["Code"].str.endswith("0")]                       # 우선주 제외
    lst = lst[~lst["Name"].str.contains("스팩|리츠|SPAC", na=False)]  # 스팩·리츠 제외
    lst = lst.drop_duplicates("Code")
    return lst[["Code", "Name", "MarketName"]].reset_index(drop=True)


def episodes(df, win):
    """win=None 이면 기간 무관. 겹치지 않는 5배 이상 구간을 최대 3개까지 반환."""
    low = df["Low"].replace(0, np.nan).to_numpy(dtype=float)
    high = df["High"].to_numpy(dtype=float)
    idx = df.index
    n = len(low)
    if win:
        mins = pd.Series(low).rolling(win, min_periods=1).min().to_numpy()
    else:
        mins = pd.Series(low).cummin().to_numpy()
    close = df["Close"].to_numpy(dtype=float)
    opn = df["Open"].replace(0, np.nan).to_numpy(dtype=float)
    prev = np.r_[np.nan, close[:-1]]
    # 가격제한폭(±30%)을 넘는 일간 변동 = 감자·병합 미반영 또는 재상장 의심
    jump = (np.abs(close / prev - 1) > 0.31) | (np.abs(opn / prev - 1) > 0.31)
    ratio = high / mins
    used = np.zeros(n, dtype=bool)
    out = []
    for _ in range(3):
        r = np.where(used, np.nan, ratio)
        if np.all(np.isnan(r)):
            break
        t = int(np.nanargmax(r))
        if not (r[t] >= THRESH):
            break
        s = max(0, t - win + 1) if win else 0
        seg = low[s:t + 1]
        lo_i = s + int(np.nanargmin(seg))
        out.append(dict(
            low_date=idx[lo_i].date(), low=low[lo_i],
            high_date=idx[t].date(), high=high[t],
            ratio=round(high[t] / low[lo_i], 2),
            tdays=t - lo_i,
            suspect_days=int(np.nansum(jump[lo_i + 1:t + 1])),
            lo_i=lo_i, hi_i=t,
        ))
        # 같은 랠리 중복 방지: 저점~고점 앞뒤 120거래일 마스킹
        used[max(0, lo_i - 120):min(n, t + (win or 120))] = True
        if not win:
            break
    return out


def scan_one(row):
    code = row.Code
    for attempt in range(3):
        try:
            df = fdr.DataReader(code, START.strftime("%Y-%m-%d"), END.strftime("%Y-%m-%d"))
            break
        except Exception:
            time.sleep(1.5 * (attempt + 1))
    else:
        return code, None, None, "fetch_fail"
    if df is None or len(df) < 20:
        return code, None, None, "short"
    df = df[(df["High"] > 0) & (df["Low"] > 0)]
    last = float(df["Close"].iloc[-1])
    e6 = episodes(df, WIN)
    ea = episodes(df, None)
    base = dict(code=code, name=row.Name, market=row.MarketName, last_close=last,
                first_date=df.index[0].date())
    for e in e6:  # 패턴 분석용: 저점 250거래일 전 ~ 고점 60거래일 후 일봉 저장
        seg = df.iloc[max(0, e["lo_i"] - 250):e["hi_i"] + 61].copy()
        seg["code"] = code; seg["episode_high_date"] = e["high_date"]
        OHLCV.append(seg.reset_index())
    strip = lambda e: {k: v for k, v in e.items() if k not in ("lo_i", "hi_i")}
    r6 = [dict(base, **strip(e), now_vs_high=round(last / e["high"] - 1, 3)) for e in e6]
    ra = [dict(base, **strip(e), now_vs_high=round(last / e["high"] - 1, 3)) for e in ea]
    return code, r6, ra, "ok"


def main():
    lst = get_listing()
    limit = int(os.environ.get("SCAN_LIMIT", "0"))
    if limit:
        lst = lst.head(limit)
    log(f"universe: {len(lst)}  period {START.date()} ~ {END.date()}")
    rows6, rowsa, status = [], [], {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(scan_one, r) for r in lst.itertuples()]
        for i, f in enumerate(as_completed(futs), 1):
            try:
                code, r6, ra, st = f.result()
            except Exception:
                st = "error"; r6 = ra = None
                log(traceback.format_exc())
            status[st] = status.get(st, 0) + 1
            if r6:
                rows6 += r6
            if ra:
                rowsa += ra
            if i % 200 == 0:
                log(f"{i}/{len(lst)} {status}")
    log(f"done {status}")
    pd.DataFrame(rows6).sort_values("ratio", ascending=False).to_csv(
        os.path.join(OUT, "surge_6m.csv"), index=False, encoding="utf-8-sig")
    pd.DataFrame(rowsa).sort_values("ratio", ascending=False).to_csv(
        os.path.join(OUT, "surge_any.csv"), index=False, encoding="utf-8-sig")
    pd.concat(OHLCV).to_csv(os.path.join(OUT, "ohlcv_6m_episodes.csv.gz"), index=False,
                            compression="gzip")
    with open(os.path.join(OUT, "scan_log.txt"), "w") as fp:
        fp.write("\n".join(log_lines))


if __name__ == "__main__":
    main()
