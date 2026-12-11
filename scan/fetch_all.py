"""코스피·코스닥 전 종목 10년 일봉을 받아 parquet로 저장 (백테스트용)."""
import os, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import pandas as pd
import FinanceDataReader as fdr

END = datetime.now(); START = END - timedelta(days=365 * 10 + 400)  # 앞쪽 신고가 계산용 여유
OUT = "data"; os.makedirs(OUT, exist_ok=True)

frames = []
for mk in ("KOSPI", "KOSDAQ"):
    for a in range(5):
        try:
            df = fdr.StockListing(mk); df["Mkt"] = mk; frames.append(df); print("listing", mk, len(df), list(df.columns)[:6]); break
        except Exception as e:
            print("listing fail", mk, repr(e)); time.sleep(10)
if not frames:
    df = fdr.StockListing("KRX"); df["Mkt"] = df.get("Market", ""); frames.append(df)
lst = pd.concat(frames)
lst = lst.rename(columns={"Symbol": "Code"}) if "Code" not in lst.columns else lst
lst["Code"] = lst["Code"].astype(str).str.zfill(6)
lst = lst[lst.Code.str.endswith("0") & ~lst.Name.str.contains("스팩|리츠|SPAC", na=False)].drop_duplicates("Code")
try:
    dl = fdr.StockListing("KRX-DELISTING"); print("delisting list", len(dl))
except Exception as e:
    dl = None; print("delisting list fail", e)

def get(code):
    for a in range(3):
        try:
            d = fdr.DataReader(code, START.strftime("%Y-%m-%d"), END.strftime("%Y-%m-%d"))
            if d is None or d.empty: return None
            d = d[["Open", "High", "Low", "Close", "Volume"]].copy(); d["Code"] = code
            return d.reset_index()
        except Exception:
            time.sleep(1.5 * (a + 1))
    return None

with ThreadPoolExecutor(8) as ex:
    res = [r for r in ex.map(get, lst.Code) if r is not None]
all_ = pd.concat(res)
for c in ["Open", "High", "Low", "Close"]: all_[c] = all_[c].astype("float32")
all_["Volume"] = all_["Volume"].astype("int64")
all_.to_parquet(f"{OUT}/ohlcv.parquet", index=False, compression="zstd")
lst[["Code", "Name", "Mkt"]].to_csv(f"{OUT}/listing.csv", index=False, encoding="utf-8-sig")
print("rows", len(all_), "codes", all_.Code.nunique(), "MB", os.path.getsize(f"{OUT}/ohlcv.parquet") / 1e6)
