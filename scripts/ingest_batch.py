"""
사이트 자동화(세션/폼 POST)가 막혀 있어서 우회하는 배치 인제스트 스크립트.

지원 입력:
  1) 엑셀다운로드로 받은 .xlsx/.xls 파일 (컬럼: 날짜, 통화명, 시간대, BID BEST, OFFER BEST)
  2) 위 표를 사람이 손으로 옮겨 적은 .csv (같은 컬럼)

사용법:
  1. /mnt/user-data/uploads/ 에 다운로드한 파일들을 올려둔다 (파일명 무관, 확장자만 .xlsx/.xls/.csv)
  2. python3 ingest_batch.py 실행
  3. fact/dim parquet이 갱신된다 (기존 raw_xml 기반 데이터와 합쳐짐, 날짜 기준 중복 제거)

주의: 엑셀다운로드 파일의 실제 컬럼명이 스크린샷과 다를 수 있음(예: 대문자/한글 표기 차이).
COLUMN_MAP에서 유연하게 매칭하도록 만들어뒀지만, 실제 파일을 받아본 뒤
한 번 더 컬럼명을 맞춰야 할 수 있음.
"""

from __future__ import annotations

import glob
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

UPLOAD_DIR = Path("/mnt/user-data/uploads")
BASE = Path("/home/claude/fx_pipeline")
FACT_DIR = BASE / "fact" / "fact_fx_quote_30m"
DIM_DIR = BASE / "dim"

# 실제 컬럼명이 다르게 나올 경우 여기에 별칭을 추가하면 됨
COLUMN_MAP = {
    "date": ["날짜", "date", "trade_date"],
    "pair_name": ["통화명", "currency", "pair"],
    "time_label": ["시간대", "time", "time_label"],
    "bid": ["bid best", "bid", "bidbest"],
    "offer": ["offer best", "offer", "offerbest"],
}


def _find_col(columns: list[str], candidates: list[str]) -> str | None:
    norm = {c.strip().lower(): c for c in columns}
    for cand in candidates:
        if cand.lower() in norm:
            return norm[cand.lower()]
    return None


def load_one_file(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in (".xlsx", ".xls"):
        raw = pd.read_excel(path)
    elif path.suffix.lower() == ".csv":
        raw = pd.read_csv(path)
    else:
        raise ValueError(f"지원하지 않는 확장자: {path.suffix}")

    cols = list(raw.columns)
    col_date = _find_col(cols, COLUMN_MAP["date"])
    col_time = _find_col(cols, COLUMN_MAP["time_label"])
    col_bid = _find_col(cols, COLUMN_MAP["bid"])
    col_offer = _find_col(cols, COLUMN_MAP["offer"])

    missing = [
        n
        for n, c in [("date", col_date), ("time", col_time), ("bid", col_bid), ("offer", col_offer)]
        if c is None
    ]
    if missing:
        raise ValueError(
            f"{path.name}: 컬럼을 못 찾음 ({missing}). 실제 컬럼: {cols} "
            f"-> COLUMN_MAP을 실제 파일 컬럼명에 맞춰 수정해야 함."
        )

    df = raw[[col_date, col_time, col_bid, col_offer]].copy()
    df.columns = ["date_raw", "time_label", "bid_best", "offer_best"]

    def parse_date(v):
        if isinstance(v, (datetime, pd.Timestamp)):
            return v.date()
        s = str(v).strip().replace(".", "-").replace("/", "-")
        return datetime.strptime(s, "%Y-%m-%d").date()

    df["trade_date"] = df["date_raw"].apply(parse_date)
    df["time_label"] = df["time_label"].astype(str).str.strip()
    df["bid_best"] = pd.to_numeric(df["bid_best"], errors="coerce")
    df["offer_best"] = pd.to_numeric(df["offer_best"], errors="coerce")
    df["source_file"] = str(path)
    return df[["trade_date", "time_label", "bid_best", "offer_best", "source_file"]]


def build_fact_from_raw(raw_df: pd.DataFrame) -> pd.DataFrame:
    df = raw_df.copy()
    df["pair_key"] = "EURUSD"
    df["date_key"] = df["trade_date"].apply(lambda d: int(d.strftime("%Y%m%d")))
    df["time_key"] = df["time_label"].str.replace(":", "").astype(int)

    dt_list = []
    for _, r in df.iterrows():
        hh, mm = r["time_label"].split(":")
        dt_list.append(
            datetime(
                r["trade_date"].year, r["trade_date"].month, r["trade_date"].day, int(hh), int(mm)
            )
        )
    df["datetime_kst"] = dt_list

    df["mid_price"] = (df["bid_best"] + df["offer_best"]) / 2
    df["spread"] = df["offer_best"] - df["bid_best"]
    df["spread_pip"] = df["spread"] * 10000

    df = df.drop_duplicates(subset=["pair_key", "date_key", "time_key"], keep="last")
    df = df.sort_values(["pair_key", "datetime_kst"]).reset_index(drop=True)
    df["ret_30m"] = df.groupby("pair_key")["mid_price"].pct_change()
    df["log_ret_30m"] = np.log(df["mid_price"]) - np.log(
        df.groupby("pair_key")["mid_price"].shift(1)
    )

    df["quote_id"] = (
        df["pair_key"]
        + "_"
        + df["trade_date"].apply(lambda d: d.strftime("%Y%m%d"))
        + "_"
        + df["time_key"].astype(str)
    )
    df["ingested_at"] = pd.Timestamp.now("UTC")
    df["raw_file_path"] = df["source_file"]
    df["quality_flag"] = np.where(df["bid_best"].isna() | df["offer_best"].isna(), "MISSING", "OK")
    df["year"] = df["trade_date"].apply(lambda d: d.year)
    df["month"] = df["trade_date"].apply(lambda d: d.month)

    cols = [
        "quote_id",
        "datetime_kst",
        "date_key",
        "time_key",
        "pair_key",
        "bid_best",
        "offer_best",
        "mid_price",
        "spread",
        "spread_pip",
        "ret_30m",
        "log_ret_30m",
        "raw_file_path",
        "ingested_at",
        "quality_flag",
        "year",
        "month",
    ]
    return df[cols]


def run():
    files = [
        Path(p)
        for p in glob.glob(str(UPLOAD_DIR / "*"))
        if Path(p).suffix.lower() in (".xlsx", ".xls", ".csv")
    ]
    if not files:
        print(f"{UPLOAD_DIR}에 .xlsx/.xls/.csv 파일이 없습니다. 먼저 파일을 업로드해주세요.")
        return

    print(f"발견된 파일 {len(files)}개: {[f.name for f in files]}")
    frames = []
    for f in files:
        try:
            frames.append(load_one_file(f))
            print(f"  로드 성공: {f.name}")
        except Exception as e:
            print(f"  로드 실패: {f.name} / {e}")

    if not frames:
        print("로드된 데이터가 없습니다.")
        return

    raw_df = pd.concat(frames, ignore_index=True)
    fact_df = build_fact_from_raw(raw_df)

    FACT_DIR.mkdir(parents=True, exist_ok=True)
    fact_df.to_parquet(FACT_DIR, engine="pyarrow", partition_cols=["year", "month"], index=False)
    print(
        f"\nfact_fx_quote_30m 갱신: 총 {len(fact_df)} rows, "
        f"날짜 범위 {fact_df['date_key'].min()} ~ {fact_df['date_key'].max()}"
    )

    # dim_date는 fact 전체(기존 XML 소스 + 이번 배치)를 다시 읽어서 재생성
    all_fact = pd.read_parquet(str(FACT_DIR))
    dates = pd.to_datetime(all_fact["date_key"].astype(str), format="%Y%m%d").dt.date.unique()
    rows = []
    for d in sorted(dates):
        rows.append(
            {
                "date_key": int(d.strftime("%Y%m%d")),
                "date": d,
                "year": d.year,
                "quarter": (d.month - 1) // 3 + 1,
                "month": d.month,
                "day": d.day,
                "weekday": d.isoweekday(),
                "weekday_name": d.strftime("%A"),
                "is_weekend": d.isoweekday() >= 6,
            }
        )
    DIM_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(DIM_DIR / "dim_date.parquet", index=False)
    print(f"dim_date 갱신: 총 {len(rows)}개 거래일")


if __name__ == "__main__":
    run()
