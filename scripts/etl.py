"""
raw_xml/*.xml 전체를 읽어서 Star Schema Parquet으로 변환.

파일명 규칙: eurusd_YYYY_MM_DD.xml (collector.py가 저장하는 형식)

산출물:
  fact/fact_fx_quote_30m/year=YYYY/month=MM/part.parquet
  dim/dim_date.parquet
  dim/dim_time_30m.parquet
  dim/dim_currency_pair.parquet
  dim/dim_fx_session.parquet
"""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
from parser import parse_xml_file

BASE = Path("/home/claude/fx_pipeline")
RAW_DIR = BASE / "raw_xml"
FACT_DIR = BASE / "fact" / "fact_fx_quote_30m"
DIM_DIR = BASE / "dim"

FILENAME_RE = re.compile(r"eurusd_(\d{4})_(\d{2})_(\d{2})\.xml")


def discover_xml_files() -> list[tuple[Path, date]]:
    files = []
    for p in sorted(RAW_DIR.glob("*.xml")):
        m = FILENAME_RE.match(p.name)
        if not m:
            print(f"skip (파일명 규칙 불일치): {p.name}")
            continue
        y, mo, d = map(int, m.groups())
        files.append((p, date(y, mo, d)))
    return files


def build_fact_table() -> pd.DataFrame:
    files = discover_xml_files()
    if not files:
        raise FileNotFoundError(f"{RAW_DIR}에 eurusd_YYYY_MM_DD.xml 파일이 없습니다.")

    records = []
    for path, trade_date in files:
        rows = parse_xml_file(path, trade_date)
        for r in rows:
            hh, mm = r.time_label.split(":")
            dt = datetime(trade_date.year, trade_date.month, trade_date.day, int(hh), int(mm))
            records.append(
                {
                    "trade_date": trade_date,
                    "time_label": r.time_label,
                    "datetime_kst": dt,  # smbs.biz는 한국 사이트이므로 KST 기준으로 가정
                    "bid_best": r.bid_best,
                    "offer_best": r.offer_best,
                    "raw_file_path": str(path),
                }
            )

    df = pd.DataFrame(records)

    df["pair_key"] = "EURUSD"
    df["date_key"] = df["trade_date"].apply(lambda d: int(d.strftime("%Y%m%d")))
    df["time_key"] = df["time_label"].str.replace(":", "").astype(int)
    df["mid_price"] = (df["bid_best"] + df["offer_best"]) / 2
    df["spread"] = df["offer_best"] - df["bid_best"]
    df["spread_pip"] = df["spread"] * 10000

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


def build_dim_date(fact_df: pd.DataFrame) -> pd.DataFrame:
    dates = pd.to_datetime(fact_df["date_key"].astype(str), format="%Y%m%d").dt.date.unique()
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
    return pd.DataFrame(rows)


def build_dim_time_30m() -> pd.DataFrame:
    rows = []
    slot_index = 0
    for h in range(24):
        for m in (0, 30):
            time_key = h * 100 + m
            rows.append(
                {
                    "time_key": time_key,
                    "time_label": f"{h:02d}:{m:02d}",
                    "hour": h,
                    "minute": m,
                    "slot_index": slot_index,
                    # smbs.biz 소스는 08:00~18:30만 커버 -> 데이터 존재 여부 플래그
                    "in_smbs_source_range": 800 <= time_key <= 1830,
                }
            )
            slot_index += 1
    return pd.DataFrame(rows)


def build_dim_currency_pair() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "pair_key": "EURUSD",
                "pair": "EUR/USD",
                "base_currency": "EUR",
                "quote_currency": "USD",
                "pip_factor": 10000,
                "source_symbol": "EUR/USD",
                "is_active": True,
            }
        ]
    )


def build_dim_fx_session() -> pd.DataFrame:
    # smbs.biz 소스는 08:00~18:30 KST만 커버하므로, 이 구간에 맞춘 세션만 정의
    # (런던/NY 오버랩 등 심야 세션은 이 소스로는 채울 수 없음 -> 별도 소스 필요)
    return pd.DataFrame(
        [
            {
                "session_key": "KR_MORNING",
                "session_name": "국내 오전",
                "start_time_utc": "23:00",
                "end_time_utc": "02:30",
            },
            {
                "session_key": "LONDON_OPEN",
                "session_name": "런던 개장 무렵",
                "start_time_utc": "07:00",
                "end_time_utc": "09:30",
            },
        ]
    )


def run() -> None:
    fact_df = build_fact_table()

    FACT_DIR.mkdir(parents=True, exist_ok=True)
    fact_df.to_parquet(FACT_DIR, engine="pyarrow", partition_cols=["year", "month"], index=False)
    print(f"fact_fx_quote_30m: {len(fact_df)} rows -> {FACT_DIR}")

    DIM_DIR.mkdir(parents=True, exist_ok=True)
    build_dim_date(fact_df).to_parquet(DIM_DIR / "dim_date.parquet", index=False)
    build_dim_time_30m().to_parquet(DIM_DIR / "dim_time_30m.parquet", index=False)
    build_dim_currency_pair().to_parquet(DIM_DIR / "dim_currency_pair.parquet", index=False)
    build_dim_fx_session().to_parquet(DIM_DIR / "dim_fx_session.parquet", index=False)
    print("dim 테이블 4종 저장 완료")


if __name__ == "__main__":
    run()
