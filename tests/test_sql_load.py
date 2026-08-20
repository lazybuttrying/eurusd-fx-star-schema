"""
sql_setup.py의 DuckDB 적재를 합성 데이터로 검증 (네트워크 불필요, duckdb 필요).

확인 항목:
  1. 일별 매매기준율이 fact_fx_daily_reference로 적재되고,
     CHECK 위반 행은 죽지 않고 _rejects로 격리되는지
  2. 같은 스크립트를 두 번 돌려도 행 수가 그대로인지 (멱등성)
     - 특히 --fresh 없이 재실행할 때 dim DELETE가 FK로 거부되던 버그 회귀 방지
  3. 30분 호가 fact와 일별 fact가 한 DB에 공존하고 같은 date_key로 조인되는지
"""

import shutil
import tempfile
from pathlib import Path

import duckdb
import pandas as pd

import _ctx
import etl
import ingest_batch as ib
import sql_setup as ss


def _make_workspace() -> Path:
    tmp = Path(tempfile.mkdtemp()) / "fx_pipeline"
    (tmp / "sql").mkdir(parents=True)
    shutil.copy(_ctx.REPO_ROOT / "sql" / "schema.sql", tmp / "sql" / "schema.sql")

    ib.BASE = tmp
    ib.FACT_DIR = tmp / "fact" / "fact_fx_quote_30m"
    ib.STD_FACT_DIR = tmp / "fact" / "fact_fx_daily_reference"
    ib.DIM_DIR = tmp / "dim"
    ib.DIM_DIR.mkdir(parents=True, exist_ok=True)

    ss.BASE = tmp
    ss.DB_PATH = tmp / "db" / "fx_pipeline.duckdb"
    ss.SCHEMA_PATH = tmp / "sql" / "schema.sql"
    ss.DIM_DIR = tmp / "dim"
    ss.DIM_LOAD_ORDER = [(t, ss.DIM_DIR / Path(p).name) for t, p in ss.DIM_LOAD_ORDER]
    ss.FACT_SPECS = [
        {**s, "glob": str(tmp / "fact" / s["table"] / "year=*" / "month=*" / "*.parquet")}
        for s in ss.FACT_SPECS
    ]
    return tmp


def test_daily_reference_load_and_quarantine() -> None:
    tmp = _make_workspace()

    # 통화명 컬럼이 없는 파일 -> 파일명에서 통화코드를 추론하는 폴백 경로도 같이 탄다
    src = tmp / "EUR_기간별매매기준율.csv"
    pd.DataFrame(
        {
            "일자": ["2026.08.17", "2026.08.18", "2026.08.19", "2026.08.20"],
            "매매기준율": [1587.20, 1591.40, 1588.05, 1592.90],
            "현찰 살 때": [1616.80, 1621.10, 1617.70, 1622.60],
            "현찰 팔 때": [1557.60, 1561.70, 1558.40, 1563.20],
        }
    ).to_csv(src, index=False, encoding="utf-8")

    fact = ib.build_fact_from_std_daily(ib.load_std_daily(ib._read_any(src), src))

    # 일부러 CHECK(cash_buy >= cash_sell)를 위반하는 행을 섞는다
    bad = fact.iloc[[0]].copy()
    bad["reference_id"] = "EURKRW_20260821"
    bad["trade_date"] = pd.Timestamp("2026-08-21").date()
    bad["date_key"] = 20260821
    bad["cash_buy"], bad["cash_sell"] = 1500.0, 1700.0
    fact = pd.concat([fact, bad], ignore_index=True)

    ib._write_partitioned(fact, ib.STD_FACT_DIR, ["year", "month"])
    ib.refresh_dim_date()
    ib.refresh_dim_currency_pair(set(fact["pair_code"]))

    ss.run(fresh=True)
    con = duckdb.connect(str(ss.DB_PATH))
    ok = con.execute("SELECT COUNT(*) FROM fact_fx_daily_reference").fetchone()[0]
    rej = con.execute("SELECT COUNT(*) FROM fact_fx_daily_reference_rejects").fetchone()[0]
    reason = con.execute("SELECT reject_reason FROM fact_fx_daily_reference_rejects").fetchone()[0]
    con.close()

    assert (ok, rej) == (4, 1), (ok, rej)
    assert "CHECK" in reason, reason
    print(f"  OK  적재 {ok}행 / 격리 {rej}행 (사유에 CHECK 포함)")

    # 재실행해도 늘거나 죽지 않아야 한다 (FK 순서 버그 회귀 방지)
    ss.run(fresh=False)
    con = duckdb.connect(str(ss.DB_PATH))
    again = con.execute("SELECT COUNT(*) FROM fact_fx_daily_reference").fetchone()[0]
    con.close()
    assert again == 4, again
    print(f"  OK  --fresh 없이 재실행해도 {again}행 유지")


def test_two_facts_coexist() -> None:
    tmp = _make_workspace()

    leg = tmp / "EtcExchange_EURUSD.csv"
    pd.DataFrame(
        {
            "날짜": ["2026.08.19"] * 3,
            "통화명": ["EUR/USD"] * 3,
            "시간대": ["09:00", "09:30", "10:00"],
            "BID BEST": [1.0912, 1.0918, 1.0907],
            "OFFER BEST": [1.0914, 1.0920, 1.0909],
        }
    ).to_csv(leg, index=False, encoding="utf-8")
    ib._write_partitioned(
        ib.build_fact_from_raw(ib.load_legacy_intraday(ib._read_any(leg), leg)),
        ib.FACT_DIR,
        ["year", "month"],
    )

    std = tmp / "USD_기간별매매기준율.csv"
    pd.DataFrame({"일자": ["2026.08.19", "2026.08.20"], "매매기준율": [1387.10, 1391.60]}).to_csv(
        std, index=False, encoding="utf-8"
    )
    factd = ib.build_fact_from_std_daily(ib.load_std_daily(ib._read_any(std), std))
    ib._write_partitioned(factd, ib.STD_FACT_DIR, ["year", "month"])

    etl.build_dim_time_30m().to_parquet(ib.DIM_DIR / "dim_time_30m.parquet", index=False)
    etl.build_dim_fx_session().to_parquet(ib.DIM_DIR / "dim_fx_session.parquet", index=False)
    etl.build_dim_currency_pair().to_parquet(ib.DIM_DIR / "dim_currency_pair.parquet", index=False)
    ib.refresh_dim_currency_pair(set(factd["pair_code"]))
    ib.refresh_dim_date()

    ss.run(fresh=True)
    ss.run(fresh=False)

    con = duckdb.connect(str(ss.DB_PATH))
    n30 = con.execute("SELECT COUNT(*) FROM fact_fx_quote_30m").fetchone()[0]
    nd = con.execute("SELECT COUNT(*) FROM fact_fx_daily_reference").fetchone()[0]
    joined = con.execute(
        """
        SELECT COUNT(*) FROM fact_fx_quote_30m q
        JOIN fact_fx_daily_reference r ON r.date_key = q.date_key
        """
    ).fetchone()[0]
    pairs = [r[0] for r in con.execute("SELECT pair_key FROM dim_currency_pair ORDER BY 1").fetchall()]
    con.close()

    assert (n30, nd) == (3, 2), (n30, nd)
    assert joined == 3, joined
    assert "EURUSD" in pairs and "USDKRW" in pairs, pairs
    print(f"  OK  30분호가 {n30}행 + 일별 {nd}행 공존, date_key 조인 {joined}건")


def run() -> None:
    test_daily_reference_load_and_quarantine()
    test_two_facts_coexist()


if __name__ == "__main__":
    run()
    print("PASS")
