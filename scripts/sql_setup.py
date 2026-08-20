"""
fact/dim parquet -> 영구 DuckDB 파일(db/fx_pipeline.duckdb)에 실제 SQL 스키마로 적재.

지금까지의 파이프라인(etl.py, ingest_batch.py)은 파일 기반(parquet)이라
PK/FK/CHECK 같은 제약조건이 전혀 강제되지 않았음. 이 스크립트는 sql/schema.sql로
실제 제약조건이 걸린 테이블을 만들고, 위반하는 행은 죽이지 않고
fact_fx_quote_30m_rejects로 격리한다.

실행 순서:
  1. sql/schema.sql 실행 (CREATE TABLE IF NOT EXISTS, 여러 번 실행해도 안전)
  2. dim 4종 적재 (fact보다 먼저 - FK 때문에 순서 중요)
  3. fact 적재:
     a) 우선 전체 배치 INSERT를 시도 (빠름, 위반 없으면 이걸로 끝)
     b) 실패하면 행 단위로 재시도해서 위반 행만 격리 (느리지만 원인 격리 가능)

사용법:
  python3 sql_setup.py                 # 기본 경로로 적재
  python3 sql_setup.py --fresh          # DB 파일 삭제하고 처음부터 재생성
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

BASE = Path("/home/claude/fx_pipeline")
DB_PATH = BASE / "db" / "fx_pipeline.duckdb"
SCHEMA_PATH = BASE / "sql" / "schema.sql"
FACT_GLOB = str(BASE / "fact" / "fact_fx_quote_30m" / "year=*" / "month=*" / "*.parquet")
DIM_DIR = BASE / "dim"

DIM_LOAD_ORDER = [
    ("dim_currency_pair", DIM_DIR / "dim_currency_pair.parquet"),
    ("dim_date", DIM_DIR / "dim_date.parquet"),
    ("dim_time_30m", DIM_DIR / "dim_time_30m.parquet"),
    ("dim_fx_session", DIM_DIR / "dim_fx_session.parquet"),
]

FACT_COLUMNS = [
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


def apply_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(SCHEMA_PATH.read_text(encoding="utf-8"))


def load_dims(con: duckdb.DuckDBPyConnection) -> None:
    for table, path in DIM_LOAD_ORDER:
        if not path.exists():
            print(f"  건너뜀 (파일 없음): {table} <- {path}")
            continue
        # dim은 전체를 다시 채우는 방식(idempotent) - 매번 최신 parquet 기준으로 동기화
        con.execute(f"DELETE FROM {table}")
        try:
            con.execute(f"INSERT INTO {table} SELECT * FROM read_parquet('{path}')")
            n = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"  적재 완료: {table} ({n} rows)")
        except duckdb.Error as e:
            print(f"  적재 실패: {table} / {type(e).__name__}: {e}")
            raise  # dim 적재 실패는 fact도 못 쌓으므로 바로 중단


def _insert_fact_batch(con: duckdb.DuckDBPyConnection) -> None:
    cols = ", ".join(FACT_COLUMNS)
    con.execute(f"""
        INSERT INTO fact_fx_quote_30m ({cols})
        SELECT {cols} FROM read_parquet('{FACT_GLOB}')
        """)


def _insert_fact_row_by_row(con: duckdb.DuckDBPyConnection) -> tuple[int, int]:
    """배치 삽입이 실패했을 때 행 단위로 재시도. (성공 건수, 격리 건수) 반환."""
    all_rows = con.execute(
        f"SELECT {', '.join(FACT_COLUMNS)} FROM read_parquet('{FACT_GLOB}')"
    ).fetchall()

    placeholders = ", ".join(["?"] * len(FACT_COLUMNS))
    insert_sql = (
        f"INSERT INTO fact_fx_quote_30m ({', '.join(FACT_COLUMNS)}) VALUES ({placeholders})"
    )
    reject_sql = f"""
        INSERT INTO fact_fx_quote_30m_rejects
            ({', '.join(FACT_COLUMNS)}, reject_reason)
        VALUES ({placeholders}, ?)
    """

    ok, rejected = 0, 0
    for row in all_rows:
        try:
            con.execute(insert_sql, row)
            ok += 1
        except duckdb.ConstraintException as e:
            con.execute(reject_sql, list(row) + [f"ConstraintException: {e}"])
            rejected += 1
        except duckdb.Error as e:
            # 그 외 예상 못한 타입 변환 오류 등도 죽지 않고 격리
            con.execute(reject_sql, list(row) + [f"{type(e).__name__}: {e}"])
            rejected += 1
    return ok, rejected


def load_fact(con: duckdb.DuckDBPyConnection) -> None:
    try:
        _insert_fact_batch(con)
        n = con.execute("SELECT COUNT(*) FROM fact_fx_quote_30m").fetchone()[0]
        print(f"  적재 완료 (배치 일괄): fact_fx_quote_30m ({n} rows)")
        return
    except duckdb.ConstraintException as e:
        print(f"  배치 적재 중 제약조건 위반 발생 - 행 단위로 재시도합니다. ({e})")
    except duckdb.Error as e:
        print(f"  배치 적재 실패 ({type(e).__name__}) - 행 단위로 재시도합니다. ({e})")

    ok, rejected = _insert_fact_row_by_row(con)
    print(f"  적재 완료 (행 단위): 성공 {ok} rows, 격리 {rejected} rows")
    if rejected:
        print("  격리된 행은 fact_fx_quote_30m_rejects 테이블에서 reject_reason으로 확인 가능")


def run(fresh: bool = False) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if fresh and DB_PATH.exists():
        DB_PATH.unlink()
        print(f"기존 DB 삭제: {DB_PATH}")

    con = duckdb.connect(str(DB_PATH))
    try:
        print("1) 스키마 적용")
        apply_schema(con)

        print("2) dim 테이블 적재")
        load_dims(con)

        print("3) fact 테이블 적재")
        # fact를 다시 채울 때 중복 적재 방지를 위해 매번 비움
        # (운영 규모가 커지면 date_key 기준 증분 적재로 바꿔야 함 - 지금은 전체 재적재)
        con.execute("DELETE FROM fact_fx_quote_30m")
        con.execute("DELETE FROM fact_fx_quote_30m_rejects")
        load_fact(con)
    finally:
        con.close()

    print(f"\n완료: {DB_PATH}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--fresh", action="store_true", help="DB 파일을 삭제하고 처음부터 재생성")
    args = parser.parse_args()
    run(fresh=args.fresh)
