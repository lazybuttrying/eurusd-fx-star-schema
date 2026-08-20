"""
fact/dim parquet -> 영구 DuckDB 파일(db/fx_pipeline.duckdb)에 실제 SQL 스키마로 적재.

지금까지의 파이프라인(etl.py, ingest_batch.py)은 파일 기반(parquet)이라
PK/FK/CHECK 같은 제약조건이 전혀 강제되지 않았음. 이 스크립트는 sql/schema.sql로
실제 제약조건이 걸린 테이블을 만들고, 위반하는 행은 죽이지 않고
<fact 테이블>_rejects로 격리한다.

적재 대상 fact (FACT_SPECS):
  - fact_fx_quote_30m        : 30분 그레인 bid/offer (기존)
  - fact_fx_daily_reference  : 일별 그레인 매매기준율 (ingest_batch.py std_daily 경로)
parquet 디렉토리가 아직 없는 fact는 조용히 건너뛴다 (한쪽만 쌓인 상태에서도 동작).

실행 순서:
  1. sql/schema.sql 실행 (CREATE TABLE IF NOT EXISTS, 여러 번 실행해도 안전)
  2. fact 비우기 -> dim 4종 적재 (FK 때문에 이 순서여야 함 - clear_facts 참고)
  3. fact 적재 (fact별로):
     a) 우선 전체 배치 INSERT를 시도 (빠름, 위반 없으면 이걸로 끝)
     b) 실패하면 행 단위로 재시도해서 위반 행만 격리 (느리지만 원인 격리 가능)

사용법:
  python3 sql_setup.py                 # 기본 경로로 적재
  python3 sql_setup.py --fresh          # DB 파일 삭제하고 처음부터 재생성
"""

from __future__ import annotations

import argparse
import glob as globlib
from pathlib import Path

import duckdb

BASE = Path("/home/claude/fx_pipeline")
DB_PATH = BASE / "db" / "fx_pipeline.duckdb"
SCHEMA_PATH = BASE / "sql" / "schema.sql"
DIM_DIR = BASE / "dim"

DIM_LOAD_ORDER = [
    ("dim_currency_pair", DIM_DIR / "dim_currency_pair.parquet"),
    ("dim_date", DIM_DIR / "dim_date.parquet"),
    ("dim_time_30m", DIM_DIR / "dim_time_30m.parquet"),
    ("dim_fx_session", DIM_DIR / "dim_fx_session.parquet"),
]

# 컬럼 순서는 ingest_batch.py가 만드는 parquet 컬럼과 1:1로 맞춰야 한다
# (SELECT를 컬럼명으로 하므로 순서 자체는 무관하지만, 이름이 하나라도 다르면 실패).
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

STD_FACT_COLUMNS = [
    "reference_id",
    "trade_date",
    "date_key",
    "pair_key",
    "pair_code",
    "base_rate",
    "cash_buy",
    "cash_sell",
    "wire_send",
    "wire_receive",
    "ret_1d",
    "log_ret_1d",
    "source_file",
    "ingested_at",
    "quality_flag",
    "year",
    "month",
]


def _fact_glob(name: str) -> str:
    return str(BASE / "fact" / name / "year=*" / "month=*" / "*.parquet")


FACT_SPECS = [
    {
        "table": "fact_fx_quote_30m",
        "rejects": "fact_fx_quote_30m_rejects",
        "glob": _fact_glob("fact_fx_quote_30m"),
        "columns": FACT_COLUMNS,
    },
    {
        "table": "fact_fx_daily_reference",
        "rejects": "fact_fx_daily_reference_rejects",
        "glob": _fact_glob("fact_fx_daily_reference"),
        "columns": STD_FACT_COLUMNS,
    },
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


def _insert_fact_batch(con: duckdb.DuckDBPyConnection, spec: dict) -> None:
    cols = ", ".join(spec["columns"])
    con.execute(f"""
        INSERT INTO {spec["table"]} ({cols})
        SELECT {cols} FROM read_parquet('{spec["glob"]}')
        """)


def _insert_fact_row_by_row(con: duckdb.DuckDBPyConnection, spec: dict) -> tuple[int, int]:
    """배치 삽입이 실패했을 때 행 단위로 재시도. (성공 건수, 격리 건수) 반환."""
    cols = spec["columns"]
    all_rows = con.execute(
        f"SELECT {', '.join(cols)} FROM read_parquet('{spec['glob']}')"
    ).fetchall()

    placeholders = ", ".join(["?"] * len(cols))
    insert_sql = (
        f"INSERT INTO {spec['table']} ({', '.join(cols)}) VALUES ({placeholders})"
    )
    reject_sql = f"""
        INSERT INTO {spec["rejects"]}
            ({', '.join(cols)}, reject_reason)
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


def clear_facts(con: duckdb.DuckDBPyConnection) -> None:
    """모든 fact/격리 테이블을 비운다. dim보다 *먼저* 불러야 한다.

    *** 실제로 겪은 버그 (2026-08-20) ***
    load_dims()가 dim을 idempotent하게 다시 채우려고 `DELETE FROM dim_*`를 하는데,
    fact에 행이 남아 있으면 DuckDB가 FK 위반으로 그 DELETE를 거부한다
    ("key \"pair_key: EURKRW\" is still referenced by a foreign key").
    그래서 --fresh로 DB를 새로 만들 때는 통과하지만, 기존 DB에 대고 두 번째로
    실행하면 2단계(dim 적재)에서 죽었다. fact를 먼저 비우면 dim DELETE가 통과한다.

    parquet이 없어서 이번에 적재를 건너뛸 fact도 무조건 비운다 - 안 그러면 그
    남은 행이 다시 dim DELETE를 막는다.
    """
    for spec in FACT_SPECS:
        con.execute(f"DELETE FROM {spec['table']}")
        con.execute(f"DELETE FROM {spec['rejects']}")


def load_fact(con: duckdb.DuckDBPyConnection, spec: dict) -> None:
    table = spec["table"]

    # parquet이 아직 하나도 없으면 건너뛴다. (이 가드가 없으면 read_parquet이
    # "No files found"로 던지고, 행 단위 재시도에서도 같은 에러가 나서 죽는다.)
    if not globlib.glob(spec["glob"]):
        print(f"  건너뜀 (parquet 없음): {table} <- {spec['glob']}")
        return

    try:
        _insert_fact_batch(con, spec)
        n = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        print(f"  적재 완료 (배치 일괄): {table} ({n} rows)")
        return
    except duckdb.ConstraintException as e:
        print(f"  [{table}] 배치 적재 중 제약조건 위반 발생 - 행 단위로 재시도합니다. ({e})")
    except duckdb.Error as e:
        print(f"  [{table}] 배치 적재 실패 ({type(e).__name__}) - 행 단위로 재시도합니다. ({e})")

    # 배치가 실패해도 일부 행이 들어갔을 수 있으므로 다시 비우고 처음부터
    con.execute(f"DELETE FROM {table}")
    ok, rejected = _insert_fact_row_by_row(con, spec)
    print(f"  적재 완료 (행 단위): {table} 성공 {ok} rows, 격리 {rejected} rows")
    if rejected:
        print(f"  격리된 행은 {spec['rejects']} 테이블에서 reject_reason으로 확인 가능")


def run(fresh: bool = False) -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    if fresh and DB_PATH.exists():
        DB_PATH.unlink()
        print(f"기존 DB 삭제: {DB_PATH}")

    con = duckdb.connect(str(DB_PATH))
    try:
        print("1) 스키마 적용")
        apply_schema(con)

        # dim을 다시 채우기 전에 fact를 먼저 비운다 (FK 때문에 순서 중요 - clear_facts 참고)
        print("2) dim 테이블 적재")
        clear_facts(con)
        load_dims(con)

        print("3) fact 테이블 적재")
        for spec in FACT_SPECS:
            load_fact(con, spec)
    finally:
        con.close()

    print(f"\n완료: {DB_PATH}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--fresh", action="store_true", help="DB 파일을 삭제하고 처음부터 재생성")
    args = parser.parse_args()
    run(fresh=args.fresh)
