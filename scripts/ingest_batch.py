"""
사이트 자동화(세션/폼 POST)가 막혀 있어서 우회하는 배치 인제스트 스크립트.

지원 입력 (컬럼을 보고 포맷 자동 판별):

  1) [기존] EtcExchange.jsp 계열 엑셀다운로드/CSV - EUR/USD 30분 간격 bid/offer
     컬럼: 날짜, 통화명, 시간대, BID BEST, OFFER BEST
     -> fact/fact_fx_quote_30m (30분 그레인, 기존과 동일하게 동작)

  2) [신규] StdExRate.jsp("기간별 매매기준율") 엑셀다운로드/CSV - 통화별 일별 매매기준율
     -> fact/fact_fx_daily_reference (일별 그레인, 이번에 새로 추가)

     *** 컬럼명 미검증 경고 ***
     STD_COLUMN_MAP은 실제 다운로드 파일을 아직 못 받아봐서, KITA 환율종합 페이지
     (매매기준율/현찰 살 때/현찰 팔 때/송금 보낼 때/송금 받을 때)에서 확인한 표기를
     준용한 추정치다. 실제 파일을 받으면 ValueError 메시지가 실제 컬럼 목록을 그대로
     보여주니 그걸 보고 STD_COLUMN_MAP에 별칭을 추가해서 맞출 것.

     *** 통화 컬럼이 아예 없을 가능성 경고 ***
     StdExRate.jsp는 tvchart.html?code=USD&from=...&to=... 에서 확인했듯 "통화
     하나 고르고 기간 조회"인 구조로 보인다. 즉 다운로드 파일 자체가 그 통화
     하나짜리라 통화명 컬럼이 없을 수 있음 - 그 경우를 대비해 파일명에서 3자리
     통화코드(예: EUR_기간별매매기준율.xlsx -> EUR)를 추출하는 폴백을 넣었다.
     통화명 컬럼도 없고 파일명에도 코드가 없으면 에러로 알려준다.

포맷 판별 규칙: BID BEST/OFFER BEST 컬럼이 있으면 (1), 없고 매매기준율 계열
컬럼이 있으면 (2), 둘 다 없으면 그 파일만 건너뛴다 (배치 전체를 죽이지 않음).

사용법:
  1. /mnt/user-data/uploads/ 에 다운로드한 파일들을 올려둔다 (파일명/확장자 무관,
     .xlsx/.xls/.csv면 됨 - 포맷은 컬럼을 보고 자동 판별)
  2. python3 ingest_batch.py 실행
  3. 포맷별로 해당 fact parquet이 갱신되고, dim_date/dim_currency_pair도 새로
     발견된 값 기준으로 갱신된다 (날짜/통화 기준 중복 제거, 마지막 값 우선)

fact_fx_daily_reference는 sql/schema.sql + sql_setup.py에도 반영되어 있으므로,
이 스크립트로 parquet을 갱신한 뒤 `python3 sql_setup.py`를 돌리면 제약조건이 걸린
DuckDB 테이블까지 그대로 올라간다. 제약조건을 위반하는 행은 배치를 죽이지 않고
fact_fx_daily_reference_rejects로 격리된다 (특히 '현찰 살 때 >= 현찰 팔 때' CHECK는
STD_COLUMN_MAP 매핑이 틀렸는지 잡아내는 장치를 겸하므로, 격리 건수가 많으면
컬럼 매핑부터 의심할 것).
"""

from __future__ import annotations

import glob
import re
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pa_ds

UPLOAD_DIR = Path("/mnt/user-data/uploads")
BASE = Path("/home/claude/fx_pipeline")
FACT_DIR = BASE / "fact" / "fact_fx_quote_30m"
STD_FACT_DIR = BASE / "fact" / "fact_fx_daily_reference"
DIM_DIR = BASE / "dim"

# [기존] EtcExchange.jsp 계열 (bid/offer 30분) - 변경 없음
COLUMN_MAP = {
    "date": ["날짜", "date", "trade_date"],
    "pair_name": ["통화명", "currency", "pair"],
    "time_label": ["시간대", "time", "time_label"],
    "bid": ["bid best", "bid", "bidbest"],
    "offer": ["offer best", "offer", "offerbest"],
}

# [신규] StdExRate.jsp 계열 (일별 매매기준율) - 미검증 추정치, 위 모듈 docstring 참고
STD_COLUMN_MAP = {
    "date": ["일자", "날짜", "date"],
    "pair_name": ["통화명", "통화", "currency", "pair"],
    "base_rate": ["매매기준율", "매매 기준율", "기준율", "매매기준환율", "base rate", "standard rate"],
    "cash_buy": ["현찰 살 때", "현찰살때", "cash buy"],
    "cash_sell": ["현찰 팔 때", "현찰팔때", "cash sell"],
    "wire_send": ["송금 보낼 때", "송금보낼때", "wire send"],
    "wire_receive": ["송금 받을 때", "송금받을때", "wire receive"],
}

# 앞뒤가 알파벳으로 안 막힌 대문자 3글자만 통화코드로 인정 (밑줄/공백/문자열
# 시작끝은 통과시킴 - "EUR_기간별..." 의 언더스코어에서 매칭 안 되는 걸 방지)
CURRENCY_CODE_RE = re.compile(r"(?<![A-Za-z])([A-Z]{3})(?![A-Za-z])")


# 컬럼명 정규화: 공백/괄호/구두점/단위표기를 다 지운 뒤 비교한다.
# "현찰 살 때" / "현찰살때" / "현찰살때(원)" / "현찰 살 때 (KRW)" 를 모두 같은 것으로 본다.
_COL_NOISE_RE = re.compile(r"[\s()\[\]{}<>·・.,\-_/\\:;'\"]+")


def _normalize_col(name: object) -> str:
    return _COL_NOISE_RE.sub("", str(name)).strip().lower()


def _find_col(columns: list[str], candidates: list[str]) -> str | None:
    """후보 이름 중 하나에 해당하는 실제 컬럼명을 찾는다 (없으면 None).

    실제 다운로드 파일의 컬럼명을 아직 확정 못 한 상태라(STD_COLUMN_MAP 주석 참고),
    정확히 일치하는 것만 찾으면 "매매기준율(원)" 같은 흔한 변형 하나에도 깨진다.
    그래서 3단계로 찾는다:

      1) 정규화 후 완전 일치        - 가장 안전
      2) 정규화 후 부분 문자열 포함  - "매매기준율" 후보가 "매매기준율(원)"에 매칭
      3) 못 찾으면 None

    2단계는 오매칭 위험이 있어서(예: "매매기준율" 후보가 "전일대비매매기준율"에도
    걸림) 후보를 포함하는 컬럼이 여럿이면 *가장 짧은* 것을 고른다 - 군더더기가
    덜 붙은 쪽이 대개 원하는 컬럼이다. 그리고 2단계로 찾았을 때는 어떤 컬럼을
    골랐는지 print로 남긴다 (조용히 틀린 컬럼을 쓰는 게 제일 위험하므로).
    """
    norm_map: dict[str, str] = {}
    for c in columns:
        norm_map.setdefault(_normalize_col(c), c)

    norm_cands = [_normalize_col(c) for c in candidates]

    for nc in norm_cands:
        if nc in norm_map:
            return norm_map[nc]

    for nc in norm_cands:
        hits = sorted((n for n in norm_map if nc and nc in n), key=len)
        if hits:
            chosen = norm_map[hits[0]]
            print(f"  컬럼 추정 매칭: '{candidates[norm_cands.index(nc)]}' -> '{chosen}'")
            return chosen

    return None


def _read_any(path: Path) -> pd.DataFrame:
    if path.suffix.lower() in (".xlsx", ".xls"):
        return pd.read_excel(path)
    if path.suffix.lower() == ".csv":
        return pd.read_csv(path)
    raise ValueError(f"지원하지 않는 확장자: {path.suffix}")


def _parse_date(v) -> date:
    if isinstance(v, (datetime, pd.Timestamp)):
        return v.date()
    s = str(v).strip()
    if any(ch in s for ch in "년월일"):
        # "2026년 08월 20일" -> 공백을 먼저 다 지워야 "2026- 08- 20"이 안 된다
        s = re.sub(r"\s+", "", s)
        s = re.sub(r"[년월]", "-", s).replace("일", "")
    elif " " in s:
        # "2026-08-20 00:00:00"처럼 시각이 붙어 오면 날짜 부분만 쓴다
        s = s.split()[0]
    s = s.replace(".", "-").replace("/", "-").rstrip("-")
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"날짜로 해석할 수 없는 값: {v!r} (정규화 후: {s!r})")


def _infer_currency_from_filename(path: Path) -> str | None:
    m = CURRENCY_CODE_RE.search(path.stem.upper())
    return m.group(1) if m else None


def _detect_format(columns: list[str]) -> str:
    """'legacy_intraday' / 'std_daily' / 'unknown'."""
    if _find_col(columns, COLUMN_MAP["bid"]) and _find_col(columns, COLUMN_MAP["offer"]):
        return "legacy_intraday"
    if _find_col(columns, STD_COLUMN_MAP["base_rate"]):
        return "std_daily"
    return "unknown"


# ---------------------------------------------------------------------------
# [기존] EtcExchange.jsp 계열 (bid/offer 30분)
# ---------------------------------------------------------------------------


def load_legacy_intraday(raw: pd.DataFrame, path: Path) -> pd.DataFrame:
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
    df["trade_date"] = df["date_raw"].apply(_parse_date)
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


# ---------------------------------------------------------------------------
# [신규] StdExRate.jsp 계열 (일별 매매기준율)
# ---------------------------------------------------------------------------


def load_std_daily(raw: pd.DataFrame, path: Path) -> pd.DataFrame:
    cols = list(raw.columns)
    col_date = _find_col(cols, STD_COLUMN_MAP["date"])
    col_rate = _find_col(cols, STD_COLUMN_MAP["base_rate"])
    if col_date is None or col_rate is None:
        raise ValueError(
            f"{path.name}: 일자/매매기준율 컬럼을 못 찾음. 실제 컬럼: {cols} "
            f"-> STD_COLUMN_MAP을 실제 파일 컬럼명에 맞춰 수정해야 함."
        )

    col_pair = _find_col(cols, STD_COLUMN_MAP["pair_name"])
    if col_pair is not None:
        pair_code = raw[col_pair].astype(str).str.extract(CURRENCY_CODE_RE)[0]
    else:
        inferred = _infer_currency_from_filename(path)
        if inferred is None:
            raise ValueError(
                f"{path.name}: 통화명 컬럼이 없고 파일명에서도 통화코드(3자리 대문자)를 "
                f"못 찾음. 파일명을 'EUR_기간별매매기준율.xlsx'처럼 통화코드를 포함해서 "
                f"바꾼 뒤 다시 올려주세요."
            )
        pair_code = pd.Series([inferred] * len(raw))

    df = pd.DataFrame(
        {
            "trade_date": raw[col_date].apply(_parse_date),
            "pair_code": pair_code,
            "base_rate": pd.to_numeric(raw[col_rate], errors="coerce"),
        }
    )
    for key in ("cash_buy", "cash_sell", "wire_send", "wire_receive"):
        c = _find_col(cols, STD_COLUMN_MAP[key])
        df[key] = pd.to_numeric(raw[c], errors="coerce") if c else np.nan

    df["source_file"] = str(path)
    return df


def build_fact_from_std_daily(raw_df: pd.DataFrame) -> pd.DataFrame:
    df = raw_df.copy()
    df["pair_key"] = df["pair_code"] + "KRW"
    df["date_key"] = df["trade_date"].apply(lambda d: int(d.strftime("%Y%m%d")))

    df = df.drop_duplicates(subset=["pair_key", "date_key"], keep="last")
    df = df.sort_values(["pair_key", "trade_date"]).reset_index(drop=True)
    df["ret_1d"] = df.groupby("pair_key")["base_rate"].pct_change()
    df["log_ret_1d"] = np.log(df["base_rate"]) - np.log(
        df.groupby("pair_key")["base_rate"].shift(1)
    )

    df["reference_id"] = (
        df["pair_key"] + "_" + df["trade_date"].apply(lambda d: d.strftime("%Y%m%d"))
    )
    df["ingested_at"] = pd.Timestamp.now("UTC")
    df["quality_flag"] = np.where(df["base_rate"].isna(), "MISSING", "OK")
    df["year"] = df["trade_date"].apply(lambda d: d.year)
    df["month"] = df["trade_date"].apply(lambda d: d.month)

    cols = [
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
    return df[cols]


# ---------------------------------------------------------------------------
# parquet 읽기/쓰기 유틸
# ---------------------------------------------------------------------------


def _read_existing(directory: Path) -> pd.DataFrame | None:
    """이미 적재된 fact parquet이 있으면 읽어온다 (없으면 None)."""
    if not directory.exists():
        return None
    try:
        return pd.read_parquet(str(directory))
    except Exception as e:
        print(f"  경고: 기존 {directory} 읽기 실패({e}) - 이번 배치만으로 덮어씀")
        return None


def _write_partitioned(df: pd.DataFrame, directory: Path, partition_cols: list[str]) -> None:
    """year/month 파티션에 '덮어쓰기'로 저장.

    *** 실제로 겪은 버그 (2026-08-20) - 두 단계로 발견/수정함 ***

    1단계: df.to_parquet(dir, engine="pyarrow", partition_cols=[...])
    (etl.py/기존 ingest_batch.py가 쓰던 방식)를 이 스크립트로 두 번 연속
    실행해서 재현해봤더니, 같은 (pair_key, date_key) 조합인데도 두 번째
    실행 후 fact_fx_daily_reference 행 수가 4 -> 8로 늘어났다. pandas.
    to_parquet의 파티션 쓰기 기본 동작이 "파티션 디렉토리를 비우고 다시
    쓰기"가 아니라 "새 파일을 파티션 디렉토리에 추가"라서, 재실행할 때마다
    겹치는 데이터가 쌓여서 중복된다.

    이 버그는 이 파일뿐 아니라 etl.py/sql_setup.py가 읽는 원본
    fact_fx_quote_30m 자체도 (기존 ingest_batch.py나 etl.py를 재실행한
    적이 있다면) 이미 영향받았을 수 있다 - 한 번 `SELECT quote_id,
    COUNT(*) FROM ... GROUP BY quote_id HAVING COUNT(*) > 1`로 중복 여부를
    확인해보는 걸 권함.

    2단계: 1단계를 pyarrow.dataset.write_dataset의
    existing_data_behavior="delete_matching"으로 고치면 "쓰는 파티션만
    지우고 다시 쓰기"가 되어 재실행 중복은 없어지는데, 그러면 이번 배치에
    없는 (같은 연/월 파티션 안의) 예전 날짜가 통째로 사라지는 *다른* 문제가
    생긴다 (예: 이번엔 8월 3~4일만 올렸는데 기존에 8월 1~2일이 있었다면
    8월 파티션을 이번 배치로 덮어쓰면서 1~2일이 날아감). 그래서 이 함수를
    부르기 *전에* run()에서 기존 데이터를 먼저 읽어 합치고 dedup까지 끝낸
    "완전한" df를 넘기도록 했다 - 이 함수 자체는 병합을 하지 않고 그냥
    파티션 단위로 덮어쓰기만 한다.
    """
    directory.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    part_schema = pa.schema([table.schema.field(c) for c in partition_cols])
    pa_ds.write_dataset(
        table,
        base_dir=str(directory),
        format="parquet",
        partitioning=pa_ds.partitioning(part_schema, flavor="hive"),
        existing_data_behavior="delete_matching",
    )


# ---------------------------------------------------------------------------
# dim 갱신 (기존 + 신규 fact 통합)
# ---------------------------------------------------------------------------


def refresh_dim_date() -> None:
    """fact_fx_quote_30m + fact_fx_daily_reference 전체를 다시 읽어서 dim_date 재생성."""
    date_keys: set[int] = set()
    for fact_dir in (FACT_DIR, STD_FACT_DIR):
        if not fact_dir.exists():
            continue
        try:
            d = pd.read_parquet(str(fact_dir), columns=["date_key"])
            date_keys.update(int(k) for k in d["date_key"].tolist())
        except Exception as e:
            print(f"  dim_date 갱신 중 {fact_dir} 읽기 실패: {e}")

    if not date_keys:
        return

    dates = sorted(
        pd.to_datetime(pd.Series(sorted(date_keys)).astype(str), format="%Y%m%d").dt.date
    )
    rows = [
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
        for d in dates
    ]
    DIM_DIR.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(DIM_DIR / "dim_date.parquet", index=False)
    print(f"dim_date 갱신: 총 {len(rows)}개 거래일 (30분호가 + 일별기준율 통합)")


def refresh_dim_currency_pair(pair_codes: set[str]) -> None:
    """std_daily에서 새로 발견된 통화코드를 dim_currency_pair.parquet에 upsert."""
    path = DIM_DIR / "dim_currency_pair.parquet"
    if path.exists():
        existing = pd.read_parquet(path)
    else:
        existing = pd.DataFrame(
            columns=[
                "pair_key",
                "pair",
                "base_currency",
                "quote_currency",
                "pip_factor",
                "source_symbol",
                "is_active",
            ]
        )

    known = set(existing["pair_key"]) if not existing.empty else set()
    new_rows = []
    for code in sorted(pair_codes):
        pair_key = f"{code}KRW"
        if pair_key in known:
            continue
        new_rows.append(
            {
                "pair_key": pair_key,
                "pair": f"{code}/KRW",
                "base_currency": code,
                "quote_currency": "KRW",
                "pip_factor": 100 if code == "JPY" else 10000,  # JPY 관행 - 확인 필요
                "source_symbol": code,
                "is_active": True,
            }
        )
    if new_rows:
        updated = pd.concat([existing, pd.DataFrame(new_rows)], ignore_index=True)
        DIM_DIR.mkdir(parents=True, exist_ok=True)
        updated.to_parquet(path, index=False)
        print(f"  dim_currency_pair 갱신: {[r['pair_key'] for r in new_rows]} 추가")


# ---------------------------------------------------------------------------
# 실행
# ---------------------------------------------------------------------------


def run() -> None:
    files = [
        Path(p)
        for p in glob.glob(str(UPLOAD_DIR / "*"))
        if Path(p).suffix.lower() in (".xlsx", ".xls", ".csv")
    ]
    if not files:
        print(f"{UPLOAD_DIR}에 .xlsx/.xls/.csv 파일이 없습니다. 먼저 파일을 업로드해주세요.")
        return

    print(f"발견된 파일 {len(files)}개: {[f.name for f in files]}")

    legacy_frames: list[pd.DataFrame] = []
    std_frames: list[pd.DataFrame] = []

    for f in files:
        try:
            raw = _read_any(f)
        except Exception as e:
            print(f"  읽기 실패: {f.name} / {e}")
            continue

        fmt = _detect_format(list(raw.columns))
        try:
            if fmt == "legacy_intraday":
                legacy_frames.append(load_legacy_intraday(raw, f))
                print(f"  로드 성공 (기존 30분 호가): {f.name}")
            elif fmt == "std_daily":
                std_frames.append(load_std_daily(raw, f))
                print(f"  로드 성공 (신규 일별 매매기준율): {f.name}")
            else:
                print(f"  포맷 인식 실패, 건너뜀: {f.name} (컬럼: {list(raw.columns)})")
        except Exception as e:
            print(f"  로드 실패: {f.name} / {e}")

    if legacy_frames:
        fact_df = build_fact_from_raw(pd.concat(legacy_frames, ignore_index=True))
        existing = _read_existing(FACT_DIR)
        if existing is not None:
            fact_df = pd.concat([existing, fact_df], ignore_index=True)
            fact_df = fact_df.drop_duplicates(
                subset=["pair_key", "date_key", "time_key"], keep="last"
            )
            fact_df = fact_df.sort_values(["pair_key", "datetime_kst"]).reset_index(drop=True)
            # 기존 데이터와 합친 뒤 다시 계산 - 안 그러면 이번 배치 첫 행의
            # ret_30m이 "배치 시작 = 결측"으로 잘못 끊긴다 (배치 경계 문제).
            fact_df["ret_30m"] = fact_df.groupby("pair_key")["mid_price"].pct_change()
            fact_df["log_ret_30m"] = np.log(fact_df["mid_price"]) - np.log(
                fact_df.groupby("pair_key")["mid_price"].shift(1)
            )
        _write_partitioned(fact_df, FACT_DIR, ["year", "month"])
        print(
            f"\nfact_fx_quote_30m 갱신: 총 {len(fact_df)} rows (기존 병합 포함), "
            f"날짜 범위 {fact_df['date_key'].min()} ~ {fact_df['date_key'].max()}"
        )

    if std_frames:
        std_df = build_fact_from_std_daily(pd.concat(std_frames, ignore_index=True))
        existing_std = _read_existing(STD_FACT_DIR)
        if existing_std is not None:
            std_df = pd.concat([existing_std, std_df], ignore_index=True)
            std_df = std_df.drop_duplicates(subset=["pair_key", "date_key"], keep="last")
            std_df = std_df.sort_values(["pair_key", "trade_date"]).reset_index(drop=True)
            std_df["ret_1d"] = std_df.groupby("pair_key")["base_rate"].pct_change()
            std_df["log_ret_1d"] = np.log(std_df["base_rate"]) - np.log(
                std_df.groupby("pair_key")["base_rate"].shift(1)
            )
        _write_partitioned(std_df, STD_FACT_DIR, ["year", "month"])
        print(
            f"\nfact_fx_daily_reference 갱신: 총 {len(std_df)} rows (기존 병합 포함), "
            f"통화 {sorted(std_df['pair_code'].unique().tolist())}, "
            f"날짜 범위 {std_df['date_key'].min()} ~ {std_df['date_key'].max()}"
        )
        refresh_dim_currency_pair(set(std_df["pair_code"].unique().tolist()))

    if not legacy_frames and not std_frames:
        print("로드된 데이터가 없습니다.")
        return

    refresh_dim_date()


if __name__ == "__main__":
    run()
