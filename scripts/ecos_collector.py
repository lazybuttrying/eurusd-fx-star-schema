"""
한국은행 ECOS(경제통계시스템) Open API로 통화별 매매기준율(일별) 수집.

*** 이 스크립트는 Claude가 실제 응답으로 검증하지 못했다 (2026-08-20) ***
ecos.bok.or.kr은 이 작업 환경의 이그레스 정책에서 차단되어 있다(bash/WebFetch
양쪽 모두 403 / EGRESS_BLOCKED). 그래서 아래 URL 패턴과 응답 스키마는 공개
커뮤니티 자료(ecos-reader, PublicDataReader, FinanceDataReader wiki 등)에서
공통적으로 확인한 내용을 종합한 것이지, 직접 받아본 게 아니다.

대신 "틀렸을 때 사용자가 코드를 고쳐서 다시 돌려야 하는" 구조를 최대한 없앴다:
  - 통계표/항목 코드를 하드코딩하지 않고 API로 조회해서 자동으로 맞춘다
  - 응답 컬럼명이 예상과 달라도 후보군에서 찾아본 뒤, 그래도 없으면 실제
    컬럼 목록을 그대로 보여준다
  - --dump-raw로 원본 JSON을 파일로 남긴다 (그 파일만 있으면 파서 확정 가능)

*** API 키 ***
https://ecos.bok.or.kr/ 회원가입 -> Open API -> 인증키 신청 (무료, 즉시 발급).
키는 코드에 하드코딩하지 말고 환경변수로 넘긴다:

    export ECOS_API_KEY=발급받은키
    python3 scripts/ecos_collector.py --currency USD EUR --from 2026-01-01

*** 사용 예 ***
    # 통계표 코드가 맞는지부터 보고 싶을 때 (수집 안 함)
    python3 scripts/ecos_collector.py --list-items

    # '환율'이 들어간 통계표를 검색 (731Y001이 틀렸을 때)
    python3 scripts/ecos_collector.py --search-stat 환율

    # 실제 수집 + 원본 JSON 보존
    python3 scripts/ecos_collector.py --currency USD EUR --from 2026-01-01 --dump-raw

*** 출력 포맷: ingest_batch.py와 바로 연결됨 ***
'일자,매매기준율' 컬럼 CSV로 저장하고 파일명에 통화코드를 넣는다
(예: USD_ecos_매매기준율.csv). ingest_batch.py의 STD_COLUMN_MAP + 파일명 통화코드
추론 폴백을 그대로 타므로, 이 CSV를 업로드 디렉토리에 넣고 ingest_batch.py를
돌리면 수정 없이 fact_fx_daily_reference로 적재된다 - smbs.biz StdExRate.jsp
엑셀과 같은 fact 테이블을 공유한다(같은 (pair_key, date_key)면 나중 것이 우선).
두 소스가 같은 날짜에 다른 값을 주면 그 자체로 흥미로운 신호이니, 처음 몇 번은
겹치는 기간을 둘 다 올려서 대조해보는 걸 권함.

산출물: ecos_out/<코드>_ecos_매매기준율.csv (+ --dump-raw 시 원본 JSON)
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import requests

BASE_URL = "https://ecos.bok.or.kr/api"

# 커뮤니티 자료에서 "주요국 통화의 대원화환율(일별)"로 가장 자주 언급되는 코드.
# 틀렸을 수 있으므로 --search-stat으로 직접 찾을 수 있게 해뒀다.
DEFAULT_STAT_CODE = "731Y001"

# 항목명(한글)으로 통화를 찾기 위한 별칭. 우선순위 순서대로 시도한다.
# "달러"만으로 찾으면 호주달러/홍콩달러에 잘못 걸리므로 구체적인 것부터 둔다.
CURRENCY_ALIASES: dict[str, list[str]] = {
    "USD": ["미국달러", "미국 달러", "USD", "미국"],
    "EUR": ["유로", "EUR"],
    "JPY": ["일본엔", "일본 엔", "JPY", "일본"],
    "CNY": ["위안", "중국", "CNY"],
    "GBP": ["영국파운드", "파운드", "GBP", "영국"],
    "AUD": ["호주달러", "AUD", "호주"],
    "HKD": ["홍콩", "HKD"],
    "CHF": ["스위스", "CHF"],
    "CAD": ["캐나다", "CAD"],
}

# 응답 컬럼명이 자료마다 조금씩 다르게 소개되어 있어서 후보군으로 찾는다
TIME_COL_CANDIDATES = ["TIME", "DATE", "PRD_DE"]
VALUE_COL_CANDIDATES = ["DATA_VALUE", "VALUE", "DT"]
ITEM_CODE_CANDIDATES = ["ITEM_CODE", "ITEM_CODE1", "ITEM_CD"]
ITEM_NAME_CANDIDATES = ["ITEM_NAME", "ITEM_NAME1", "ITEM_NM"]
STAT_CODE_CANDIDATES = ["STAT_CODE", "STAT_CD"]
STAT_NAME_CANDIDATES = ["STAT_NAME", "STAT_NM"]


def _api_key() -> str:
    key = os.environ.get("ECOS_API_KEY", "").strip()
    if not key:
        raise SystemExit(
            "ECOS_API_KEY 환경변수가 없습니다.\n"
            "  export ECOS_API_KEY=발급받은키\n"
            "키를 소스코드나 커밋에 넣지 마세요."
        )
    return key


def _pick_col(df: pd.DataFrame, candidates: list[str]) -> str | None:
    upper = {c.upper(): c for c in df.columns}
    for cand in candidates:
        if cand.upper() in upper:
            return upper[cand.upper()]
    return None


def _get(service: str, *parts: str) -> dict:
    url = "/".join([BASE_URL, service, _api_key(), "json", "kr", *parts])
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    # ECOS는 에러도 HTTP 200으로 내려주고 RESULT 필드에 코드/메시지를 담는다고 함
    if isinstance(data, dict) and "RESULT" in data:
        raise RuntimeError(f"ECOS 에러 응답: {data['RESULT']}")
    return data


def _rows(data: dict, service: str) -> pd.DataFrame:
    """응답에서 row 배열을 꺼낸다. 최상위 키가 서비스명과 다를 수 있어 폴백을 둔다."""
    block = data.get(service)
    if block is None:
        # 최상위 키가 예상과 다르면, row를 가진 첫 블록을 쓴다
        for v in data.values():
            if isinstance(v, dict) and "row" in v:
                block = v
                break
    rows = (block or {}).get("row")
    if not rows:
        raise RuntimeError(
            f"응답에 데이터가 없습니다. 최상위 키: {list(data)} / 원본 일부: {str(data)[:400]}"
        )
    return pd.DataFrame(rows)


def search_stat_tables(keyword: str, limit: int = 300) -> pd.DataFrame:
    """통계표 목록에서 키워드가 들어간 표를 찾는다 (stat_code가 틀렸을 때 사용)."""
    df = _rows(_get("StatisticTableList", "1", str(limit), ""), "StatisticTableList")
    name_col = _pick_col(df, STAT_NAME_CANDIDATES)
    if name_col is None:
        return df
    return df[df[name_col].astype(str).str.contains(keyword, na=False)]


def discover_items(stat_code: str, limit: int = 300) -> pd.DataFrame:
    return _rows(_get("StatisticItemList", "1", str(limit), stat_code), "StatisticItemList")


def resolve_item_code(items: pd.DataFrame, currency: str) -> tuple[str, str]:
    """항목 목록에서 통화에 해당하는 (item_code, item_name)을 찾는다."""
    code_col = _pick_col(items, ITEM_CODE_CANDIDATES)
    name_col = _pick_col(items, ITEM_NAME_CANDIDATES)
    if code_col is None or name_col is None:
        raise RuntimeError(
            f"항목 코드/이름 컬럼을 못 찾음. 실제 컬럼: {list(items.columns)} "
            f"-> ITEM_CODE_CANDIDATES / ITEM_NAME_CANDIDATES에 실제 이름을 추가할 것."
        )

    names = items[name_col].astype(str)
    for alias in CURRENCY_ALIASES.get(currency, [currency]):
        hits = items[names.str.contains(alias, case=False, na=False)]
        if not hits.empty:
            # 군더더기가 덜 붙은(짧은) 이름을 고른다
            hits = hits.assign(_len=hits[name_col].astype(str).str.len()).sort_values("_len")
            row = hits.iloc[0]
            return str(row[code_col]), str(row[name_col])

    raise RuntimeError(
        f"{currency}에 해당하는 항목을 못 찾음. 이 통계표의 항목들:\n"
        + items[[code_col, name_col]].to_string(index=False)
    )


def fetch_series(
    stat_code: str, item_code: str, start: date, end: date, cycle: str = "D"
) -> tuple[pd.DataFrame, dict]:
    fmt = "%Y%m%d" if cycle == "D" else "%Y%m"
    data = _get(
        "StatisticSearch",
        "1",
        "100000",
        stat_code,
        cycle,
        start.strftime(fmt),
        end.strftime(fmt),
        item_code,
    )
    return _rows(data, "StatisticSearch"), data


def parse_ecos_json(raw: pd.DataFrame) -> pd.DataFrame:
    """ECOS 응답을 ingest_batch.py 호환 포맷('일자','매매기준율')으로 변환."""
    time_col = _pick_col(raw, TIME_COL_CANDIDATES)
    value_col = _pick_col(raw, VALUE_COL_CANDIDATES)
    if time_col is None or value_col is None:
        raise RuntimeError(
            f"시간/값 컬럼을 못 찾음. 실제 컬럼: {list(raw.columns)}\n"
            f"-> TIME_COL_CANDIDATES / VALUE_COL_CANDIDATES에 실제 이름을 추가하면 됩니다.\n"
            f"   (--dump-raw로 남긴 JSON을 보내주시면 대신 맞춰드립니다.)"
        )

    times = raw[time_col].astype(str).str.strip()
    parsed = pd.to_datetime(times, format="%Y%m%d", errors="coerce")
    if parsed.isna().all():  # 월별(YYYYMM) 등 다른 주기로 받은 경우
        parsed = pd.to_datetime(times, errors="coerce")

    df = pd.DataFrame(
        {
            "일자": parsed.dt.strftime("%Y.%m.%d"),
            "매매기준율": pd.to_numeric(raw[value_col], errors="coerce"),
        }
    ).dropna(subset=["일자"])
    return df.sort_values("일자").reset_index(drop=True)


def collect_currency(
    currency: str,
    items: pd.DataFrame,
    start: date,
    end: date,
    stat_code: str,
    output_dir: Path,
    dump_raw: bool = False,
) -> Path:
    item_code, item_name = resolve_item_code(items, currency)
    print(f"  {currency}: item_code={item_code} ('{item_name}')")

    raw, raw_json = fetch_series(stat_code, item_code, start, end)
    output_dir.mkdir(parents=True, exist_ok=True)

    if dump_raw:
        raw_path = output_dir / f"{currency}_ecos_raw.json"
        raw_path.write_text(
            json.dumps(raw_json, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(f"    원본 JSON 저장: {raw_path}")

    tidy = parse_ecos_json(raw)
    file_path = output_dir / f"{currency}_ecos_매매기준율.csv"
    tidy.to_csv(file_path, index=False, encoding="utf-8")
    print(f"    저장: {file_path} ({len(tidy)} rows, {tidy['일자'].min()} ~ {tidy['일자'].max()})")
    return file_path


def _parse_date_arg(s: str) -> date:
    return datetime.strptime(s.replace(".", "-").replace("/", "-"), "%Y-%m-%d").date()


def main() -> None:
    ap = argparse.ArgumentParser(description="한국은행 ECOS 매매기준율 수집기")
    ap.add_argument("--currency", nargs="+", default=["USD", "EUR"], help="통화코드 (기본: USD EUR)")
    ap.add_argument("--from", dest="start", type=_parse_date_arg, help="시작일 YYYY-MM-DD")
    ap.add_argument("--to", dest="end", type=_parse_date_arg, help="종료일 YYYY-MM-DD (기본: 오늘)")
    ap.add_argument("--stat-code", default=DEFAULT_STAT_CODE, help=f"통계표 코드 (기본: {DEFAULT_STAT_CODE})")
    ap.add_argument("--output-dir", default="ecos_out", type=Path)
    ap.add_argument("--list-items", action="store_true", help="통계표의 항목 목록만 출력하고 종료")
    ap.add_argument("--search-stat", metavar="키워드", help="키워드로 통계표 검색하고 종료")
    ap.add_argument("--dump-raw", action="store_true", help="원본 JSON도 파일로 저장")
    args = ap.parse_args()

    if args.search_stat:
        print(f"'{args.search_stat}'이(가) 들어간 통계표:")
        print(search_stat_tables(args.search_stat).to_string(index=False))
        return

    print(f"통계표 {args.stat_code}의 항목 조회 중...")
    try:
        items = discover_items(args.stat_code)
    except Exception as e:
        raise SystemExit(
            f"항목 조회 실패: {e}\n"
            f"-> --search-stat 환율 로 통계표 코드를 직접 찾아본 뒤 --stat-code로 넘겨주세요."
        )

    if args.list_items:
        print(items.to_string(index=False))
        return

    end = args.end or date.today()
    start = args.start or date(end.year, 1, 1)
    print(f"수집 기간: {start} ~ {end}")

    saved, failed = [], []
    for cur in args.currency:
        try:
            saved.append(collect_currency(cur, items, start, end, args.stat_code, args.output_dir, args.dump_raw))
        except Exception as e:
            # 한 통화가 실패해도 나머지는 계속한다
            failed.append((cur, str(e)))
            print(f"  {cur}: 실패 - {e}")

    print(f"\n완료: {len(saved)}개 저장, {len(failed)}개 실패")
    if saved:
        print("이 CSV들을 ingest_batch.py의 업로드 디렉토리에 넣고 실행하면 "
              "fact_fx_daily_reference로 적재됩니다.")


if __name__ == "__main__":
    main()
