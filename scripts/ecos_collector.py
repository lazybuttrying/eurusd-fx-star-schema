"""
한국은행 ECOS(경제통계시스템) Open API로 통화별 매매기준율(일별) 수집.

*** 이 스크립트는 Claude가 검증하지 못했다 (2026-08-20) ***
ecos.bok.or.kr은 (1) Claude 샌드박스 bash_tool의 아웃바운드 허용 도메인 목록에
없고, (2) web_fetch로 접근해봤더니 robots.txt가 자동 접근 자체를 막아놔서
(KB국민은행 okbfex.kbstar.com과 동일 패턴) API 문서 페이지조차 못 읽어봤다.
아래 URL 패턴/응답 스키마는 공개 커뮤니티 자료(ecos-reader, PublicDataReader,
FinanceDataReader wiki 등)에서 공통적으로 확인한 내용을 종합한 것이지, 실제
응답을 직접 받아서 검증한 게 아니다. 최초 실행 후 실제 응답 구조가 다르면
parse_ecos_json()을 그에 맞게 고칠 것.

*** API 키 발급 (Claude가 대신 못 함 - 계정 생성이라 직접 해야 함) ***
https://ecos.bok.or.kr/ 접속 -> 회원가입 -> Open API -> 인증키 신청 (무료,
즉시 발급). 발급받은 키는 코드에 하드코딩하지 말고 환경변수로 넘길 것:
    export ECOS_API_KEY=발급받은키

*** 통계표코드(stat_code) 확정 안 됨 ***
"주요국 통화의 대원화 환율" 계열로 731Y001이 커뮤니티 자료에서 자주 언급되지만
한국은행 공식 문서로 직접 확인은 못 했다. run()이 discover_items()로 이 표에
실제 어떤 통화가 들어있는지 먼저 조회해서 보여주므로, 그 목록에 USD/EUR 같은
익숙한 이름이 보이는지 확인한 뒤 item_code를 맞춰서 진행할 것 - 확인 없이 바로
대량 수집으로 넘어가지 말 것 (smbs.biz 때 겪은 "날짜 무시하고 같은 응답" 버그와
같은 종류의 사고를 방지하려는 목적, collector.py의 verify_date_sensitivity와
같은 맥락).

*** 출력 포맷: ingest_batch.py와 바로 연결되게 설계 ***
결과를 '일자,매매기준율' 컬럼의 CSV로 저장하고, 파일명에 통화코드를 넣는다
(예: USD_ecos_매매기준율.csv). ingest_batch.py의 STD_COLUMN_MAP + 파일명
통화코드 추론 폴백을 그대로 타므로, 이 CSV를 /mnt/user-data/uploads/에 올리면
수정 없이 fact_fx_daily_reference로 바로 적재된다 - smbs.biz StdExRate.jsp
엑셀과 같은 fact 테이블을 공유한다 (같은 (pair_key, date_key)면 나중에 올린
쪽이 우선 - CONTRIBUTING.md "데이터 품질 규칙" 참고). 두 소스가 같은 날짜에
대해 서로 다른 값을 준다면 그건 그것대로 흥미로운 신호이니, 처음 몇 번은
겹치는 기간으로 두 소스를 다 올려서 값을 대조해보는 걸 권함.

산출물: ecos_out/<코드>_ecos_매매기준율.csv
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import pandas as pd
import requests

API_KEY = os.environ.get("ECOS_API_KEY", "")  # 하드코딩하지 말고 환경변수 권장
BASE_URL = "https://ecos.bok.or.kr/api"

# 커뮤니티 자료에서 확인한 "주요국 통화 대원화환율" 후보 - discover_items()로 검증할 것
STAT_CODE_CANDIDATES = {
    "731Y001": "주요국 통화의 대원화환율 (일별, 확인 필요)",
}

# item_code1은 통화마다 다를 수 있음 - discover_items() 결과로 실제 값을 확인하고
# 여기 값을 덮어쓸 것. 아래는 검증 전 추정치.
ITEM_CODE_GUESS = {
    "USD": "0000001",
    "JPY": "0000002",
    "EUR": "0000003",
    "CNY": "0000053",
}


def _url(service: str, *parts: str) -> str:
    if not API_KEY:
        raise RuntimeError(
            "ECOS_API_KEY가 없습니다. `export ECOS_API_KEY=발급받은키` 로 설정한 뒤 다시 실행해주세요."
        )
    return "/".join([BASE_URL, service, API_KEY, "json", "kr", *parts])


def discover_items(stat_code: str, start_count: int = 1, end_count: int = 100) -> pd.DataFrame:
    """이 통계표(stat_code)에 실제로 어떤 항목(통화)이 있는지 조회.
    대량 수집 전에 반드시 이걸로 맞는 표/통화코드인지 먼저 확인할 것."""
    url = _url("StatisticItemList", str(start_count), str(end_count), stat_code)
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    data = resp.json()

    rows = data.get("StatisticItemList", {}).get("row")
    if not rows:
        raise ValueError(
            f"{stat_code}: 항목을 못 찾음 - stat_code가 틀렸거나 응답 구조가 예상과 다름. "
            f"원본 응답: {data}"
        )
    return pd.DataFrame(rows)


def fetch_series(
    stat_code: str,
    item_code1: str,
    start_date: date,
    end_date: date,
    cycle: str = "D",
    start_count: int = 1,
    end_count: int = 10000,
) -> pd.DataFrame:
    """일별(cycle='D') 시계열 조회. 날짜 포맷은 D 주기일 때 YYYYMMDD."""
    url = _url(
        "StatisticSearch",
        str(start_count),
        str(end_count),
        stat_code,
        cycle,
        start_date.strftime("%Y%m%d"),
        end_date.strftime("%Y%m%d"),
        item_code1,
    )
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    data = resp.json()

    if "RESULT" in data:  # ECOS는 에러도 200으로 내려주고 RESULT 필드에 코드/메시지를 담는다고 함
        raise ValueError(f"ECOS 에러 응답: {data['RESULT']}")

    rows = data.get("StatisticSearch", {}).get("row")
    if not rows:
        raise ValueError(
            f"응답에 데이터가 없음 - stat_code/item_code/기간을 확인할 것. 원본 응답: {data}"
        )
    return pd.DataFrame(rows)


def parse_ecos_json(raw: pd.DataFrame) -> pd.DataFrame:
    """ECOS 표준 컬럼(TIME, DATA_VALUE 추정)을 ingest_batch.py 호환 포맷으로 변환.
    실제 응답을 못 받아봐서 컬럼명이 다르면(예: TIME이 아니라 DATE 등) 여기를 고칠 것 -
    KeyError가 나면 raw.columns를 print해서 실제 이름을 확인하면 됨."""
    df = pd.DataFrame(
        {
            "일자": pd.to_datetime(raw["TIME"], format="%Y%m%d").dt.strftime("%Y.%m.%d"),
            "매매기준율": pd.to_numeric(raw["DATA_VALUE"], errors="coerce"),
        }
    )
    return df.sort_values("일자").reset_index(drop=True)


def collect_currency(
    code: str,
    item_code1: str,
    start_date: date,
    end_date: date,
    stat_code: str = "731Y001",
    output_dir: str = "ecos_out",
) -> Path:
    raw = fetch_series(stat_code, item_code1, start_date, end_date)
    tidy = parse_ecos_json(raw)

    out_path = Path(output_dir)
    out_path.mkdir(parents=True, exist_ok=True)
    file_path = out_path / f"{code}_ecos_매매기준율.csv"
    tidy.to_csv(file_path, index=False, encoding="utf-8")
    print(f"saved: {file_path} ({len(tidy)} rows)")
    return file_path


def run() -> None:
    if not API_KEY:
        print("ECOS_API_KEY 환경변수가 없습니다. 먼저 발급받은 키를 설정해주세요:")
        print("  export ECOS_API_KEY=발급받은키")
        return

    stat_code = next(iter(STAT_CODE_CANDIDATES))
    print(
        f"1단계: {stat_code}({STAT_CODE_CANDIDATES[stat_code]}) 표에 실제 어떤 항목이 있는지 확인"
    )
    try:
        items = discover_items(stat_code)
    except Exception as e:
        print(f"조회 실패: {e}")
        print(
            "stat_code 731Y001 자체가 틀렸을 수 있음 - ECOS 사이트 '통계검색'에서 직접 찾아볼 것."
        )
        return

    print(items.to_string())
    print(
        "\n위 목록에서 원하는 통화의 항목코드(ITEM_CODE 계열 컬럼)를 확인한 뒤, "
        "ITEM_CODE_GUESS를 실제 값으로 맞추고 아래처럼 collect_currency()를 "
        "직접 호출해서 실행할 것 (예시 - 실제 item_code로 교체 필요):\n"
        '    collect_currency("USD", ITEM_CODE_GUESS["USD"], date(2026, 7, 1), date(2026, 8, 20))\n'
        '    collect_currency("EUR", ITEM_CODE_GUESS["EUR"], date(2026, 7, 1), date(2026, 8, 20))\n'
    )


if __name__ == "__main__":
    run()
