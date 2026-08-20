"""
한국은행 ECOS(경제통계시스템) Open API로 통화별 매매기준율(일별) 수집.

*** 이 스크립트는 여전히 검증하지 못했다 (2026-08-20 재시도) ***
접속을 다시 시도해봤지만 결과는 동일하다. 이번 세션의 아웃바운드는 정책 프록시를
거치는데, ecos.bok.or.kr:443 / www.bok.or.kr:443 둘 다 CONNECT 단계에서 게이트웨이가
403을 돌려준다 (조직 egress 정책의 허용 도메인이 아님). 같은 방식으로 api.github.com은
200이 떨어지므로 네트워크 자체가 죽은 게 아니라 bok.or.kr 도메인만 막힌 것이다.
DNS는 정상 응답한다 (ecos.bok.or.kr -> 210.104.132.71). 즉 이 환경에서는 API 키가
있어도 실호출이 불가능하다 - 검증은 네트워크가 열린 로컬에서 해야 한다.
(이전 시도 기록: web_fetch 경로도 robots.txt가 자동 접근을 막아 API 문서 페이지조차
못 읽었다 - KB국민은행 okbfex.kbstar.com과 동일 패턴.)

아래 URL 패턴/응답 스키마는 공개 커뮤니티 자료(ecos-reader, PublicDataReader,
FinanceDataReader wiki 등)에서 공통적으로 확인한 내용을 종합한 것이지, 실제
응답을 직접 받아서 검증한 게 아니다. 최초 실행 후 실제 응답 구조가 다르면
parse_ecos_json()을 그에 맞게 고칠 것.

*** 로컬에서 검증할 때는 --probe 부터 ***
    python3 scripts/ecos_collector.py --probe
probe()가 키 유무 -> 접속 가능 여부 -> ECOS RESULT 에러코드 -> 응답 스키마 순으로
한 단계씩 끊어서 진단하고, 실패한 단계와 원인만 딱 찍어준다. 대량 수집 전에 이걸로
"어디까지 되는지"를 먼저 확정할 것.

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
import sys
from dataclasses import dataclass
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

# probe()가 접속 가능 여부만 볼 때 쓰는 더미 키. 유효한 키가 아니어도 ECOS가 200 + RESULT를
# 돌려주기만 하면 "호스트까지는 닿았다"가 증명되므로, 키 유효성과 접속 가능 여부를 분리할 수 있다.
PROBE_DUMMY_KEY = "probe0000000000000000000000"  # 시크릿 아님, 일부러 틀린 값

# 커뮤니티 자료에서 정리된 ECOS RESULT 코드 - 이것도 실응답으로 검증한 값은 아니다.
# 모르는 코드가 오면 그냥 원문을 그대로 보여준다.
RESULT_CODE_HINTS = {
    "INFO-000": "정상 처리",
    "INFO-100": "인증키가 유효하지 않음 - ECOS 사이트에서 발급받은 키가 맞는지 확인할 것",
    "INFO-200": "조건에 맞는 데이터가 없음 - stat_code/item_code/기간을 확인할 것",
    "ERROR-100": "필수 파라미터 누락 - URL 조립이 잘못됐을 가능성",
    "ERROR-101": "주기(cycle) 값 오류 - 일별이면 'D'",
    "ERROR-200": "파일 타입 오류 - URL의 'json' 자리 확인",
    "ERROR-300": "조회 건수 값 오류",
    "ERROR-301": "조회 건수 초과 - end_count를 줄여서 나눠 받을 것",
    "ERROR-400": "검색 범위 오류 - start_date/end_date 포맷(YYYYMMDD) 확인",
    "ERROR-500": "ECOS 서버 오류 - 잠시 후 재시도",
    "ERROR-600": "ECOS DB 연결 오류 - 잠시 후 재시도",
    "ERROR-601": "ECOS SQL 오류 - 잠시 후 재시도",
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


@dataclass
class ProbeStage:
    """진단 한 단계의 결과. ok=False면 message에 원인과 다음 액션을 담는다."""

    name: str
    ok: bool
    message: str


def classify_request_error(exc: Exception) -> str:
    """requests 예외를 "무엇 때문에 못 갔는지"로 번역한다.
    프록시 정책 차단(403 CONNECT)과 그냥 네트워크 죽은 것을 섞어 보면 헛다리를 짚게 된다."""
    text = str(exc)
    if isinstance(exc, requests.exceptions.ProxyError) or "CONNECT" in text or "403" in text:
        return (
            "프록시/게이트웨이 단계에서 차단됨 (CONNECT 403 계열). ecos.bok.or.kr이 이 환경의 "
            "아웃바운드 허용 도메인이 아니라는 뜻 - 네트워크가 열린 로컬에서 실행할 것. "
            f"원문: {text}"
        )
    if isinstance(exc, requests.exceptions.Timeout):
        return f"타임아웃 - ECOS가 느리거나 방화벽이 조용히 드롭 중. 원문: {text}"
    if isinstance(exc, requests.exceptions.SSLError):
        return f"TLS 검증 실패 - 사내 프록시 CA 설정(REQUESTS_CA_BUNDLE)을 확인할 것. 원문: {text}"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return f"연결 실패 (DNS/라우팅) - 호스트명과 회선을 확인할 것. 원문: {text}"
    return f"{type(exc).__name__}: {text}"


def describe_result_code(result: dict[str, str]) -> str:
    """ECOS는 에러도 HTTP 200 + RESULT 필드로 내려준다. 코드에 힌트를 붙여서 보여준다."""
    code = str(result.get("CODE", "?"))
    message = str(result.get("MESSAGE", ""))
    hint = RESULT_CODE_HINTS.get(code, "알려진 코드 목록에 없음 - ECOS 문서에서 직접 확인할 것")
    return f"RESULT {code}: {message} ({hint})"


def probe(api_key: str | None = None, stat_code: str | None = None) -> list[ProbeStage]:
    """키 -> 접속 -> 인증 -> 스키마 순으로 한 단계씩 끊어서 진단한다.
    실패한 단계에서 멈추고, 그때까지의 결과를 돌려준다 (부수효과: 네트워크 호출만, 파일은 안 씀)."""
    key = api_key if api_key is not None else API_KEY
    target_stat_code = stat_code or next(iter(STAT_CODE_CANDIDATES))
    stages: list[ProbeStage] = []

    # 1단계: 접속 가능 여부. 일부러 틀린 더미 키로 쏴서, 응답이 오기만 하면 "닿았다"로 본다.
    reach_url = "/".join([BASE_URL, "StatisticTableList", PROBE_DUMMY_KEY, "json", "kr", "1", "1"])
    try:
        resp = requests.get(reach_url, timeout=20)
    except Exception as e:  # 진단이 목적이라 예외 종류를 가리지 않고 전부 번역한다
        stages.append(ProbeStage("접속", False, classify_request_error(e)))
        return stages
    stages.append(ProbeStage("접속", True, f"ecos.bok.or.kr 응답 도착 (HTTP {resp.status_code})"))

    # 2단계: 키 유무. 여기서부터는 진짜 키가 없으면 더 못 간다.
    if not key:
        stages.append(
            ProbeStage(
                "인증키",
                False,
                "ECOS_API_KEY 환경변수가 비어 있음 - `export ECOS_API_KEY=발급받은키` 후 재실행",
            )
        )
        return stages
    stages.append(ProbeStage("인증키", True, f"환경변수 있음 (길이 {len(key)})"))

    # 3단계: 실제 키로 호출해서 RESULT 에러가 나는지 확인.
    auth_url = "/".join(
        [BASE_URL, "StatisticItemList", key, "json", "kr", "1", "10", target_stat_code]
    )
    try:
        resp = requests.get(auth_url, timeout=20)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:  # 위와 같은 이유
        stages.append(ProbeStage("인증/조회", False, classify_request_error(e)))
        return stages

    if "RESULT" in data:
        stages.append(ProbeStage("인증/조회", False, describe_result_code(data["RESULT"])))
        return stages

    rows = data.get("StatisticItemList", {}).get("row")
    if not rows:
        stages.append(
            ProbeStage(
                "인증/조회",
                False,
                f"RESULT 에러는 없는데 row가 비어 있음 - stat_code {target_stat_code}가 "
                f"틀렸을 수 있음. 원본 응답: {data}",
            )
        )
        return stages
    stages.append(ProbeStage("인증/조회", True, f"{target_stat_code} 항목 {len(rows)}건 수신"))

    # 4단계: 응답 스키마가 parse_ecos_json()의 가정(TIME/DATA_VALUE)과 맞는지.
    columns = sorted(rows[0].keys())
    stages.append(
        ProbeStage(
            "스키마",
            True,
            f"StatisticItemList 컬럼: {columns} - 여기서 통화별 ITEM_CODE를 골라 "
            "ITEM_CODE_GUESS에 반영할 것. TIME/DATA_VALUE 가정은 StatisticSearch 응답에서 "
            "다시 확인해야 하며, 다르면 parse_ecos_json()을 고칠 것",
        )
    )
    return stages


def run_probe() -> None:
    """--probe 진입점. 단계별 결과를 사람이 읽기 좋게 출력한다."""
    print("ECOS 접속 진단 시작 (--probe)")
    stages = probe()
    for stage in stages:
        mark = "OK  " if stage.ok else "FAIL"
        print(f"  [{mark}] {stage.name}: {stage.message}")

    if stages and all(s.ok for s in stages):
        print("\n전 단계 통과 - discover_items()/collect_currency()로 진행해도 됨.")
    else:
        print("\n마지막 FAIL 단계를 먼저 해결한 뒤 다시 --probe 할 것.")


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
    if "--probe" in sys.argv[1:]:
        run_probe()
    else:
        run()
