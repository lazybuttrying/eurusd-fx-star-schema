"""
smbs.biz EtcExchange_xml.jsp 수집 스크립트

*** 실행 전 반드시 확인할 것 ***
실제 테스트 결과 (2026-07-09), arr_value를 2026_07_01과 2026_07_02로
다르게 요청했는데 응답 XML이 완전히 동일했다. 즉:

  1) 서버가 세션/쿠키 기반으로 "마지막 조회한 날짜"를 캐싱하고 있어서
     날짜 파라미터가 URL만으로는 반영되지 않을 가능성
  2) 혹은 이 페이지가 날짜 선택 폼(POST)을 먼저 거쳐야 세션에 날짜가
     기록되는 구조일 가능성 (EtcExchange.jsp 페이지에서 실제 브라우저
     네트워크 탭을 열고 날짜를 바꿔가며 요청 헤더/쿠키를 비교해봐야 함)

아래 collect_range()를 대량 실행하기 전에, requests.Session()으로
쿠키를 유지한 상태에서 날짜별로 실제 값이 달라지는지 반드시
샘플 3~5일치로 먼저 검증할 것. verify_date_sensitivity()가 그 검증용 함수.
"""

from __future__ import annotations

import time
from datetime import date, timedelta
from pathlib import Path

import requests

BASE_URL = "http://www.smbs.biz/Exchange/EtcExchange_xml.jsp"
REFERER = "http://www.smbs.biz/Exchange/EtcExchange.jsp"
HEADERS = {
    "Accept": "text/plain, */*",
    "User-Agent": "Mozilla/5.0",
    "Referer": REFERER,
    "X-Requested-By": "FusionCharts",
    "X-Requested-With": "XMLHttpRequest",
}


def daterange(start_date: date, end_date: date):
    current = start_date
    while current <= end_date:
        # 주말 스킵 (FX 데이터는 평일 시장 운영이므로)
        if current.weekday() < 5:
            yield current
        current += timedelta(days=1)


def fetch_eurusd_xml(session: requests.Session, target_date: date) -> str:
    date_str = target_date.strftime("%Y_%m_%d")
    arr_value = f"EUR/USD_{date_str}"
    resp = session.get(
        BASE_URL,
        params={"arr_value": arr_value},
        headers=HEADERS,
        timeout=20,
    )
    resp.raise_for_status()
    resp.encoding = "euc-kr"
    return resp.text


def verify_date_sensitivity(sample_dates: list[date]) -> bool:
    """서로 다른 날짜 요청이 실제로 다른 데이터를 반환하는지 검증.
    False가 나오면 수집 로직을 세션/폼 기반으로 다시 설계해야 함.
    """
    session = requests.Session()
    # 먼저 메인 페이지를 한 번 방문해서 세션 쿠키를 확보 (있을 수 있는
    # 서버측 세션 상태를 초기화하기 위함)
    session.get(REFERER, headers=HEADERS, timeout=20)

    responses = {}
    for d in sample_dates:
        responses[d] = fetch_eurusd_xml(session, d)
        time.sleep(0.5)

    unique_responses = len(set(responses.values()))
    print(f"요청한 날짜 수: {len(sample_dates)}, 서로 다른 응답 수: {unique_responses}")
    if unique_responses < len(sample_dates):
        print("경고: 일부 날짜가 동일한 응답을 반환함 -> 세션/캐시 이슈 의심")
        return False
    return True


def collect_range(start_date: date, end_date: date, output_dir: str = "raw_xml") -> None:
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    session = requests.Session()
    session.get(REFERER, headers=HEADERS, timeout=20)

    for d in daterange(start_date, end_date):
        try:
            xml_text = fetch_eurusd_xml(session, d)
            file_path = output_path / f"eurusd_{d.strftime('%Y_%m_%d')}.xml"
            file_path.write_text(xml_text, encoding="utf-8")
            print(f"saved: {file_path}")
        except Exception as e:
            print(f"failed: {d} / {e}")
        time.sleep(0.5)  # 서버 부하 방지


if __name__ == "__main__":
    # 1단계: 대량 수집 전 날짜 민감도 먼저 검증
    sample = [date(2026, 7, 1), date(2026, 7, 2), date(2026, 7, 3)]
    ok = verify_date_sensitivity(sample)

    if ok:
        collect_range(date(2026, 7, 1), date(2026, 7, 8))
    else:
        print(
            "날짜별로 다른 데이터가 오지 않습니다. "
            "브라우저 개발자도구 Network 탭에서 실제 요청을 다시 캡처해서 "
            "쿠키/폼 파라미터를 비교해주세요."
        )
