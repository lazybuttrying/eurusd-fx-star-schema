"""
KITA(한국무역협회) 환율종합 페이지(rltmEhgt.do) 수집 스크립트.

*** 실행 전 배경 (2026-08-20, Claude가 미리 확인한 내용) ***

1) Claude의 bash_tool 샌드박스에서 사용자가 캡처한 curl을 그대로 재현했더니
   차단됐다 (프록시 응답: x-deny-reason: host_not_allowed, "Host not in
   allowlist: www.kita.net"). Claude 쪽 네트워크 아웃바운드 허용 목록에
   kita.net이 없어서다 - 이 스크립트는 collector.py와 마찬가지로
   로컬(사용자 PC)에서 실행해야 한다.

2) 대신 web_fetch(GET 전용, 쿠키/커스텀 헤더/POST 불가)로는 같은 URL에
   접속 자체는 됐다. 그런데 sDate=2026.08.04&noteTimes=617을 쿼리스트링
   으로 붙여도 응답은 항상 오늘(그 시점 기준 2026-08-19, 458회차) 데이터만
   돌아왔다 - 파라미터 없이 요청했을 때와 완전히 동일한 응답.
   smbs.biz 때 겪었던 "날짜를 바꿔도 응답이 안 바뀌는" 문제와 정확히
   같은 시그니처다 (README "알려진 이슈" 참고).

   다만 원인은 셋 중 뭔지 못 좁혔다:
     a) 이 엔드포인트가 GET을 무시하고 진짜 POST만 받아들이거나
     b) noteTimes=617이 애초에 2026.08.04와 매치되지 않는 값이거나
     c) smbs.biz처럼 세션에 날짜를 먼저 기록해야 하는 폼 기반 구조거나
   Claude는 kita.net에 POST를 못 던져봐서 이 중 뭐가 맞는지 검증 못했다.
   -> 아래 run()이 method="POST"로 verify_date_sensitivity를 먼저 돌리도록
      해뒀다. 이게 그대로 안 되면 b) 또는 c)를 의심할 것.

3) 페이지에 "458회차"부터 "001회차"까지 회차 선택 목록이 있다. noteTimes는
   날짜가 아니라 이 "고시 회차" 번호로 보인다. 각 회차 링크를 브라우저
   개발자도구 Network/Elements 탭으로 까보면 (아마 onclick에 JS 함수 호출로)
   그 회차가 실제로 어떤 sDate/noteTimes 조합을 쓰는지 바로 보일 가능성이
   높다 - noteTimes 의미를 알아내는 가장 빠른 길.

4) 캡처된 쿠키(PCID/INGRESSCOOKIE/JSESSIONID_KITA/WMONID/wcCookie)는 세션
   종속값이라 곧 만료되므로 하드코딩하지 않았다. collector.py와 동일하게
   requests.Session()이 먼저 GET으로 페이지를 방문해 쿠키를 스스로 받는다.

5) 응답은 XML이 아니라 완성된 HTML 페이지로 보인다 - 28개 통화 x 8컬럼
   (통화명/매매기준율/전일대비/등락율/현찰살때/현찰팔때/송금보낼때/송금받을때)
   표가 들어있다. kita_parser.py가 이 표를 파싱한다 (pandas.read_html 사용,
   lxml 필요 -> requirements.txt에 `lxml` 추가할 것).

6) smbs.biz(EUR/USD 하나, 30분 간격 bid/offer)와는 성격이 다른 소스다.
   이건 국민은행이 하루 1회 고시하는 28개 통화 매매기준율(daily reference
   rate)이라 fact_fx_quote_30m(30분 그레인)에 억지로 합치지 말고 별도
   fact 테이블(예: fact_fx_daily_reference)로 설계할 것. Kimchi premium
   리서치 관점에서는 USD/KRW, EUR/KRW 공식 기준환율을 바로 주는 소스라
   오히려 smbs.biz보다 더 핵심적일 수 있다.

산출물: raw_kita/kita_YYYY_MM_DD.html
"""

from __future__ import annotations

import time
from datetime import date, timedelta
from pathlib import Path

import requests

BASE_URL = "https://www.kita.net/cmmrcInfo/ehgtGnrlzInfo/rltmEhgt.do"
HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ko-KR,ko;q=0.9",
    "Content-Type": "application/x-www-form-urlencoded",
    "Origin": "https://www.kita.net",
    "Referer": BASE_URL,
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
        "(KHTML, like Gecko) Version/18.6 Safari/605.1.15"
    ),
}


def daterange(start_date: date, end_date: date):
    current = start_date
    while current <= end_date:
        if current.weekday() < 5:  # 주말 스킵 (FX 데이터는 평일 시장 운영이므로)
            yield current
        current += timedelta(days=1)


def fetch_kita_html(
    session: requests.Session,
    target_date: date,
    note_times: int,
    method: str = "POST",
) -> str:
    """method="GET"/"POST"를 바꿔가며 실제로 어느 쪽이 날짜에 반응하는지 비교할 것."""
    payload = {"sDate": target_date.strftime("%Y.%m.%d"), "noteTimes": str(note_times)}
    if method.upper() == "POST":
        resp = session.post(BASE_URL, data=payload, headers=HEADERS, timeout=20)
    else:
        resp = session.get(BASE_URL, params=payload, headers=HEADERS, timeout=20)
    resp.raise_for_status()
    resp.encoding = (
        resp.apparent_encoding or "utf-8"
    )  # 인코딩 미확인 - 깨지면 'euc-kr'/'utf-8' 직접 지정
    return resp.text


def verify_date_sensitivity(
    sample_dates: list[date],
    note_times: int = 617,
    method: str = "POST",
) -> bool:
    """smbs.biz 때와 같은 문제(날짜를 바꿔도 응답이 동일)가 있는지 먼저 확인.
    Claude는 method="GET"으로 이 문제를 이미 직접 재현했다 - 여기서는
    method="POST"(사용자가 캡처한 실제 요청 방식)로 먼저 돌려서 POST가
    실제로 다른 응답을 주는지부터 확인한다. False가 나오면 대량 수집
    전에 noteTimes 값이나 세션 처리 방식을 다시 캡처해서 맞출 것.
    """
    session = requests.Session()
    session.get(BASE_URL, headers=HEADERS, timeout=20)  # 세션 쿠키 확보

    responses = {}
    for d in sample_dates:
        responses[d] = fetch_kita_html(session, d, note_times, method=method)
        time.sleep(0.5)

    unique_responses = len(set(responses.values()))
    print(f"[{method}] 요청한 날짜 수: {len(sample_dates)}, 서로 다른 응답 수: {unique_responses}")
    if unique_responses < len(sample_dates):
        print(
            "경고: 일부/전부 날짜가 동일한 응답을 반환함 -> noteTimes 값 또는 세션/폼 처리 재검토 필요"
        )
        return False
    return True


def collect_range(
    start_date: date,
    end_date: date,
    output_dir: str = "raw_kita",
    note_times: int = 617,
    method: str = "POST",
) -> None:
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    session = requests.Session()
    session.get(BASE_URL, headers=HEADERS, timeout=20)

    for d in daterange(start_date, end_date):
        try:
            html = fetch_kita_html(session, d, note_times, method=method)
            file_path = output_path / f"kita_{d.strftime('%Y_%m_%d')}.html"
            file_path.write_text(html, encoding="utf-8")
            print(f"saved: {file_path}")
        except Exception as e:
            print(f"failed: {d} / {e}")
        time.sleep(0.5)  # 서버 부하 방지


def run() -> None:
    # 1단계: 대량 수집 전 날짜 민감도 먼저 검증 (collector.py와 동일한 순서).
    # 사용자가 캡처한 그대로인 POST + noteTimes=617부터 시험한다.
    sample = [date(2026, 8, 3), date(2026, 8, 4), date(2026, 8, 5)]

    ok = verify_date_sensitivity(sample, method="POST")
    if ok:
        collect_range(date(2026, 8, 3), date(2026, 8, 5), method="POST")
        return

    print(
        "POST로도 날짜에 반응하지 않으면 noteTimes=617 값 자체가 틀렸을 가능성이 "
        "큽니다. 페이지의 회차 목록(458회차~001회차) 링크를 개발자도구로 열어서 "
        "실제 sDate/noteTimes 조합을 다시 캡처해주세요."
    )


if __name__ == "__main__":
    run()
