"""
KITA(한국무역협회) 환율종합 페이지(rltmEhgt.do) 응답 HTML 파서.

실제 응답 구조 (2026-08-20, Claude가 web_fetch로 확인 - 단, web_fetch는 마크다운으로
변환된 결과만 보여줘서 원본 raw HTML의 실제 태그/클래스명은 못 봤다. 아래 로직은
"화면에 보이는 표" 기준으로 작성했고, pandas.read_html이 헤더 텍스트로 표를 찾는
방식이라 태그/클래스명이 달라져도 어느 정도는 버틴다. kita_collector.py로 raw_kita/
에 실제 파일을 하나 받은 뒤 최초 1회 정상 작동하는지 반드시 확인할 것):

- 페이지 상단에 기준일자/회차 표시: "YYYY년MM월DD일" + "NNN회차"
- 본문에 28개 통화 x 8컬럼 표: 통화명 | 매매기준율 | 전일대비 | 등락율 |
  현찰 살 때 | 현찰 팔 때 | 송금 보낼 때 | 송금 받을 때
  (2026-08-19 458회차 기준 확인된 통화: USD JPY EUR CNY HKD GBP CHF CAD AUD
  NZD SEK DKK NOK SAR KWD BHD AED THB SGD IDR INR MYR PKR BDT PHP EGP MXN BND)
- 통화명 셀은 "USD 미국"처럼 [통화코드][공백][국가명] 형태 (링크 텍스트) - 3자리
  대문자 코드가 항상 앞에 온다는 가정으로 파싱한다.
- "전일대비" 컬럼은 ▼/▲ 기호 + 숫자 (부호 없음 - 기호로 방향을 읽어야 함),
  "등락율" 컬럼은 이미 부호가 붙은 순수 숫자 ("-1.80" 형태).
- 페이지 하단에 위젯 임베드용 축약 표(USD/EUR/CNY/JPY 4개만)가 별도로 2번 더
  나온다 - 본문 표가 아니므로 "통화명"/"매매기준율" 헤더가 있는 표만 채택해서
  걸러낸다.

주의: smbs.biz의 EUR/USD 30분 호가와 그레인이 다르다 (이건 하루 1회 고시).
fact_fx_quote_30m에 합치지 말고 별도 fact 테이블로 설계할 것 - README/
CONTRIBUTING.md의 스키마 문서에 새 fact 테이블 규칙을 추가한 뒤 진행할 것.

의존성: pandas.read_html은 lxml이 필요하다 (`pip install lxml`,
requirements.txt에도 추가할 것 - 이 저장소엔 아직 없음).
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd

REQUIRED_HEADERS = ["통화명", "매매기준율"]


@dataclass
class KitaRateRow:
    as_of_date: date
    round_no: int
    currency_code: str
    currency_name: str
    base_rate: float | None
    change: float | None  # 전일대비 (▼/▲ 기호로 부호 복원)
    change_pct: float | None  # 등락율
    cash_buy: float | None  # 현찰 살 때
    cash_sell: float | None  # 현찰 팔 때
    wire_send: float | None  # 송금 보낼 때
    wire_receive: float | None  # 송금 받을 때


def _parse_as_of(html_text: str) -> tuple[date, int]:
    date_m = re.search(r"(\d{4})년\s*(\d{2})월\s*(\d{2})일", html_text)
    round_m = re.search(r"(\d+)\s*회차", html_text)
    if not date_m or not round_m:
        raise ValueError(
            "기준일자/회차 패턴을 못 찾음 - 페이지 구조가 바뀌었거나 raw HTML이 아닐 수 있음"
        )
    y, mo, d = map(int, date_m.groups())
    return date(y, mo, d), int(round_m.group(1))


def _signed_change(cell: str) -> float | None:
    """'▼  25.50' / '▲ 1.20' / '-' 형태에서 부호 있는 숫자를 뽑는다."""
    cell = str(cell).strip()
    if not cell or cell == "-":
        return None
    sign = -1.0 if "▼" in cell else 1.0
    num = re.sub(r"[^\d.]", "", cell)
    return sign * float(num) if num else None


def _to_float(cell: str) -> float | None:
    cell = str(cell).strip().replace(",", "")
    if not cell or cell == "-" or cell.lower() == "nan":
        return None
    try:
        return float(cell)
    except ValueError:
        return None


def _find_rate_table(html_text: str) -> pd.DataFrame:
    # pandas 2.1+에서 문자열을 바로 넘기면 파일 경로로 오인해 FileNotFoundError가 남 -
    # io.StringIO로 감싸야 리터럴 HTML로 인식한다.
    tables = pd.read_html(io.StringIO(html_text))
    for t in tables:
        cols = [str(c).strip() for c in t.columns]
        if all(h in cols for h in REQUIRED_HEADERS):
            return t
    raise ValueError(
        f"{REQUIRED_HEADERS} 헤더를 가진 표를 못 찾음 - 위젯용 축약 표만 있거나 "
        "페이지 구조가 바뀌었을 수 있음. raw HTML을 직접 열어서 확인할 것."
    )


def parse_kita_html(html_text: str) -> list[KitaRateRow]:
    as_of_date, round_no = _parse_as_of(html_text)
    table = _find_rate_table(html_text)

    rows = []
    for _, r in table.iterrows():
        name_cell = str(r["통화명"]).strip()
        code_m = re.match(r"([A-Z]{3})", name_cell)
        code = code_m.group(1) if code_m else name_cell[:3].upper()

        rows.append(
            KitaRateRow(
                as_of_date=as_of_date,
                round_no=round_no,
                currency_code=code,
                currency_name=name_cell,
                base_rate=_to_float(r.get("매매기준율")),
                change=_signed_change(r.get("전일대비")),
                change_pct=_to_float(r.get("등락율")),
                cash_buy=_to_float(r.get("현찰 살 때")),
                cash_sell=_to_float(r.get("현찰 팔 때")),
                wire_send=_to_float(r.get("송금 보낼 때")),
                wire_receive=_to_float(r.get("송금 받을 때")),
            )
        )
    return rows


if __name__ == "__main__":
    samples = sorted(Path("raw_kita").glob("*.html"))
    if not samples:
        print("raw_kita/*.html이 없습니다 - kita_collector.py를 먼저 실행해주세요.")
    else:
        text = samples[0].read_text(encoding="utf-8")
        parsed = parse_kita_html(text)
        print(f"{samples[0].name}: {len(parsed)}개 통화 파싱됨")
        for row in parsed[:5]:
            print(row)
