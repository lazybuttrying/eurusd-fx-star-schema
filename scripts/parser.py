"""
smbs.biz EtcExchange_xml.jsp 응답 파서

실제 응답 구조 (2026-07-02 실측):
- <categories><category label='08:00' />...  -> 30분 단위 시간 라벨, 하루 22개 슬롯 (08:00~18:30)
- <dataset seriesName='Bid Best'><set value='1.1377' />...
- <dataset seriesName='Offer Best'><set value='1.1380' />...
- 인코딩은 EUC-KR (한글 caption 포함)

주의: 08:00~18:30 22개 슬롯만 존재 -> 새벽/야간 시간대(런던/NY 오버랩 일부)는
이 소스에 없음. dim_time_30m에 전체 48슬롯을 다 만들되, 이 소스로는
08:00~18:30 슬롯만 채워진다는 걸 감안해야 함 (fact 테이블이 부분 커버리지).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from xml.etree import ElementTree as ET


@dataclass
class RawQuote:
    trade_date: date
    time_label: str
    bid_best: float | None
    offer_best: float | None


def parse_xml_text(xml_text: str, trade_date: date) -> list[RawQuote]:
    """단일 날짜 XML 텍스트 -> RawQuote 리스트.

    Bid/Offer 개수가 category 개수와 안 맞는 경우(결측/장애)를 대비해
    인덱스 기준으로 안전하게 매칭하고, 모자란 부분은 None으로 채운다.
    """
    root = ET.fromstring(xml_text)

    labels = [c.attrib.get("label") for c in root.find("categories").findall("category")]

    def extract_series(name: str) -> list[float | None]:
        for ds in root.findall("dataset"):
            if ds.attrib.get("seriesName", "").strip().lower() == name.lower():
                values = []
                for s in ds.findall("set"):
                    v = s.attrib.get("value")
                    values.append(float(v) if v not in (None, "") else None)
                return values
        return []

    bids = extract_series("Bid Best")
    offers = extract_series("Offer Best")

    n = len(labels)
    bids = (bids + [None] * n)[:n]
    offers = (offers + [None] * n)[:n]

    return [
        RawQuote(trade_date=trade_date, time_label=lbl, bid_best=b, offer_best=o)
        for lbl, b, o in zip(labels, bids, offers, strict=True)
    ]


def parse_xml_file(path: str | Path, trade_date: date) -> list[RawQuote]:
    text = Path(path).read_text(encoding="euc-kr", errors="replace")
    return parse_xml_text(text, trade_date)


if __name__ == "__main__":
    rows = parse_xml_file(
        "/home/claude/fx_pipeline/raw_xml/eurusd_2026_07_02.xml",
        date(2026, 7, 2),
    )
    for r in rows[:5]:
        print(r)
    print(f"... 총 {len(rows)}개 슬롯 파싱됨")
