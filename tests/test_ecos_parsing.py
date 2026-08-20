"""
ECOS 수집기 검증 (네트워크·API키 불필요).

ecos.bok.or.kr이 작업 환경에서 차단되어 실제 응답을 못 받아봤으므로, 커뮤니티
자료 기준의 응답 스키마를 모킹해서 다음을 확인한다:
  - 통화코드 -> item_code 자동 매칭 (호주달러/미국달러 오매칭 방어 포함)
  - 응답 컬럼명이 달라도(DATE/VALUE) 파싱되는지
  - 저장한 CSV를 ingest_batch가 수정 없이 그대로 먹는지  <- 이게 핵심

주의: HTTP 계약 자체(URL 패턴, 실제 응답 키)는 여기서 검증되지 않는다.
실제로 한 번 돌린 뒤 --dump-raw로 남긴 JSON과 이 모킹 데이터가 다르면
ITEM_*_CANDIDATES / TIME_COL_CANDIDATES 등에 실제 이름을 추가할 것.
"""

import tempfile
from datetime import date
from pathlib import Path

import pandas as pd

import _ctx  # noqa: F401
import ecos_collector as ec
import ingest_batch as ib

ITEMS_RESPONSE = {
    "StatisticItemList": {
        "row": [
            {"STAT_CODE": "731Y001", "ITEM_CODE": "0000001", "ITEM_NAME": "원/미국달러(매매기준율)"},
            {"STAT_CODE": "731Y001", "ITEM_CODE": "0000002", "ITEM_NAME": "원/일본엔(100엔)"},
            {"STAT_CODE": "731Y001", "ITEM_CODE": "0000003", "ITEM_NAME": "원/유로"},
            {"STAT_CODE": "731Y001", "ITEM_CODE": "0000012", "ITEM_NAME": "원/호주달러"},
        ]
    }
}

SERIES_RESPONSE = {
    "StatisticSearch": {
        "row": [
            {"ITEM_CODE1": "0000001", "TIME": "20260818", "DATA_VALUE": "1387.1"},
            {"ITEM_CODE1": "0000001", "TIME": "20260819", "DATA_VALUE": "1391.6"},
            {"ITEM_CODE1": "0000001", "TIME": "20260820", "DATA_VALUE": "1385.0"},
        ]
    }
}


def _install_fake_api() -> None:
    """_get을 갈아끼워서 네트워크와 API 키 없이 돌린다."""
    ec._get = lambda service, *parts: (
        ITEMS_RESPONSE if service == "StatisticItemList" else SERIES_RESPONSE
    )


def test_resolve_item_code() -> None:
    items = ec.discover_items("731Y001")
    for cur, want in [("USD", "0000001"), ("EUR", "0000003"), ("JPY", "0000002"), ("AUD", "0000012")]:
        code, name = ec.resolve_item_code(items, cur)
        assert code == want, (cur, code, want)
        print(f"  OK  {cur} -> {code} ('{name}')")


def test_unknown_currency_lists_items() -> None:
    items = ec.discover_items("731Y001")
    try:
        ec.resolve_item_code(items, "SEK")
    except RuntimeError as e:
        assert "항목들" in str(e)
        print("  OK  없는 통화는 항목 목록을 보여주며 실패")
    else:
        raise AssertionError("예외가 발생하지 않음")


def test_alternate_response_columns() -> None:
    alt = pd.DataFrame([{"DATE": "20260818", "VALUE": "1387.1"}])
    out = ec.parse_ecos_json(alt)
    assert out["일자"].tolist() == ["2026.08.18"], out["일자"].tolist()
    assert out["매매기준율"].tolist() == [1387.1]
    print("  OK  DATE/VALUE 컬럼명도 파싱")


def test_missing_columns_reports_actual() -> None:
    try:
        ec.parse_ecos_json(pd.DataFrame([{"FOO": 1, "BAR": 2}]))
    except RuntimeError as e:
        assert "실제 컬럼" in str(e) and "FOO" in str(e)
        print("  OK  예상 밖 컬럼이면 실제 컬럼 목록을 보여줌")
    else:
        raise AssertionError("예외가 발생하지 않음")


def test_roundtrip_into_ingest_batch(tmp: Path) -> None:
    """ECOS CSV -> ingest_batch -> fact_fx_daily_reference 행까지 이어지는지."""
    items = ec.discover_items("731Y001")
    csv_path = ec.collect_currency(
        "USD", items, date(2026, 8, 18), date(2026, 8, 20), "731Y001", tmp, dump_raw=True
    )

    raw = ib._read_any(csv_path)
    assert ib._detect_format(list(raw.columns)) == "std_daily"
    fact = ib.build_fact_from_std_daily(ib.load_std_daily(raw, csv_path))

    assert fact["pair_key"].tolist() == ["USDKRW"] * 3
    assert fact["date_key"].tolist() == [20260818, 20260819, 20260820]
    assert abs(fact["base_rate"].iloc[1] - 1391.6) < 1e-9
    assert fact["quality_flag"].tolist() == ["OK"] * 3
    assert (tmp / "USD_ecos_raw.json").exists(), "--dump-raw JSON이 저장되지 않음"
    print("  OK  ECOS CSV -> ingest_batch -> fact 행 3건")


def run() -> None:
    _install_fake_api()
    tmp = Path(tempfile.mkdtemp())
    test_resolve_item_code()
    test_unknown_currency_lists_items()
    test_alternate_response_columns()
    test_missing_columns_reports_actual()
    test_roundtrip_into_ingest_batch(tmp)


if __name__ == "__main__":
    run()
    print("PASS")
