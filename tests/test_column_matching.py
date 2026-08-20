"""
StdExRate.jsp 다운로드 파일의 실제 컬럼명을 아직 확정 못 한 상태이므로,
그럴듯한 변형들을 전부 견디는지 확인한다.

실제 파일을 받아서 새 변형이 발견되면 VARIANTS에 한 줄 추가하고 다시 돌릴 것.
"""

import tempfile
from pathlib import Path

import pandas as pd

import _ctx  # noqa: F401
import ingest_batch as ib

VARIANTS = {
    "표준(추정치 그대로)": ["일자", "매매기준율", "현찰 살 때", "현찰 팔 때"],
    "공백 제거형": ["일자", "매매기준율", "현찰살때", "현찰팔때"],
    "단위 괄호 붙음": ["일자", "매매기준율(원)", "현찰살때(원)", "현찰팔때(원)"],
    "날짜 컬럼명 다름": ["날짜", "매매 기준율", "현찰 살 때", "현찰 팔 때"],
    "영문 헤더": ["date", "base rate", "cash buy", "cash sell"],
    "기준율만 있음": ["일자", "기준율", "현찰살때", "현찰팔때"],
}

DATE_FORMS = [
    ("2026.08.20", "2026-08-20"),
    ("2026-08-20", "2026-08-20"),
    ("2026/08/20", "2026-08-20"),
    ("20260820", "2026-08-20"),
    ("2026년 08월 20일", "2026-08-20"),
    ("2026-08-20 00:00:00", "2026-08-20"),
]


def test_column_variants(tmp: Path) -> None:
    for label, cols in VARIANTS.items():
        df = pd.DataFrame(
            [["2026.08.19", 1387.1, 1410.5, 1363.7], ["2026.08.20", 1391.6, 1415.1, 1368.1]],
            columns=cols,
        )
        src = tmp / "USD_test.csv"
        df.to_csv(src, index=False, encoding="utf-8")

        assert ib._detect_format(list(df.columns)) == "std_daily", label
        out = ib.load_std_daily(ib._read_any(src), src)
        assert out["base_rate"].tolist() == [1387.1, 1391.6], label
        assert out["cash_buy"].tolist() == [1410.5, 1415.1], label
        assert out["pair_code"].tolist() == ["USD", "USD"], label
        print(f"  OK  {label}")


def test_ambiguous_column_prefers_plain(tmp: Path) -> None:
    """'전일대비 매매기준율'이 같이 있어도 '매매기준율'을 골라야 한다."""
    df = pd.DataFrame([["2026.08.19", -2.4, 1387.1]], columns=["일자", "전일대비 매매기준율", "매매기준율"])
    src = tmp / "USD_amb.csv"
    df.to_csv(src, index=False, encoding="utf-8")
    out = ib.load_std_daily(ib._read_any(src), src)
    assert out["base_rate"].tolist() == [1387.1], out["base_rate"].tolist()
    print("  OK  오매칭 방어")


def test_date_forms() -> None:
    for raw, want in DATE_FORMS:
        got = str(ib._parse_date(raw))
        assert got == want, (raw, got, want)
        print(f"  OK  날짜 {raw!r} -> {got}")


def test_unparseable_date_raises() -> None:
    try:
        ib._parse_date("작년 8월")
    except ValueError as e:
        assert "날짜로 해석할 수 없는" in str(e)
        print("  OK  해석 불가 날짜는 명시적으로 에러")
    else:
        raise AssertionError("예외가 발생하지 않음")


def run() -> None:
    tmp = Path(tempfile.mkdtemp())
    test_column_variants(tmp)
    test_ambiguous_column_prefers_plain(tmp)
    test_date_forms()
    test_unparseable_date_raises()


if __name__ == "__main__":
    run()
    print("PASS")
