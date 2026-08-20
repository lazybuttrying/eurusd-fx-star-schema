"""모든 테스트를 한 번에 돌린다: python3 tests/run_all.py"""

import traceback

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import _ctx  # noqa: F401
import test_column_matching
import test_ecos_parsing
import test_sql_load

SUITES = [
    ("컬럼명 변형 대응", test_column_matching),
    ("ECOS 파싱/연결", test_ecos_parsing),
    ("DuckDB 적재", test_sql_load),
]


def main() -> int:
    failed = []
    for name, mod in SUITES:
        print(f"\n=== {name} ({mod.__name__}) ===")
        try:
            mod.run()
        except Exception:
            failed.append(name)
            traceback.print_exc()

    print("\n" + "=" * 50)
    if failed:
        print(f"FAIL: {', '.join(failed)}")
        return 1
    print(f"PASS: {len(SUITES)}개 스위트 전부 통과")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
