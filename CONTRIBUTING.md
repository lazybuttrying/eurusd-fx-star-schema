# 컨벤션

이 저장소에 기여하거나 스크립트를 확장할 때 지키는 규칙.

## 1. 디렉토리 규칙

```
fact/<table_name>/year=YYYY/month=MM/*.parquet   # fact 테이블, 항상 year/month partition
dim/<table_name>.parquet                          # dim 테이블, partition 없이 단일 파일
mart/<table_name>.parquet                          # 분석용 파생 테이블, 단일 파일
raw_xml/                                            # smbs.biz XML 원본 (git 추적 안 함)
scripts/                                            # 파이프라인 코드 (수집/파싱/ETL/분석)
```

- 새 데이터 소스가 생기면 `raw_xml/` 옆에 `raw_<source>/` 형태로 원본 보관 디렉토리를 새로 만든다.
  기존 `raw_xml/`을 다른 포맷과 섞어 쓰지 않는다.
- fact/dim/mart 외의 새로운 계층(예: staging)이 필요하면 최상위에 같은 레벨로 추가하고,
  이 문서에 규칙을 追加한다.
- 스크립트가 늘어나면 `scripts/` 밑에 하위 폴더(`scripts/collectors/`, `scripts/marts/`)로
  나누되, 파일 수가 5개를 넘기기 전까지는 평평하게 유지한다.

## 2. 파일명 규칙

| 대상 | 규칙 | 예시 |
|---|---|---|
| XML 원본 | `eurusd_YYYY_MM_DD.xml` | `eurusd_2026_07_02.xml` |
| fact parquet | Hive 스타일 partition, 파일명은 엔진이 생성하는 값 그대로 둠 | `fact/fact_fx_quote_30m/year=2026/month=7/*.parquet` |
| dim/mart parquet | `<table_name>.parquet`, 테이블명과 파일명 동일 | `dim_date.parquet` |
| 스크립트 | 역할이 드러나는 동사/명사, snake_case, 접두어로 성격 구분 | `parser.py`, `etl.py`, `ingest_batch.py`, `analysis.py` |
| 테스트 | `test_<대상모듈>.py`, 대상과 1:1 대응 | `test_parser.py` |

- 날짜가 들어가는 파일명은 항상 `YYYY_MM_DD` (구분자 `_`) 로 통일한다. `YYYYMMDD`나 `YYYY-MM-DD`를
  섞지 않는다 (파서의 정규식이 이 형식에 의존함 - `etl.py`의 `FILENAME_RE` 참고).
- 테이블명은 스키마 문서(`README.md`)에 정의된 이름을 그대로 파일명에 사용한다. 축약하지 않는다.

## 3. 코드 스타일 (Python)

- 커밋 전 훅: **prek** (`.pre-commit-config.yaml`, pre-commit 설정 포맷과 100% 호환).
  Rust로 만들어진 단일 바이너리라 Python 런타임 없이 바로 씀. 설치:
  ```bash
  # macOS
  brew install prek
  # 또는 cargo가 있으면
  cargo install --locked prek

  cd /path/to/repo
  prek install          # git hook 등록
  prek run --all-files   # 전체 파일에 한 번 수동 실행
  ```
  훅 내용: `trailing-whitespace`, `end-of-file-fixer`, `check-yaml`, `check-toml`,
  `check-added-large-files`(대용량 데이터 파일 실수 커밋 방지), `mixed-line-ending`,
  ruff(lint, `--fix`), black(포맷). ruff-format은 일부러 안 씀 - black과 포매팅 스타일이
  미묘하게 달라 서로 계속 고치는 걸 막기 위함 (`.pre-commit-config.yaml` 주석 참고).
- 포매터: **black** (`line-length = 100`), 린터: **ruff**. 설정은 `pyproject.toml`.
  `prek install` 해두면 커밋할 때 자동 실행되고, 수동으로 돌리고 싶으면:
  ```bash
  black scripts/
  ruff check --fix scripts/
  ```
- **타입 힌트 필수**: 모든 함수 시그니처에 인자/반환 타입을 명시한다.
  `from __future__ import annotations`를 파일 최상단에 두고 `str | None` 같은 최신 문법을 쓴다.
- **데이터 구조는 dataclass**: 파싱된 원천 레코드처럼 단순 값 객체는 `@dataclass`로 정의한다
  (`parser.py`의 `RawQuote` 참고). dict를 그대로 돌려주지 않는다.
- **컬럼 리스트는 명시적으로 선언**: DataFrame을 반환하기 전에 최종 컬럼 순서를
  `cols = [...]` 형태로 한 번에 정의하고 `return df[cols]`로 마무리한다 (etl.py 패턴).
- **경로는 `pathlib.Path`만 사용**, 문자열 경로 조합(`+`, `os.path.join`) 금지.
- **네이밍**:
  - 함수: `동사_명사` (`build_fact_table`, `parse_xml_file`)
  - 상수: `UPPER_SNAKE_CASE`, 모듈 상단에 모아둠 (`BASE_URL`, `HEADERS`)
  - 임시 DataFrame 변수는 `df`, 원천 레코드는 `raw_df`/`records`처럼 성격이 드러나게 구분
- **주석/설명 언어**: 코드 주석과 docstring은 한국어로 작성한다 (이 저장소 관례).
  단, 예외 메시지·로그 문자열은 grep하기 쉽도록 영어 키워드(예: 함수명, 컬럼명)를 그대로 포함시킨다.
- **모듈 docstring 필수**: 각 스크립트 최상단에 이 파일이 무엇을 하는지,
  입력/출력 경로, 실행 전제 조건(예: 세션 이슈, 데이터 커버리지 한계)을 적는다.
  실제 실행해서 확인한 이슈는 반드시 여기 남긴다 (`collector.py` 상단 주석 참고) - 나중에
  같은 삽질을 반복하지 않기 위함.
- **부수효과가 있는 함수는 `run()`으로 통일**: 파일을 쓰거나 네트워크 호출하는 진입점은
  `run()`이라는 이름의 함수로 감싸고, `if __name__ == "__main__": run()`으로 호출한다.
  순수 변환 로직(`build_*`, `parse_*`)과 분리해서 테스트하기 쉽게 유지한다.
- **에러는 조용히 삼키지 않는다**: 배치 처리 중 일부 파일이 실패해도 전체가 죽지 않게
  `try/except`로 개별 처리하되, 반드시 `print`나 로그로 무엇이 왜 실패했는지 남긴다
  (`ingest_batch.py`의 파일별 로드 실패 처리 패턴 참고).

## 4. SQL 스키마 (DuckDB 영구 DB)

`fact/`, `dim/`은 parquet 파일이라 PK/FK/CHECK 같은 제약이 전혀 강제되지 않는다.
실제 제약조건이 걸린 SQL 스키마가 필요하면 `sql/schema.sql` + `scripts/sql_setup.py`를 쓴다.

```bash
python3 scripts/sql_setup.py           # db/fx_pipeline.duckdb에 증분 적재
python3 scripts/sql_setup.py --fresh   # DB 파일 삭제 후 처음부터 재생성
```

### 설치해야 하는 것

- `duckdb>=1.0` — 1.0 미만은 PK/FK/CHECK를 파싱만 하고 강제하지 않는 버전이 있었으므로
  반드시 1.0 이상 사용 (`python3 -c "import duckdb; print(duckdb.__version__)"`로 확인).
- `pytz` — `requirements.txt`에는 있지만 누락하기 쉬움. duckdb가 parquet의
  `TIMESTAMP` 컬럼을 파이썬으로 fetch할 때 내부적으로 요구한다. 안 깔려 있으면
  `read_parquet()` 자체가 아니라 **fetch 시점에** `InvalidInputException`이 나서
  원인 파악이 헷갈리기 쉽다 (스키마/쿼리 문제처럼 보이지만 사실 의존성 문제).

### fact 테이블은 두 개 (그레인이 다름)

| 테이블 | 그레인 | 소스 | 쓰는 dim |
|---|---|---|---|
| `fact_fx_quote_30m` | 30분 호가 | EtcExchange.jsp 계열 (EUR/USD bid/offer) | date, time_30m, currency_pair |
| `fact_fx_daily_reference` | 하루 1건 고시 | StdExRate.jsp / ECOS 계열 (통화별 매매기준율) | date, currency_pair |

`sql_setup.py`의 `FACT_SPECS`에 둘 다 등록되어 있고, parquet이 아직 없는 쪽은
조용히 건너뛴다. fact를 추가할 때는 `FACT_SPECS`에 `{table, rejects, glob, columns}`
한 줄만 넣으면 배치→행단위 격리 로직을 그대로 물려받는다. `columns`는 그 fact를
만드는 함수의 반환 컬럼과 이름이 하나라도 어긋나면 `BinderException`이 난다.

### 제약조건 설계

- **PK**: `fact_fx_quote_30m.quote_id`, `fact_fx_daily_reference.reference_id`,
  각 dim의 자연키(`date_key`, `time_key`, `pair_key`, `session_key`)
- **FK**: fact의 `date_key`/`time_key`/`pair_key`가 각 dim을 참조 → dim을 fact보다 먼저 적재해야 함
- **UNIQUE**: `(pair_key, date_key, time_key)` / 일별 fact는 `(pair_key, date_key)` — 중복 적재 방지
- **CHECK**: `offer_best >= bid_best` (스프레드 음수 불가), `base_rate > 0`,
  `cash_buy >= cash_sell` (국내 은행 고시 관행), `quality_flag IN (...)` 등

### 적재 순서: fact를 먼저 비우고 dim을 채운다

`load_dims()`는 dim을 idempotent하게 다시 채우려고 `DELETE FROM dim_*`을 하는데,
fact에 행이 남아 있으면 DuckDB가 **FK 위반으로 그 DELETE를 거부한다**
(`key "pair_key: EURKRW" is still referenced by a foreign key`). `--fresh`로 DB를
새로 만들 때는 안 걸리고, 기존 DB에 두 번째로 실행할 때만 터지는 종류의 버그다.
그래서 `run()`은 `clear_facts()` → `load_dims()` → `load_fact()` 순서로 돈다.
이번에 적재를 건너뛸 fact도 `clear_facts()`에서 무조건 비운다 — 안 그러면 그 남은
행이 다시 dim DELETE를 막는다.

### 예외 처리 방식

DuckDB는 제약조건 위반 시 그 **트랜잭션 전체**를 실패시킨다 - 배치 INSERT 중 단 1개 행만
위반해도 나머지 정상 행까지 전부 롤백된다. 그래서 `sql_setup.py`는:

1. 먼저 전체 배치 INSERT를 한 번 시도한다 (위반이 없으면 이게 제일 빠름).
2. `duckdb.ConstraintException`이 나면, 행 단위로 재시도해서 위반 행만
   `fact_fx_quote_30m_rejects` 테이블로 격리하고 정상 행은 살린다.
3. 격리된 행은 버리지 않고 `reject_reason` 컬럼에 예외 메시지를 그대로 남긴다 -
   나중에 `SELECT * FROM fact_fx_quote_30m_rejects`로 원인별 집계 가능.

새로운 제약조건을 추가할 때는 `duckdb.ConstraintException` 하나로 다 잡히는지
직접 위반 케이스를 만들어서 확인할 것 (예: `INSERT ... VALUES (...)`로 일부러 위반시켜보기).
`BinderException`(컬럼명 오타), `ConversionException`(타입 불일치)은 별개 예외라서
`ConstraintException`만 잡으면 조용히 새는 경우가 생길 수 있다 - 필요하면
`except duckdb.Error`로 넓게 잡고 `type(e).__name__`을 reject_reason에 같이 남긴다
(`sql_setup.py`의 `_insert_fact_row_by_row` 참고).

## 5. 테스트

테스트 프레임워크 의존성 없이 그냥 실행하면 된다. 전부 합성 데이터라 네트워크가
필요 없다 (수집 대상 사이트들이 막혀 있어도 돌아간다).

```bash
python3 tests/run_all.py          # 전체
python3 tests/test_sql_load.py    # 하나만
```

| 파일 | 확인하는 것 |
|---|---|
| `test_column_matching.py` | 다운로드 파일 컬럼명 변형(`매매기준율(원)`, 영문 헤더 등)과 날짜 표기 변형을 견디는지 |
| `test_ecos_parsing.py` | ECOS 응답 모킹 → 통화 자동 매칭 → CSV → `ingest_batch` 연결까지 |
| `test_sql_load.py` | DuckDB 적재, CHECK 위반 격리, 재실행 멱등성, 두 fact 공존 |

### 미검증 코드를 다룰 때

수집 대상 사이트(smbs.biz, kita.net, ecos.bok.or.kr)가 이 작업 환경에서 차단되어
있어서 **실제 응답으로 검증하지 못한 코드가 섞여 있다**. 그런 코드는:

- 파일 상단 docstring에 무엇을 검증 못 했는지 명시한다.
- 추측한 값(컬럼명, 통계표 코드, 항목 코드)을 하드코딩하지 말고 **런타임에 찾거나
  후보군에서 매칭**한다. 못 찾으면 실제 값 목록을 그대로 에러 메시지에 담는다 —
  사용자가 코드를 고쳐서 다시 돌리는 왕복을 줄이는 게 목적이다.
- 원본 응답을 파일로 남기는 옵션을 둔다 (`ecos_collector.py --dump-raw`).
  그 파일 하나면 파서를 확정할 수 있다.

## 6. 데이터 품질 규칙

- 모든 fact row는 `quality_flag` 컬럼을 가진다 (`OK` / `MISSING` 등). 결측을 조용히 버리지 않고
  플래그를 남긴 채로 적재한다.
- 같은 `(pair_key, date_key, time_key)` 조합이 여러 소스에서 들어오면 마지막 값으로 덮어쓴다
  (`ingest_batch.py`의 `drop_duplicates(..., keep="last")` 참고) - 소스 간 우선순위가 생기면
  이 문서에 규칙을 명시한다.
- 커밋하지 않는 산출물(`fact/`, `dim/`, `mart/`, `raw_xml/*.xml`)은 스크립트 재실행으로
  항상 복원 가능해야 한다. 재실행으로 복원 안 되는 수작업 데이터가 생기면 별도로
  버전관리 대상에 포함시킨다.
