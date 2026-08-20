# eurusd-fx-star-schema

EUR/USD 30분 BID/OFFER 호가(smbs.biz)를 Parquet 기반 Star Schema로 적재하는 파이프라인.
Kimchi premium 연구용 원천 데이터 준비 단계.

## 구조

```
fact/                       fact_fx_quote_30m (year/month partition)
dim/                        dim_date, dim_time_30m, dim_currency_pair, dim_fx_session
raw_xml/                    smbs.biz XML 원본 보관 (git 추적 안 함)
scripts/
  parser.py                 XML -> RawQuote 파싱
  etl.py                    raw_xml/*.xml 전체 -> Star Schema Parquet
  collector.py               smbs.biz 수집 스크립트 (로컬 실행용, 아래 "알려진 이슈" 참고)
  ingest_batch.py            엑셀다운로드/CSV 파일 일괄 적재 (권장 수집 경로)
  analysis.py                DuckDB 분석 쿼리 예시
```

## 설치

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

코드 스타일/디렉토리/파일명 규칙은 [CONTRIBUTING.md](./CONTRIBUTING.md) 참고.

## 사용법

### 1) 데이터 수집 (권장: 엑셀다운로드 경로)

`collector.py`의 GET 기반 자동 수집은 현재 막혀 있음 (아래 알려진 이슈 참고).
대신:

1. smbs.biz에서 원하는 평일 날짜 조회 -> `엑셀다운로드` 클릭
2. 다운로드한 파일들을 `raw_downloads/` 같은 폴더에 모으기
3. `ingest_batch.py`의 `UPLOAD_DIR`을 그 폴더로 지정 후 실행

```bash
python3 scripts/ingest_batch.py
```

컬럼명이 실제 다운로드 파일과 다르면 `ingest_batch.py`의 `COLUMN_MAP`을 맞춰야 함.

### 2) XML 원본이 있는 경우

```bash
# raw_xml/eurusd_YYYY_MM_DD.xml 형식으로 파일을 넣은 뒤
python3 scripts/etl.py
```

### 3) 분석

```bash
python3 scripts/analysis.py
```

또는 DuckDB로 직접:

```sql
SELECT * FROM read_parquet('fact/fact_fx_quote_30m/year=*/month=*/*.parquet');
```

### 4) 실제 제약조건이 걸린 SQL 스키마로 적재 (선택)

parquet만으로는 PK/FK/CHECK 같은 무결성 검증이 안 됨. 필요하면:

```bash
python3 scripts/sql_setup.py --fresh
```

`db/fx_pipeline.duckdb` 영구 DB에 `sql/schema.sql` 기준으로 적재하고, 제약조건 위반 행은
죽이지 않고 `<fact 테이블>_rejects`로 격리함. 적재 대상은 30분 그레인
`fact_fx_quote_30m`과 일별 그레인 `fact_fx_daily_reference` 두 개이며, parquet이 아직
없는 쪽은 건너뛴다. 자세한 설계는
[CONTRIBUTING.md](./CONTRIBUTING.md#4-sql-스키마-duckdb-영구-db) 참고.

### 5) 테스트

```bash
python3 tests/run_all.py
```

전부 합성 데이터라 네트워크 없이 돌아간다. 자세한 내용은
[CONTRIBUTING.md](./CONTRIBUTING.md#5-테스트) 참고.

## 알려진 이슈

- **날짜별 자동 수집(GET) 불가**: `EtcExchange_xml.jsp?arr_value=...`를 직접 GET 요청하면
  대부분 오류 페이지가 반환됨. 사이트는 `EtcExchange.jsp`의 `frm_SearchDate` 폼을 실제로
  제출해서 서버 세션에 날짜를 기록한 뒤에야 XML 엔드포인트가 해당 날짜 데이터를 반환하는
  구조로 추정됨. 세션/쿠키를 유지하는 클라이언트(`requests.Session()` 등)로 폼을 먼저
  제출하고 XML을 요청하는 흐름이 필요 - 브라우저 개발자도구 Network 탭에서 실제 폼 제출
  요청(메서드, 필드명, 쿠키)을 캡처해서 `collector.py`를 갱신해야 함.
- smbs.biz 소스는 하루 08:00~18:30 (30분 간격, 22개 슬롯)만 제공. 심야/새벽 시간대는
  이 소스로 채울 수 없음 - 필요 시 별도 데이터 소스 추가 필요.
- 주말은 시세가 없으므로 수집 대상에서 자동 제외.
- **수집 대상 사이트 접근 차단**: 작업 환경(Claude Code)의 이그레스 정책에서
  `www.smbs.biz`, `www.kita.net`, `ecos.bok.or.kr`이 모두 차단되어(CONNECT 403 /
  EGRESS_BLOCKED) **실제 응답으로 검증하지 못한 수집 코드가 있다**
  (`collector.py`, `kita_collector.py`, `ecos_collector.py`). 각 파일 docstring에
  무엇이 미검증인지 적어뒀다. 파싱·적재 쪽은 합성 데이터로 검증되어 있다
  (`tests/run_all.py`).

## 다음 단계

- [ ] `frm_SearchDate` 실제 요청 캡처 후 `collector.py` 자동 수집 복구
- [ ] ECOS 실제 응답 1회 확보 (`ECOS_API_KEY=... python3 scripts/ecos_collector.py --dump-raw`)
      후 `ecos_collector.py`의 응답 컬럼 후보군 확정
- [ ] StdExRate.jsp 엑셀 1건 확보 후 `STD_COLUMN_MAP` 확정
      (컬럼명 변형은 정규화 매칭으로 상당수 흡수되지만, 실제 파일로 확인은 필요)
- [ ] `mart_intraday_stats`, `mart_spread_liquidity`, `mart_event_window`, `mart_backtest_ready` 빌드 스크립트
- [ ] `dim_macro_event` (CPI/NFP/FOMC) 연동
- [ ] Kimchi premium 분석과의 조인 (Binance Korea USDT 흐름 데이터)
