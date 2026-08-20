-- Star Schema DDL (DuckDB 1.5+ 기준)
--
-- 실행 순서 중요: dim이 fact보다 먼저 생성/적재되어야 FK가 통과한다.
-- DuckDB는 PK/FK/CHECK/UNIQUE 제약조건을 실제로 강제한다 (SQLite처럼 조용히
-- 무시하지 않음) - 위반 시 INSERT/COPY가 에러를 던지고 그 트랜잭션은 적재되지 않는다.

-- ============================================================
-- DIMENSION TABLES
-- ============================================================

CREATE TABLE IF NOT EXISTS dim_currency_pair (
    pair_key        VARCHAR PRIMARY KEY,
    pair            VARCHAR NOT NULL,
    base_currency   VARCHAR NOT NULL,
    quote_currency  VARCHAR NOT NULL,
    pip_factor      INTEGER NOT NULL CHECK (pip_factor > 0),
    source_symbol   VARCHAR NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INTEGER PRIMARY KEY,     -- YYYYMMDD
    date            DATE NOT NULL UNIQUE,
    year            INTEGER NOT NULL,
    quarter         INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month           INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    day             INTEGER NOT NULL CHECK (day BETWEEN 1 AND 31),
    weekday         INTEGER NOT NULL CHECK (weekday BETWEEN 1 AND 7),  -- 월=1 ... 일=7
    weekday_name    VARCHAR NOT NULL,
    is_weekend      BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_time_30m (
    time_key            INTEGER PRIMARY KEY,   -- HHMM, 예: 830, 1530
    time_label          VARCHAR NOT NULL UNIQUE,
    hour                INTEGER NOT NULL CHECK (hour BETWEEN 0 AND 23),
    minute              INTEGER NOT NULL CHECK (minute IN (0, 30)),
    slot_index          INTEGER NOT NULL CHECK (slot_index BETWEEN 0 AND 47),
    in_smbs_source_range BOOLEAN NOT NULL
    -- smbs.biz 소스는 08:00~18:30만 커버. 이 플래그로 소스 커버리지 밖 슬롯을 구분한다.
    -- (fact 테이블에 해당 슬롯 row가 아예 없는 것과, "결측으로 확인된 것"을 구분하려는 목적)
);

CREATE TABLE IF NOT EXISTS dim_fx_session (
    session_key     VARCHAR PRIMARY KEY,
    session_name    VARCHAR NOT NULL,
    start_time_utc  VARCHAR NOT NULL,
    end_time_utc    VARCHAR NOT NULL
);

-- ============================================================
-- FACT TABLE
-- ============================================================

CREATE TABLE IF NOT EXISTS fact_fx_quote_30m (
    quote_id        VARCHAR PRIMARY KEY,
    datetime_kst    TIMESTAMP NOT NULL,
    date_key        INTEGER NOT NULL REFERENCES dim_date(date_key),
    time_key        INTEGER NOT NULL REFERENCES dim_time_30m(time_key),
    pair_key        VARCHAR NOT NULL REFERENCES dim_currency_pair(pair_key),

    bid_best        DOUBLE,
    offer_best      DOUBLE,
    mid_price       DOUBLE,
    spread          DOUBLE,
    spread_pip      DOUBLE,
    ret_30m         DOUBLE,
    log_ret_30m     DOUBLE,

    raw_file_path   VARCHAR,
    ingested_at     TIMESTAMP NOT NULL DEFAULT current_timestamp,
    quality_flag    VARCHAR NOT NULL DEFAULT 'OK'
                    CHECK (quality_flag IN ('OK', 'MISSING', 'DUPLICATE', 'OUTLIER')),
    year            INTEGER NOT NULL,
    month           INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),

    -- bid/offer 둘 다 있으면 반드시 offer >= bid (스프레드가 음수일 수 없음).
    -- MISSING 행은 둘 중 하나가 NULL일 수 있으므로 그 경우는 통과시킨다.
    CHECK (bid_best IS NULL OR offer_best IS NULL OR offer_best >= bid_best),
    CHECK (spread_pip IS NULL OR spread_pip >= 0),

    -- 같은 통화쌍-날짜-시간 슬롯은 하나만 존재해야 함
    UNIQUE (pair_key, date_key, time_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_fx_quote_30m(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_time ON fact_fx_quote_30m(time_key);
CREATE INDEX IF NOT EXISTS idx_fact_pair ON fact_fx_quote_30m(pair_key);

-- ============================================================
-- QUARANTINE (제약조건 위반 행 격리용)
-- ============================================================
-- fact_fx_quote_30m은 제약조건이 걸려 있어서, 위반하는 행이 섞여 있으면
-- 배치 전체 INSERT가 실패한다. 파이프라인이 죽지 않도록, 검증에 실패한
-- 행은 여기로 격리하고 나머지 정상 행만 fact에 적재한다 (sql_setup.py 참고).
-- 제약조건을 거의 걸지 않고(원인 파악용), reject_reason만 필수로 받는다.
CREATE TABLE IF NOT EXISTS fact_fx_quote_30m_rejects (
    quote_id        VARCHAR,
    datetime_kst    TIMESTAMP,
    date_key        INTEGER,
    time_key        INTEGER,
    pair_key        VARCHAR,
    bid_best        DOUBLE,
    offer_best      DOUBLE,
    mid_price       DOUBLE,
    spread          DOUBLE,
    spread_pip      DOUBLE,
    ret_30m         DOUBLE,
    log_ret_30m     DOUBLE,
    raw_file_path   VARCHAR,
    quality_flag    VARCHAR,
    year            INTEGER,
    month           INTEGER,
    ingested_at     TIMESTAMP,
    reject_reason   VARCHAR NOT NULL,
    rejected_at     TIMESTAMP NOT NULL DEFAULT current_timestamp
);

-- ============================================================
-- FACT TABLE (일별 그레인) - 통화별 매매기준율
-- ============================================================
-- ingest_batch.py의 std_daily 경로(build_fact_from_std_daily)가 만드는 parquet을
-- 그대로 받는 테이블. 컬럼 순서/이름을 그 함수의 반환 컬럼과 1:1로 맞춰뒀으니,
-- 그쪽을 바꾸면 여기와 sql_setup.py의 STD_FACT_COLUMNS도 같이 고쳐야 한다.
--
-- fact_fx_quote_30m과의 관계: 그레인이 다르다(30분 호가 vs 하루 1건 고시).
-- 같은 dim_date/dim_currency_pair를 공유하되 시간 차원(dim_time_30m)은 쓰지 않는다.
CREATE TABLE IF NOT EXISTS fact_fx_daily_reference (
    reference_id    VARCHAR PRIMARY KEY,
    trade_date      DATE NOT NULL,
    date_key        INTEGER NOT NULL REFERENCES dim_date(date_key),
    pair_key        VARCHAR NOT NULL REFERENCES dim_currency_pair(pair_key),
    pair_code       VARCHAR NOT NULL,

    base_rate       DOUBLE,
    cash_buy        DOUBLE,
    cash_sell       DOUBLE,
    wire_send       DOUBLE,
    wire_receive    DOUBLE,
    ret_1d          DOUBLE,
    log_ret_1d      DOUBLE,

    source_file     VARCHAR,
    ingested_at     TIMESTAMP NOT NULL DEFAULT current_timestamp,
    quality_flag    VARCHAR NOT NULL DEFAULT 'OK'
                    CHECK (quality_flag IN ('OK', 'MISSING', 'DUPLICATE', 'OUTLIER')),
    year            INTEGER NOT NULL,
    month           INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),

    -- 환율은 양수여야 한다. MISSING 행은 NULL일 수 있으므로 NULL은 통과.
    CHECK (base_rate IS NULL OR base_rate > 0),

    -- *** 이 CHECK는 관행 기반이라 오탐 가능성이 있다 ***
    -- 국내 은행 고시 관행상 "현찰 살 때"(고객이 현찰을 사는 값)가
    -- "현찰 팔 때"보다 높다. 소스가 두 컬럼을 반대로 주거나 STD_COLUMN_MAP이
    -- 잘못 매핑되면 여기서 걸린다 - 즉 이 CHECK는 매핑 검증 장치를 겸한다.
    -- 위반 행은 죽지 않고 fact_fx_daily_reference_rejects로 격리되므로,
    -- 격리된 행이 실제로는 정상인 것으로 확인되면 이 CHECK만 빼면 된다.
    CHECK (cash_buy IS NULL OR cash_sell IS NULL OR cash_buy >= cash_sell),

    -- 같은 통화-날짜 고시는 하나만 존재해야 함
    UNIQUE (pair_key, date_key)
);

CREATE INDEX IF NOT EXISTS idx_std_date ON fact_fx_daily_reference(date_key);
CREATE INDEX IF NOT EXISTS idx_std_pair ON fact_fx_daily_reference(pair_key);

-- fact_fx_quote_30m_rejects와 같은 목적의 격리 테이블 (제약조건 없음 + reject_reason 필수)
CREATE TABLE IF NOT EXISTS fact_fx_daily_reference_rejects (
    reference_id    VARCHAR,
    trade_date      DATE,
    date_key        INTEGER,
    pair_key        VARCHAR,
    pair_code       VARCHAR,
    base_rate       DOUBLE,
    cash_buy        DOUBLE,
    cash_sell       DOUBLE,
    wire_send       DOUBLE,
    wire_receive    DOUBLE,
    ret_1d          DOUBLE,
    log_ret_1d      DOUBLE,
    source_file     VARCHAR,
    ingested_at     TIMESTAMP,
    quality_flag    VARCHAR,
    year            INTEGER,
    month           INTEGER,
    reject_reason   VARCHAR NOT NULL,
    rejected_at     TIMESTAMP NOT NULL DEFAULT current_timestamp
);
