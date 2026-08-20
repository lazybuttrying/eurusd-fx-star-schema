import duckdb

con = duckdb.connect()

BASE = "/home/claude/fx_pipeline"

print("=== fact 테이블 미리보기 ===")
print(con.execute(f"""
    SELECT quote_id, datetime_kst, bid_best, offer_best, mid_price, spread_pip, ret_30m
    FROM read_parquet('{BASE}/fact/fact_fx_quote_30m/year=*/month=*/*.parquet')
    ORDER BY datetime_kst
    LIMIT 5
""").df())

print("\n=== 시간대별 통계 (mart_intraday_stats 계산 로직) ===")
print(con.execute(f"""
    SELECT
        t.time_label,
        COUNT(*) AS n_obs,
        ROUND(AVG(f.spread_pip), 2) AS avg_spread_pip,
        ROUND(AVG(f.ret_30m) * 100, 4) AS avg_ret_30m_pct
    FROM read_parquet('{BASE}/fact/fact_fx_quote_30m/year=*/month=*/*.parquet') f
    JOIN read_parquet('{BASE}/dim/dim_time_30m.parquet') t ON f.time_key = t.time_key
    GROUP BY t.time_label
    ORDER BY t.time_label
""").df())

print("\n=== 스프레드가 가장 넓었던 시간대 (유동성 낮은 구간) ===")
print(con.execute(f"""
    SELECT datetime_kst, bid_best, offer_best, spread_pip
    FROM read_parquet('{BASE}/fact/fact_fx_quote_30m/year=*/month=*/*.parquet')
    ORDER BY spread_pip DESC
    LIMIT 3
""").df())
