# Como correr o pipeline CS2 Skins: Bronze -> Silver -> Gold

## 1. Entrar na pasta do projeto


## 2. FICHEIROS

- `consumer.py`
- `csv_bronze.py`
- `google_trends.py`
- `silver_pipeline.py`


- `gold_schema.sql`
- `gold_pipeline.py`
- `requirements.txt`

## 3. Subir Docker

```bash
docker compose up -d
```

Confirma que o Postgres e o Kafka estão ativos:

```bash
docker ps
```

## 4. Criar ambiente Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

## 5. Criar `.env`

Exemplo:

```bash
cat > .env <<'EOF'
DB_USER=cs2user
DB_PASSWORD=cs2pass
DB_HOST=localhost
DB_PORT=5432
DB_NAME=cs2skins

KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=cs2.market.raw
KAFKA_GROUP_ID=cs2-postgres-consumer

CSFLOAT_API_KEY=COLOCA_AQUI_A_TUA_KEY
SERPAPI_KEY=COLOCA_AQUI_A_TUA_KEY

GOOGLE_TRENDS_TERMS=CS2 Skins,CS2 knife skins,CS2 cases,AK-47 Redline,AWP Asiimov
GOOGLE_TRENDS_DATE_RANGE=2023-01-01 2024-05-31
EOF
```

## 6. Correr ingestão batch para Bronze

```bash
python csv_bronze.py
python google_trends.py
```

## 7. Correr streaming CSFloat

Terminal 1:

```bash
python producer.py
```

Terminal 2:

```bash
python consumer.py
```

Deixa correr alguns minutos. Depois podes parar com `CTRL+C`.

## 8. Criar Silver

```bash
python silver_pipeline.py
```

## 9. Criar objetos Gold

```bash
docker exec -i cs2_postgres psql -U cs2user -d cs2skins < gold_schema.sql
```

## 10. Carregar Gold

```bash
python gold_pipeline.py
```

## 11. Validar resultados

```bash
docker exec -it cs2_postgres psql -U cs2user -d cs2skins
```

Dentro do psql:

```sql
SELECT count(*) FROM gold.dim_skin;
SELECT count(*) FROM gold.fact_listing_snapshot;
SELECT count(*) FROM gold.fact_price_history_daily;
SELECT count(*) FROM gold.fact_search_trends_daily;
SELECT count(*) FROM gold.fact_skin_market_daily;

SELECT *
FROM gold.mv_skin_market_daily
ORDER BY full_date DESC
LIMIT 20;
```

## 12. Query de correlação Trends vs mercado

```sql
WITH market_daily AS (
    SELECT
        date_key,
        avg(COALESCE(avg_listing_price_eur, historical_price_eur)) AS market_avg_price_eur,
        avg(price_volatility_7d) AS market_avg_volatility_7d,
        sum(listings_count) AS total_listings,
        sum(COALESCE(scm_volume, 0)) AS total_volume
    FROM gold.fact_skin_market_daily
    GROUP BY date_key
), trends_daily AS (
    SELECT
        fstd.date_key,
        avg(fstd.search_interest) AS search_interest
    FROM gold.fact_search_trends_daily fstd
    JOIN gold.dim_search_term dst
        ON dst.search_term_key = fstd.search_term_key
    WHERE dst.search_term = 'CS2 Skins'
    GROUP BY fstd.date_key
)
SELECT
    corr(td.search_interest, md.market_avg_price_eur) AS corr_trends_price,
    corr(td.search_interest, md.market_avg_volatility_7d) AS corr_trends_volatility,
    corr(td.search_interest, md.total_listings) AS corr_trends_supply,
    corr(td.search_interest, md.total_volume) AS corr_trends_volume
FROM trends_daily td
JOIN market_daily md
    ON md.date_key = td.date_key;
```
