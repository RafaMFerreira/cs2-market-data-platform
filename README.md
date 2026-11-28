# CS2 Market Data Platform

Plataforma de dados para o mercado de skins do Counter-Strike 2: ingestão em
streaming (Kafka) e batch, arquitetura medalhão (Bronze → Silver → Gold),
modelo dimensional com forecasting de preços, e um dashboard interativo em
Streamlit.

## Arquitetura

- **Streaming**: `producer.py` / `consumer.py` — ingestão de listagens de
  preços em tempo real via CSFloat API, publicadas num tópico Kafka e
  persistidas em Postgres (camada Bronze).
- **Batch**: `csv_bronze.py` (dados históricos) e `google_trends.py`
  (interesse de pesquisa via SerpAPI) alimentam também a Bronze.
- **Silver**: `silver_pipeline.py` — limpeza, deduplicação (CDC) e
  normalização dos dados brutos.
- **Gold**: `gold_pipeline.py` + `sql/gold_schema_complete_with_forecast.sql`
  — modelo dimensional (dimensões e factos) pronto para análise.
- **Forecast & MLOps**: `forecast_pipeline.py` (modelos de previsão de
  preços) e `mlops_monitoring.py` (monitorização dos modelos).
- **Dashboard**: `app.py` — Streamlit com profiling/qualidade de dados,
  dashboard de preços e visualização dos modelos de previsão.

## Estrutura do repositório

```
├── app.py                  # Dashboard Streamlit
├── docker-compose.yml      # Kafka, Zookeeper, Postgres, Kafka UI
├── requirements.txt
├── .env.example            # Copiar para .env e preencher as tuas keys
├── pipelines/
│   ├── producer.py / consumer.py     # Streaming CSFloat → Kafka → Postgres
│   ├── csv_bronze.py                 # Ingestão batch (histórico)
│   ├── google_trends.py              # Ingestão Google Trends (SerpAPI)
│   ├── silver_pipeline.py            # Bronze → Silver
│   ├── gold_pipeline.py              # Silver → Gold
│   ├── forecast_pipeline.py          # Modelos de previsão de preços
│   ├── mlops_monitoring.py           # Monitorização dos modelos
│   └── profiling.py                  # Profiling de qualidade de dados
├── sql/
│   ├── gold_schema_complete_with_forecast.sql
│   ├── bronze_raw_listings_patch.sql
│   ├── audit_schema.sql
│   ├── data_quality_checks.sql
│   └── validation_queries.sql
└── docs/
    ├── MODELO_DIMENSIONAL_COM_FORECAST.md   # Documentação do modelo dimensional
    ├── README_terminal_steps.md             # Passo a passo detalhado original
    ├── README_REBUILD_GOLD.md               # Guia de reconstrução da Gold
    └── relatorio_cdge.pdf                   # Relatório do projeto
```

## Como correr

### 1. Configurar variáveis de ambiente

```bash
cp .env.example .env
```

Edita o `.env` e preenche `CSFLOAT_API_KEY` e `SERPAPI_KEY` com as tuas
próprias chaves (não vão para o repositório — o `.env` está no `.gitignore`).

### 2. Subir a infraestrutura (Kafka + Postgres)

```bash
docker compose up -d
docker ps   # confirmar que kafka, zookeeper, postgres e kafka-ui estão ativos
```

### 3. Ambiente Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Ingestão para a Bronze

```bash
python pipelines/csv_bronze.py
python pipelines/google_trends.py
```

Streaming (em dois terminais):

```bash
python pipelines/producer.py
python pipelines/consumer.py
```

### 5. Silver e Gold

```bash
python pipelines/silver_pipeline.py

psql -h localhost -U cs2user -d cs2skins -f sql/gold_schema_complete_with_forecast.sql
python pipelines/gold_pipeline.py
```

### 6. Validação e forecast

```bash
psql -h localhost -U cs2user -d cs2skins -f sql/validation_queries.sql
psql -h localhost -U cs2user -d cs2skins -f sql/audit_schema.sql
psql -h localhost -U cs2user -d cs2skins -f sql/data_quality_checks.sql

python pipelines/forecast_pipeline.py
python pipelines/mlops_monitoring.py
```

### 7. Dashboard

```bash
streamlit run app.py
```

Para o passo a passo completo original (incluindo queries de correlação
Trends vs mercado), ver `docs/README_terminal_steps.md`.

## Nota de segurança

O `docker-compose.yml` e o `app.py` usam credenciais fixas do Postgres
(`cs2user` / `cs2pass`) válidas apenas para o ambiente Docker local — não
usar estes valores em produção.

## Autoria

João Duarte
[Mª Eduarda Ferreira](https://github.com/Eduarda-Ferreiraa) 
[Rafael Ferreira](https://github.com/RafaMFerreira)
Simão Costa
