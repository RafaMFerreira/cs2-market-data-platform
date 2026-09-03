# Rebuild da Gold, Audit e Forecast

Este pacote recupera os ficheiros apagados:

- gold_schema_complete_with_forecast.sql
- gold_pipeline.py
- forecast_pipeline.py
- audit_schema.sql
- data_quality_checks.sql
- validation_queries.sql
- mlops_monitoring.py

## Ordem certa

1. Copia estes ficheiros para a pasta principal do projeto.
2. Recria a Gold.
3. Povoa a Gold.
4. Valida a Gold.
5. Recria audit.
6. Corre os checks.
7. Só depois corres forecast.

## Comandos

```bash
pip install -r requirements_gold_forecast.txt
```

```bash
psql -h localhost -U cs2user -d cs2skins -f gold_schema_complete_with_forecast.sql
```

```bash
python gold_pipeline.py
```

```bash
psql -h localhost -U cs2user -d cs2skins -f validation_queries.sql
```

```bash
psql -h localhost -U cs2user -d cs2skins -f audit_schema.sql
```

```bash
psql -h localhost -U cs2user -d cs2skins -f data_quality_checks.sql
```

Só depois, se a `gold.fact_skin_market_daily` tiver linhas:

```bash
python forecast_pipeline.py
```

Depois do forecast:

```bash
python mlops_monitoring.py
```
