# Modelo Dimensional Gold com Fact de Previsões de Mercado

## 1. Objetivo do modelo

A camada Gold foi desenhada para suportar análise descritiva e previsão do mercado de skins de CS2. O modelo segue uma arquitetura dimensional, mas como existem várias tabelas de factos ligadas a dimensões comuns, o desenho deve ser apresentado como uma **constelação de factos** (*Fact Constellation Schema*) e não apenas como uma estrela simples.

A camada Gold integra três grupos principais de dados:

1. **CSFloat API**: listings/ofertas de mercado recolhidas via streaming Kafka.
2. **Kaggle Historical CSV**: histórico diário de preço e volume de mercado.
3. **Google Trends**: interesse de pesquisa por termos relacionados com CS2 skins.

Além destas fontes, foi adicionada uma nova fact:

- `fact_market_forecast_daily`

Esta tabela guarda as previsões produzidas por modelos de forecasting treinados com dados da camada Gold.

---

## 2. Devo deixar a CSFloat a correr vários dias?

Sim. Deixar o `producer.py` e o `consumer.py` a correr durante vários dias melhora bastante a qualidade da camada Gold.

No entanto, há uma diferença importante:

- **2 dias de CSFloat** já ajudam a demonstrar o pipeline e a começar a ter agregações diárias por skin.
- **7 dias** permitem calcular métricas semanais iniciais, como variação de preço e volatilidade de 7 dias.
- **14 a 30 dias** já permitem previsões mais aceitáveis por skin, embora ainda com cautela.
- **60+ dias** seriam ideais para modelos mais robustos de previsão por skin.

Com os dados atuais, a previsão mais forte é ao nível do **mercado agregado**, porque o histórico Kaggle tem 454 dias. Para previsão por skin individual, tens de acumular mais dias da CSFloat.

Por isso, no relatório, a decisão correta é explicar:

> A previsão inicial será feita ao nível do mercado agregado, usando o histórico Kaggle e Google Trends. A previsão por skin individual será possível à medida que o streaming da CSFloat acumular dados ao longo de vários dias/semanas.

---

## 3. Tabelas que devem aparecer no desenho

### Dimensões principais

No desenho dimensional devem aparecer estas dimensões:

- `dim_tempo`
- `dim_skin`
- `dim_vendedor`
- `dim_raridade`
- `dim_fonte`
- `dim_search_term`
- `dim_forecast_model`

A nova dimensão é:

## `dim_forecast_model`

Esta dimensão descreve os modelos usados para gerar previsões.

Campos principais:

- `forecast_model_key` — chave primária.
- `model_name` — nome do modelo, por exemplo `RandomForest_Lags_Trends`.
- `model_type` — tipo de modelo: `baseline`, `statistical`, `machine_learning`, etc.
- `model_version` — versão do modelo.
- `target_variable` — variável prevista, por exemplo `historical_price_eur`.
- `horizon_days` — horizonte da previsão, por exemplo 7 dias.
- `feature_set_name` — conjunto de features usado.
- `training_frequency` — frequência de treino, por exemplo diária.
- `description` — descrição do modelo.
- `is_active` — indica se o modelo está ativo.

Esta dimensão permite comparar previsões de modelos diferentes, versões diferentes e horizontes diferentes.

---

## 4. Tabelas de factos

O modelo Gold deve conter estas fact tables:

1. `fact_listing_snapshot`
2. `fact_price_history_daily`
3. `fact_search_trends_daily`
4. `fact_skin_market_daily`
5. `fact_market_forecast_daily`

A nova fact é:

# `fact_market_forecast_daily`

## Grão

O grão da tabela é:

> Uma linha por previsão, para uma skin ou entidade de mercado, gerada numa data específica, para uma data futura específica, por modelo de previsão.

Em termos práticos:

- Uma previsão é gerada numa data de execução.
- Essa previsão aponta para uma data futura.
- A previsão é feita para uma skin ou para a entidade agregada `UNKNOWN_HISTORICAL_MARKET`.
- A previsão é produzida por um modelo específico.

Exemplo:

| skin | forecast_run_date | target_date | model | predicted_price |
|---|---|---|---|---|
| UNKNOWN_HISTORICAL_MARKET | 2026-05-25 | 2026-06-01 | RandomForest_Lags_Trends | 8.41 |

---

## 5. Campos principais da fact de previsões

A tabela `fact_market_forecast_daily` deve ser desenhada com estes grupos de campos:

### Chaves estrangeiras

- `skin_key` → liga à `dim_skin`.
- `forecast_run_date_key` → liga à `dim_tempo` e representa a data em que a previsão foi gerada.
- `target_date_key` → liga à `dim_tempo` e representa a data prevista.
- `forecast_model_key` → liga à `dim_forecast_model`.
- `source_key` → liga à `dim_fonte`, normalmente `Forecast Pipeline`.

### Métricas previstas

- `predicted_price_eur`
- `predicted_volume`
- `predicted_volatility_7d`
- `lower_price_eur`
- `upper_price_eur`

### Valores reais e avaliação

Depois de a data prevista passar, podem ser preenchidos:

- `actual_price_eur`
- `actual_volume`
- `actual_volatility_7d`
- `abs_error_price_eur`
- `squared_error_price`
- `ape_price_pct`

Isto permite avaliar a qualidade das previsões.

### Metadados de treino

- `train_start_date_key`
- `train_end_date_key`
- `train_rows`
- `model_mae`
- `model_rmse`
- `model_mape`

Estes campos permitem saber com que dados o modelo foi treinado e qual foi o desempenho esperado.

### Auditoria

- `feature_snapshot`
- `prediction_payload`
- `record_hash`
- `forecast_created_at`

Estes campos ajudam a manter reprodutibilidade, linhagem e auditoria.

---

## 6. Como desenhar a nova fact no modelo dimensional

No teu diagrama, coloca a `fact_market_forecast_daily` como uma nova tabela de factos no centro ou na parte inferior do modelo.

Ela deve estar ligada a:

- `dim_skin`
- `dim_tempo`
- `dim_forecast_model`
- `dim_fonte`

A ligação com `dim_tempo` deve aparecer duas vezes, porque esta dimensão assume dois papéis diferentes:

1. `forecast_run_date_key`: data em que o modelo gerou a previsão.
2. `target_date_key`: data para a qual a previsão foi feita.

Isto chama-se **role-playing dimension**, porque a mesma dimensão é usada com papéis diferentes.

No desenho, podes representar assim:

```text
                   dim_tempo
                  /         \
 forecast_run_date           target_date
                /             \
       fact_market_forecast_daily
```

Ou então colocar duas setas:

```text
dim_tempo 1 ---- N fact_market_forecast_daily   [forecast_run_date_key]
dim_tempo 1 ---- N fact_market_forecast_daily   [target_date_key]
```

---

## 7. Cardinalidades

As cardinalidades devem ser representadas como 1:N.

### Relações principais da nova fact

```text
dim_skin 1 ---- N fact_market_forecast_daily
```

Uma skin ou entidade de mercado pode ter muitas previsões.

```text
dim_tempo 1 ---- N fact_market_forecast_daily [forecast_run_date_key]
```

Uma data pode ser a data de execução de muitas previsões.

```text
dim_tempo 1 ---- N fact_market_forecast_daily [target_date_key]
```

Uma data futura pode receber muitas previsões.

```text
dim_forecast_model 1 ---- N fact_market_forecast_daily
```

Um modelo pode gerar muitas previsões.

```text
dim_fonte 1 ---- N fact_market_forecast_daily
```

Uma fonte ou pipeline pode gerar muitas previsões.

---

## 8. Diagrama lógico recomendado

O modelo completo pode ser descrito assim:

```text
                           dim_tempo
                               |
          -------------------------------------------------
          |              |               |                |
 fact_listing_snapshot   |   fact_search_trends_daily     |
          |              |               |                |
       dim_skin     fact_price_history_daily              |
          |              |                                |
          |         fact_skin_market_daily                |
          |                                               |
          ---------------- fact_market_forecast_daily -----
                              |         |          |
                              |         |          |
                    dim_forecast_model  |      dim_fonte
                                        |
                                   dim_tempo
                                  target_date
```

Uma versão mais organizada para o desenho manual:

```text
                              +----------------+
                              |   dim_tempo    |
                              +----------------+
                                 |   |   |   |
                                 |   |   |   |
+----------------+     +----------------------+     +-------------------------+
| dim_vendedor   |-----| fact_listing_snapshot|-----| dim_skin                |
+----------------+     +----------------------+     +-------------------------+
                              |      |                      |     |
                              |      |                      |     |
                       +-------------+                      |     |
                       | dim_raridade|                      |     |
                       +-------------+                      |     |
                                                            |     |
                       +-------------------------+          |     |
                       | fact_price_history_daily|----------+     |
                       +-------------------------+                |
                                                            +-------------------------+
                                                            | fact_skin_market_daily  |
                                                            +-------------------------+
                                                                        |
                                                                        |
+-------------------+      +------------------------------+       +---------------------+
| dim_forecast_model|------| fact_market_forecast_daily   |-------| dim_fonte           |
+-------------------+      +------------------------------+       +---------------------+
                                   |             |
                                   |             |
                            dim_tempo       dim_tempo
                         forecast_run_date  target_date

+-------------------+      +----------------------------+       +----------------+
| dim_search_term   |------| fact_search_trends_daily   |-------| dim_fonte      |
+-------------------+      +----------------------------+       +----------------+
                                   |
                                   |
                              dim_tempo
```

---

## 9. Diagrama em Mermaid

Podes usar este código em ferramentas que aceitam Mermaid.

```mermaid
erDiagram

    DIM_TEMPO ||--o{ FACT_LISTING_SNAPSHOT : "date_key"
    DIM_TEMPO ||--o{ FACT_PRICE_HISTORY_DAILY : "date_key"
    DIM_TEMPO ||--o{ FACT_SEARCH_TRENDS_DAILY : "date_key"
    DIM_TEMPO ||--o{ FACT_SKIN_MARKET_DAILY : "date_key"
    DIM_TEMPO ||--o{ FACT_MARKET_FORECAST_DAILY : "forecast_run_date_key"
    DIM_TEMPO ||--o{ FACT_MARKET_FORECAST_DAILY : "target_date_key"

    DIM_SKIN ||--o{ FACT_LISTING_SNAPSHOT : "skin_key"
    DIM_SKIN ||--o{ FACT_PRICE_HISTORY_DAILY : "skin_key"
    DIM_SKIN ||--o{ FACT_SKIN_MARKET_DAILY : "skin_key"
    DIM_SKIN ||--o{ FACT_MARKET_FORECAST_DAILY : "skin_key"

    DIM_VENDEDOR ||--o{ FACT_LISTING_SNAPSHOT : "seller_key"
    DIM_RARIDADE ||--o{ FACT_LISTING_SNAPSHOT : "rarity_key"

    DIM_FONTE ||--o{ FACT_LISTING_SNAPSHOT : "source_key"
    DIM_FONTE ||--o{ FACT_PRICE_HISTORY_DAILY : "source_key"
    DIM_FONTE ||--o{ FACT_SEARCH_TRENDS_DAILY : "source_key"
    DIM_FONTE ||--o{ FACT_MARKET_FORECAST_DAILY : "source_key"

    DIM_SEARCH_TERM ||--o{ FACT_SEARCH_TRENDS_DAILY : "search_term_key"
    DIM_FORECAST_MODEL ||--o{ FACT_MARKET_FORECAST_DAILY : "forecast_model_key"

    DIM_TEMPO {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int week_of_year
        int day_of_month
        int day_of_week
        string day_name
        boolean is_weekend
    }

    DIM_SKIN {
        bigint skin_key PK
        string market_hash_name
        string weapon_type
        string skin_name
        string exterior
        boolean is_stattrak
        boolean is_souvenir
        string collection_name
        timestamp first_seen_at
        timestamp last_seen_at
        string record_source
    }

    DIM_FORECAST_MODEL {
        bigint forecast_model_key PK
        string model_name
        string model_type
        string model_version
        string target_variable
        int horizon_days
        string feature_set_name
        string training_frequency
        string description
        boolean is_active
    }

    FACT_MARKET_FORECAST_DAILY {
        bigint forecast_fact_key PK
        bigint skin_key FK
        int forecast_run_date_key FK
        int target_date_key FK
        bigint forecast_model_key FK
        smallint source_key FK
        int horizon_days
        numeric predicted_price_eur
        numeric predicted_volume
        numeric predicted_volatility_7d
        numeric lower_price_eur
        numeric upper_price_eur
        numeric actual_price_eur
        numeric actual_volume
        numeric abs_error_price_eur
        numeric ape_price_pct
        int train_start_date_key FK
        int train_end_date_key FK
        numeric model_mae
        numeric model_rmse
        numeric model_mape
        json feature_snapshot
        timestamp forecast_created_at
    }
```

---

## 10. Como explicar a fact de previsões no relatório

Podes escrever:

> Para suportar a componente preditiva do projeto, foi adicionada à camada Gold a tabela `fact_market_forecast_daily`. Esta tabela armazena as previsões geradas pelos modelos de forecasting, mantendo a ligação às dimensões `dim_skin`, `dim_tempo`, `dim_fonte` e `dim_forecast_model`. A utilização da `dim_tempo` ocorre em dois papéis distintos: a data de execução da previsão e a data alvo prevista, caracterizando uma role-playing dimension. Esta estrutura permite comparar previsões realizadas em diferentes datas, por diferentes modelos e para diferentes horizontes temporais.

Também podes acrescentar:

> A tabela foi desenhada para guardar não só os valores previstos, como `predicted_price_eur` e `predicted_volume`, mas também os valores reais observados posteriormente e métricas de erro como MAE, RMSE, MAPE e erro absoluto. Assim, a Gold não suporta apenas dashboards descritivos, mas também avaliação contínua da performance dos modelos preditivos.

---

## 11. Onde entram os dados CSFloat acumulados durante vários dias

Se deixares o streaming da CSFloat ligado durante vários dias, os dados entram assim:

```text
CSFloat API -> Kafka -> Bronze raw_listings -> Silver skins_mercado -> Gold fact_listing_snapshot -> Gold fact_skin_market_daily -> Forecast Pipeline -> fact_market_forecast_daily
```

Com mais dias, a `fact_skin_market_daily` passa a ter várias datas por skin. Isto permite criar features como:

- preço médio do dia anterior;
- preço médio dos últimos 7 dias;
- número de listings dos últimos 7 dias;
- número de vendedores por dia;
- volatilidade de 7 dias;
- variação percentual de preço;
- pressão de oferta.

Essas features alimentam os modelos de previsão.

---

## 12. O que desenhar obrigatoriamente

No desenho final, garante que aparecem:

1. Todas as dimensões.
2. Todas as facts.
3. A nova `fact_market_forecast_daily`.
4. A nova `dim_forecast_model`.
5. As duas ligações da `dim_tempo` à fact de previsão.
6. A ligação da fact de previsão à `dim_skin`.
7. A ligação da fact de previsão à `dim_fonte`.
8. As cardinalidades 1:N.
9. O grão de cada fact, numa nota ou legenda.

---

## 13. Legenda sugerida para o diagrama

```text
PK = Primary Key
FK = Foreign Key
1:N = relação um-para-muitos
Dimensão = tabela descritiva usada para filtrar e contextualizar análises
Fact = tabela quantitativa que armazena eventos, métricas ou previsões
Role-playing dimension = mesma dimensão usada com papéis diferentes, como dim_tempo para data de execução e data alvo da previsão
```

---

## 14. Frase-chave para defender o modelo

> O modelo dimensional da camada Gold evoluiu de uma constelação de factos descritiva para uma constelação analítica e preditiva, na qual a `fact_market_forecast_daily` permite armazenar previsões, métricas de erro e metadados dos modelos, mantendo a rastreabilidade com as dimensões conformadas da arquitetura Medallion.

