import os
from datetime import datetime, timezone

import pandas as pd
import kagglehub
from sqlalchemy import create_engine, text
from dotenv import load_dotenv


# ============================================================
# Configuração
# ============================================================

load_dotenv()

DB_USER = os.getenv("DB_USER", "cs2user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cs2pass")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "cs2skins")

engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)


# ============================================================
# Funções auxiliares
# ============================================================

def normalizar_nome_coluna(coluna: str) -> str:
    return (
        coluna.strip()
        .lower()
        .replace(" ", "_")
        .replace("-", "_")
        .replace("%", "pct")
    )


def encontrar_ficheiro_historico(caminho_pasta: str) -> str:
    candidatos = []

    for root, dirs, files in os.walk(caminho_pasta):
        for file in files:
            nome = file.lower()
            if file.endswith(".csv") and "price" in nome and "history" in nome:
                caminho = os.path.join(root, file)
                tamanho = os.path.getsize(caminho)
                candidatos.append((caminho, tamanho))

    if not candidatos:
        raise FileNotFoundError("Não encontrei ficheiro CSV de histórico de preços.")

    # Escolhe o maior ficheiro encontrado
    candidatos = sorted(candidatos, key=lambda x: x[1], reverse=True)
    return candidatos[0][0]


def converter_preco(serie: pd.Series) -> pd.Series:
    return (
        serie.astype(str)
        .str.replace("€", "", regex=False)
        .str.replace("$", "", regex=False)
        .str.replace(",", ".", regex=False)
        .str.replace(" ", "", regex=False)
        .pipe(pd.to_numeric, errors="coerce")
    )


def converter_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Prioridade:
    1. Usar unix_timestamp, se existir.
    2. Caso contrário, tentar converter data_recolha.
    """

    if "unix_timestamp" in df.columns:
        ts = pd.to_numeric(df["unix_timestamp"], errors="coerce")

        # Detetar se está em segundos ou milissegundos
        mediana = ts.dropna().median()

        if pd.notna(mediana):
            if mediana > 10**12:
                unidade = "ms"
            else:
                unidade = "s"

            df["data_recolha"] = pd.to_datetime(
                ts,
                unit=unidade,
                utc=True,
                errors="coerce"
            ).dt.date

            print(f"Datas criadas a partir de unix_timestamp com unidade='{unidade}'.")
            return df

    if "data_recolha" in df.columns:
        df["data_recolha"] = pd.to_datetime(
            df["data_recolha"],
            errors="coerce",
            utc=True
        ).dt.date

        print("Datas criadas a partir da coluna data_recolha.")
        return df

    raise ValueError("Não existe coluna de data nem unix_timestamp.")


# ============================================================
# Pipeline Bronze
# ============================================================

print("A garantir schema bronze...")

with engine.begin() as conn:
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS bronze;"))

print("A localizar o dataset no teu Mac...")

caminho_pasta = kagglehub.dataset_download(
    "kieranpoc/counter-strike-market-sale-data"
)

caminho_arquivo = encontrar_ficheiro_historico(caminho_pasta)

print(f"A ler o ficheiro: {caminho_arquivo}")

df = pd.read_csv(caminho_arquivo)

print("Colunas originais encontradas:", df.columns.tolist())

# Normalizar nomes das colunas
df.columns = [normalizar_nome_coluna(c) for c in df.columns]

# Renomear colunas conhecidas
rename_map = {
    "price": "price_eur",
    "quantity": "scm_volume",
    "date": "data_recolha",
    "unix_timestamp": "unix_timestamp",
    "unix": "unix_timestamp",
    "timestamp": "unix_timestamp",
    "market_hash_name": "market_hash_name",
    "market_name": "market_hash_name",
    "item_name": "market_hash_name",
    "skin_name": "market_hash_name",
    "name": "market_hash_name"
}

df = df.rename(columns={c: rename_map[c] for c in df.columns if c in rename_map})

print("Colunas depois da normalização:", df.columns.tolist())

# Garantir market_hash_name
if "market_hash_name" not in df.columns:
    print(
        "AVISO: não encontrei coluna de identificação da skin. "
        "Vou criar market_hash_name='UNKNOWN_HISTORICAL_MARKET'. "
        "A Gold ficará limitada para análise por skin no histórico."
    )
    df["market_hash_name"] = "UNKNOWN_HISTORICAL_MARKET"

# Garantir preço
if "price_eur" not in df.columns:
    raise ValueError("Não encontrei coluna de preço no CSV.")

df["price_eur"] = converter_preco(df["price_eur"])

# Garantir volume
if "scm_volume" not in df.columns:
    df["scm_volume"] = 0

df["scm_volume"] = pd.to_numeric(df["scm_volume"], errors="coerce").fillna(0).astype(int)

# Corrigir data
df = converter_data(df)

# Metadados de linhagem
df["source_system"] = "Kaggle Historical CSV"
df["ingestion_time"] = datetime.now(timezone.utc)

# Selecionar colunas finais
cols_finais = [
    "market_hash_name",
    "price_eur",
    "scm_volume",
    "data_recolha",
    "source_system",
    "ingestion_time"
]

if "unix_timestamp" in df.columns:
    cols_finais.append("unix_timestamp")

df_final = df[cols_finais].copy()

# Filtros básicos de qualidade
linhas_antes = len(df_final)

df_final = df_final[
    df_final["price_eur"].notna()
    & (df_final["price_eur"] > 0)
    & df_final["data_recolha"].notna()
].copy()

linhas_depois = len(df_final)

print(f"Linhas válidas após filtros básicos: {linhas_depois}/{linhas_antes}")

print("Exemplo das primeiras linhas tratadas:")
print(df_final.head())

print("A carregar para bronze.historical_skins_csv...")

df_final.to_sql(
    "historical_skins_csv",
    engine,
    schema="bronze",
    if_exists="replace",
    index=False
)

print(f"Sucesso! {len(df_final)} linhas carregadas em bronze.historical_skins_csv.")