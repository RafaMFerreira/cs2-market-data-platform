import pandas as pd
import json
from sqlalchemy import create_engine

engine = create_engine("postgresql+psycopg2://cs2user:cs2pass@localhost:5432/cs2skins")

print("🔍 A realizar Data Profiling na Camada Bronze (Dados em Bruto)...")

try:
    # 1. Ler Streaming (o JSON que vimos que dá trabalho)
    df_stream = pd.read_sql("SELECT raw_json FROM bronze.raw_listings LIMIT 500;", engine)
    # Normalizar o JSON para podermos contar nulos
    df_stream = pd.json_normalize(df_stream['raw_json'].apply(json.loads))
    
    # 2. Ler Histórico
    df_hist = pd.read_sql("SELECT * FROM bronze.historical_skins_csv;", engine)
    
    print("\n--- [RELATÓRIO DE QUALIDADE: BRONZE] ---")
    
    # Check 1: Streaming
    print(f"\n[STREAMING] Registos analisados: {len(df_stream)}")
    # Verifica quantas linhas têm preço nulo dentro do JSON
    nulos_stream = df_stream['price'].isnull().sum()
    print(f" > Campos 'price' em falta: {nulos_stream}")
    
    # Check 2: Histórico (CSV)
    print(f"\n[HISTÓRICO] Registos analisados: {len(df_hist)}")
    # Verifica nulos no CSV
    nulos_hist = df_hist.isnull().sum()
    print(" > Valores nulos por coluna no CSV:")
    print(nulos_hist[nulos_hist > 0])
    
    # Check 3: Check de Consistência (Preços negativos ou zeros)
    df_hist['price_eur'] = pd.to_numeric(df_hist['price_eur'], errors='coerce')
    inv_hist = (df_hist['price_eur'] <= 0).sum()
    print(f" > Registos históricos com preço <= 0: {inv_hist}")

    print("\n" + "=" * 40)
    if nulos_stream > 0 or inv_hist > 0:
        print(" STATUS: ALERTAS DETETADOS na Bronze!")
        print(" Dica: A tua Silver precisa de filtros robustos (dropna, fillna, etc).")
    else:
        print(" STATUS: Dados da Bronze estão consistentes.")

except Exception as e:
    print(f" Erro no Profiling: {e}")