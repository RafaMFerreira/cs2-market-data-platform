import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
import plotly.express as px

# Configuração da página do Streamlit
st.set_page_config(page_title="CS2 Market Intelligence", layout="wide")

# Conexão direta ao Postgres (Sem cache rígido para garantir dados frescos em tempo real)
def get_connection():
    return create_engine("postgresql+psycopg2://cs2user:cs2pass@localhost:5432/cs2skins")

engine = get_connection()

# Menu Lateral - Estrutura de Navegação da Plataforma
st.sidebar.title("🎮 CS2 Data Platform")
st.sidebar.markdown("---")
aba = st.sidebar.radio(
    "Selecionar Módulo:",
    ["🔍 Profiling & Qualidade (Bronze/Silver)", "📊 Dashboard de Preços (Silver)", "🤖 Modelos de Previsão (Gold)"]
)

# ==========================================================
# MÓDULO 1: PROFILING E AUDITORIA COMPLETA (BRONZE VS SILVER)
# ==========================================================
if aba == "🔍 Profiling & Qualidade (Bronze/Silver)":
    st.title("🔍 Data Profiling & Auditoria de Qualidade")
    st.markdown("Compare a saúde dos dados brutos (Bronze) com os dados limpos, filtrados e deduplicados via CDC (Silver).")
    
    tabela = st.selectbox(
        "Escolha a tabela para auditar:", 
        [
            "Bronze - Preços Streaming (CSFloat)", 
            "Silver - Preços Deduplicados (Skins Mercado)",
            "Bronze - Hype Histórico (Google Trends)",
            "Silver - Hype Sem Duplicados (Trends Limpo)"
        ]
    )
    
    # Mapeamento exato das tabelas no PostgreSQL
    mapeamento = {
        "Bronze - Preços Streaming (CSFloat)": "bronze.raw_csfloat_listings",
        "Silver - Preços Deduplicados (Skins Mercado)": "silver.skins_mercado",
        "Bronze - Hype Histórico (Google Trends)": "bronze.bronze_google_trends",
        "Silver - Hype Sem Duplicados (Trends Limpo)": "silver.google_trends_limpo"
    }
    
    nome_tabela = mapeamento[tabela]
        
    try:
        df = pd.read_sql(f"SELECT * FROM {nome_tabela};", engine)
        
        if df.empty:
            st.warning(f"⚠️ A tabela {nome_tabela} está vazia no Postgres. Garante que as pipelines correram.")
        else:
            # Painel macro de sanidade
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric("Total de Linhas na Tabela", f"{len(df):,}")
            with col2:
                st.metric("Total de Colunas", len(df.columns))
            with col3:
                st.metric("Valores Nulos Totais", int(df.isnull().sum().sum()))
                
            st.markdown("---")
            st.subheader("📋 Relatório de Sanidade das Colunas")
            
            profiling_data = []
            for col in df.columns:
                nulos = df[col].isnull().sum()
                pct_nulos = (nulos / len(df)) * 100
                profiling_data.append({
                    "Coluna": col,
                    "Tipo de Dado": str(df[col].dtype),
                    "Valores Únicos": df[col].nunique(),
                    "Qtd Nulos": int(nulos),
                    "Percentagem Nulos (%)": f"{pct_nulos:.2f}%"
                })
            st.dataframe(pd.DataFrame(profiling_data), use_container_width=True)
            
            st.markdown("---")
            st.subheader("📊 Distribuição das Variáveis")
            
            # Renderização dinâmica dependendo do contexto da tabela (Preços vs Hype)
            if "price_eur" in df.columns:
                col_esquerd, col_direit = st.columns(2)
                with col_esquerd:
                    fig_preco = px.histogram(df, x="price_eur", nbins=30, title="Frequência de Preços (Distorção por Heavy Tail)")
                    st.plotly_chart(fig_preco, use_container_width=True)
                with col_direit:
                    if "float_value" in df.columns and df["float_value"].notnull().any():
                        fig_float = px.box(df, y="float_value", title="Dispersão de Wear Float (Densidade de Desgaste)")
                        st.plotly_chart(fig_float, use_container_width=True)
            else:
                # Função interna para limpar o formato de data textual do Google Trends
                def limpar_data_trends(data_str):
                    try:
                        if "–" in str(data_str): parte_inicio = str(data_str).split("–")[0].strip()
                        elif "-" in str(data_str): parte_inicio = str(data_str).split("-")[0].strip()
                        else: parte_inicio = str(data_str).strip()
                        ano = str(data_str).split(",")[-1].strip()
                        data_completa = f"{parte_inicio}, {ano}" if "," not in parte_inicio else parte_inicio
                        return pd.to_datetime(data_completa, errors='coerce')
                    except: return pd.NaT

                df["date_clean"] = df["date"].apply(limpar_data_trends)
                df = df.dropna(subset=["date_clean"]).sort_values("date_clean")
                
                fig_trends = px.line(df, x="date_clean", y="search_interest", title="Interesse de Pesquisa Histórico (Blindado contra duplicações na Silver)")
                st.plotly_chart(fig_trends, use_container_width=True)

    except Exception as e:
        st.error(f"❌ Erro ao ler dados para auditoria: {e}")

# ==========================================================
# MÓDULO 2: DASHBOARD DE PREÇOS (SILVER) - VERSÃO CORRIGIDA
# ==========================================================
elif aba == "📊 Dashboard de Preços (Silver)":
    st.title("📊 Dashboard de Preços — Camada Silver")
    st.markdown("Exibindo métricas robustas após a correção de tipos e deduplicação estrutural.")

    try:
        df_silver = pd.read_sql("SELECT * FROM silver.skins_mercado;", engine)
        
        if df_silver.empty:
            st.warning("⚠️ A tabela Silver está vazia. Corre o 'silver.py' no terminal primeiro.")
        else:
            lista_skins = sorted(df_silver['item_name'].unique())
            skin_selecionada = st.selectbox("🎯 Escolha uma Skin para Analisar:", ["Todas"] + lista_skins)
            
            df_filtrado = df_silver[df_silver['item_name'] == skin_selecionada] if skin_selecionada != "Todas" else df_silver

            # Métricas de topo corrigidas contra distorções
            c1, c2, c3, c4 = st.columns(4)
            with c1: 
                st.metric("Volume de Listings", f"{len(df_filtrado):,}")
            with c2: 
                st.metric("Preço Mínimo", f"{df_filtrado['price_eur'].min():.2f} €")
            with c3: 
                st.metric("Preço Médio", f"{df_filtrado['price_eur'].mean():.2f} €")
            with c4:
                mediana_real = df_filtrado['price_eur'].median()
                st.metric("Mediana Real", f"{mediana_real:.2f} €", help="Mediana central imune a outliers extremos.")

            st.markdown("---")
            
            # Gráfico de Dispersão utilizando as colunas corrigidas
            st.subheader("🎯 Correlação: Preço vs Desgaste (Float)")
            fig_disp = px.scatter(
                df_filtrado, 
                x="float_value", 
                y="price_eur", 
                color="wear_name",
                title=f"Dispersão de Preço por Desgaste - {skin_selecionada}",
                labels={"float_value": "Float Value (Desgaste)", "price_eur": "Preço (€)"}
            )
            st.plotly_chart(fig_disp, use_container_width=True)
            
            st.subheader("📋 Tabela de Dados Estruturada (Camada Silver)")
            st.dataframe(df_filtrado, use_container_width=True)

    except Exception as e:
        st.error(f"❌ Erro ao renderizar o Dashboard: {e}")

# ==========================================================
# MÓDULO 3: PREVISÕES (GOLD) - PRÓXIMA ETAPA
# ==========================================================
elif aba == "🤖 Modelos de Previsão (Gold)":
    st.title("🤖 Previsão de Tendências (Camada Gold)")
    st.info("🔒 Módulo em Desenvolvimento. Com os dados da Silver agora perfeitamente estabilizados por chaves exclusivas, sem anomalias de cardinalidade e enriquecidos com Log-Transform, estamos prontos para acoplar o modelo de Machine Learning. Na próxima fase, o algoritmo vai cruzar as variações do Índice de Hype do Google Trends com as linhas temporais de preço para disparar sinais automáticos de Buy/Sell.")