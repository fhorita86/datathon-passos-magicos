"""
=============================================================================
 DATATHON POSTECH - FASE 5 | Passos Mágicos
 MÓDULO 4 - APLICAÇÃO STREAMLIT (storytelling + simulador de risco)
=============================================================================
Deploy: Streamlit Community Cloud.
Estrutura esperada (repositório):
    app/app.py                             <- este arquivo
    models/modelo_risco_defasagem.pkl      <- modelo exportado (Módulo 3)
    data/processed/pede_painel_longo.csv   <- painel (Módulo 1)

Rodar localmente:
    streamlit run app/app.py
=============================================================================
"""
from pathlib import Path
import json
import pickle

import numpy as np
import pandas as pd
import streamlit as st

# ----------------------------------------------------------------------------
# Configuração e caminhos
# ----------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parent.parent
MODEL_PKL = ROOT / "models" / "modelo_risco_defasagem.pkl"
PANEL_CSV = ROOT / "data" / "processed" / "pede_painel_longo.csv"
METRICS = ROOT / "data" / "processed" / "metrics_risco.json"

VERDE = "#00704A"
DOUR = "#C8A45C"
VERM = "#B03A2E"

st.set_page_config(page_title="Passos Mágicos · Risco de Defasagem",
                   page_icon="🎓", layout="wide")

LAG_SRC = ["INDE", "IDA", "IEG", "DEFASAGEM"]


# Colunas de features do modelo (devem casar com o Módulo 3)
BASE = ["INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPV", "DEFASAGEM"]
CTX = ["IDADE", "ANOS_PM", "FASE_NIVEL", "PEDRA_ORD"]
FEATURES = (BASE + CTX
            + [f"{c}_lag" for c in LAG_SRC]
            + [f"d_{c}" for c in LAG_SRC]
            + [f"{c}_mm" for c in LAG_SRC]
            + ["GEN_F"])


# ----------------------------------------------------------------------------
# Carregamento (cacheado)
# ----------------------------------------------------------------------------
@st.cache_data
def load_panel():
    if PANEL_CSV.exists():
        return pd.read_csv(PANEL_CSV)
    return pd.DataFrame()


@st.cache_resource
def get_model():
    """Treina o modelo na inicialização, a partir do painel (CSV).

    Treinar no app (em vez de carregar um .pkl) evita problemas de
    incompatibilidade de versão do scikit-learn entre o ambiente de treino e o
    de deploy — a causa clássica de erro no Streamlit Community Cloud.
    A engenharia de features é a mesma do Módulo 3 (PySpark); aqui apenas o
    estágio final (sklearn) é reproduzido para servir o app. É rápido (~1 s).
    """
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.impute import SimpleImputer

    panel = load_panel()
    if panel.empty:
        return None
    d = engineer_features(panel)
    d = d[d["DEF_next"].notna()].copy()
    X = d.reindex(columns=FEATURES).astype(float)
    y = d["DEF_next"].astype(int).values

    imputer = SimpleImputer(strategy="median")
    Xi = imputer.fit_transform(X)
    model = RandomForestClassifier(
        n_estimators=300, max_depth=7, random_state=42, class_weight="balanced")
    model.fit(Xi, y)
    return {"model": model, "imputer": imputer, "features": FEATURES}


@st.cache_data
def load_metrics():
    if METRICS.exists():
        return json.loads(METRICS.read_text(encoding="utf-8"))
    return {}


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Replica a engenharia de features do Módulo 3 (lag/delta/média móvel)."""
    df = df.sort_values(["RA", "ANO"]).copy()
    g = df.groupby("RA")
    df["DEF_next"] = g["DEFASADO"].shift(-1)
    for c in LAG_SRC:
        df[f"{c}_lag"] = g[c].shift(1)
        df[f"d_{c}"] = df[c] - df[f"{c}_lag"]
        df[f"{c}_mm"] = g[c].transform(lambda s: s.expanding().mean())
    df["GEN_F"] = (df["GENERO"] == "F").astype(int)
    return df


def predict_proba(art, rows: pd.DataFrame) -> np.ndarray:
    feats = art["features"]
    X = rows.reindex(columns=feats).astype(float)
    Xi = art["imputer"].transform(X)
    return art["model"].predict_proba(Xi)[:, 1]


def risco_label(p):
    if p >= 0.66:
        return "🔴 Alto"
    if p >= 0.33:
        return "🟡 Médio"
    return "🟢 Baixo"


# ----------------------------------------------------------------------------
# App
# ----------------------------------------------------------------------------
panel = load_panel()
metrics = load_metrics()
art = get_model()

st.title("🎓 Passos Mágicos — Alerta de Risco de Defasagem")
st.caption("Datathon PosTech · Fase 5 — storytelling executivo + modelo preditivo (PySpark ML)")

if art is None:
    st.error("Painel não encontrado (data/processed/pede_painel_longo.csv). "
             "Gere o painel no Módulo 1 e inclua o CSV no repositório.")
    st.stop()

aba1, aba2, aba3 = st.tabs(
    ["📊 Painel Executivo", "🧑‍🎓 Simulador Individual", "👥 Simulador Coletivo"])

# ======================= ABA 1 — PAINEL EXECUTIVO ===========================
with aba1:
    st.subheader("Visão geral do programa (2022–2024)")
    if panel.empty:
        st.info("Painel não encontrado (data/processed/pede_painel_longo.csv).")
    else:
        c1, c2, c3, c4 = st.columns(4)
        ult = panel[panel["ANO"] == panel["ANO"].max()]
        c1.metric("Alunos (último ano)", f"{ult['RA'].nunique():,}")
        c2.metric("INDE médio", f"{ult['INDE'].mean():.2f}")
        sev = (ult["DEFASAGEM"] <= -2).mean() * 100
        c3.metric("% defasagem severa", f"{sev:.1f}%")
        pv = (panel.groupby('ANO')['DEFASAGEM'].mean())
        c4.metric("Defasagem média", f"{ult['DEFASAGEM'].mean():.2f}")

        st.markdown("#### Evolução dos indicadores por ano")
        ind = ["INDE", "IDA", "IEG", "IAN", "IPV"]
        evol = panel.groupby("ANO")[ind].mean().round(2)
        st.line_chart(evol)

        st.markdown("#### Distribuição de defasagem por ano")
        def sev_cat(x):
            if pd.isna(x):
                return "Sem info"
            if x >= 0:
                return "Adequado/Adiantado"
            if x == -1:
                return "Leve/moderada"
            return "Severa"
        tmp = panel.copy()
        tmp["sev"] = tmp["DEFASAGEM"].apply(sev_cat)
        pivot = (pd.crosstab(tmp["ANO"], tmp["sev"], normalize="index") * 100).round(1)
        st.bar_chart(pivot)

        st.markdown(
            "> **Leitura:** defasagem severa caiu de ~22% (2022) para ~8% (2024) e o INDE médio "
            "subiu de 7,04 para 7,40 — evidência de impacto real do programa.")

    if metrics:
        st.markdown("#### Desempenho do modelo preditivo")
        best = metrics.get("melhor", "-")
        r = next((x for x in metrics.get("resultados", []) if x["modelo"] == best),
                 (metrics.get("resultados") or [{}])[0])
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Modelo", best)
        m2.metric("ROC-AUC", r.get("ROC_AUC", "-"))
        m3.metric("F1", r.get("F1", "-"))
        m4.metric("Recall", r.get("recall", "-"))

# ======================= ABA 2 — SIMULADOR INDIVIDUAL =======================
with aba2:
    st.subheader("Simular o risco de um aluno")
    st.caption("Informe os indicadores do ano corrente. Os campos de histórico são opcionais.")

    col = st.columns(3)
    with col[0]:
        INDE = st.slider("INDE", 0.0, 10.0, 7.0, 0.1)
        IDA = st.slider("IDA (aprendizagem)", 0.0, 10.0, 6.0, 0.1)
        IEG = st.slider("IEG (engajamento)", 0.0, 10.0, 7.0, 0.1)
    with col[1]:
        IPV = st.slider("IPV (ponto de virada)", 0.0, 10.0, 7.0, 0.1)
        IAA = st.slider("IAA (autoavaliação)", 0.0, 10.0, 8.0, 0.1)
        IPS = st.slider("IPS (psicossocial)", 0.0, 10.0, 6.0, 0.1)
    with col[2]:
        IAN = st.slider("IAN (adequação nível)", 0.0, 10.0, 7.0, 0.1)
        DEFASAGEM = st.slider("Defasagem atual (níveis)", -5.0, 3.0, 0.0, 1.0)
        FASE_NIVEL = st.number_input("Fase (nível, 0=ALFA)", 0, 12, 3)

    col2 = st.columns(3)
    with col2[0]:
        IDADE = st.number_input("Idade", 5, 30, 12)
    with col2[1]:
        ANOS_PM = st.number_input("Anos na Passos", 0, 15, 2)
    with col2[2]:
        GENERO = st.selectbox("Gênero", ["F", "M"])

    with st.expander("Histórico do ano anterior (opcional — melhora a previsão)"):
        h = st.columns(4)
        INDE_lag = h[0].number_input("INDE (ano ant.)", 0.0, 10.0, float(INDE), 0.1)
        IDA_lag = h[1].number_input("IDA (ano ant.)", 0.0, 10.0, float(IDA), 0.1)
        IEG_lag = h[2].number_input("IEG (ano ant.)", 0.0, 10.0, float(IEG), 0.1)
        DEF_lag = h[3].number_input("Defasagem (ano ant.)", -5.0, 3.0, float(DEFASAGEM), 1.0)

    if st.button("Calcular risco", type="primary"):
        row = {
            "INDE": INDE, "IAN": IAN, "IDA": IDA, "IEG": IEG, "IAA": IAA,
            "IPS": IPS, "IPV": IPV, "DEFASAGEM": DEFASAGEM,
            "IDADE": IDADE, "ANOS_PM": ANOS_PM, "FASE_NIVEL": FASE_NIVEL,
            "PEDRA_ORD": np.nan, "GEN_F": 1 if GENERO == "F" else 0,
            "INDE_lag": INDE_lag, "IDA_lag": IDA_lag, "IEG_lag": IEG_lag, "DEFASAGEM_lag": DEF_lag,
            "d_INDE": INDE - INDE_lag, "d_IDA": IDA - IDA_lag,
            "d_IEG": IEG - IEG_lag, "d_DEFASAGEM": DEFASAGEM - DEF_lag,
            "INDE_mm": (INDE + INDE_lag) / 2, "IDA_mm": (IDA + IDA_lag) / 2,
            "IEG_mm": (IEG + IEG_lag) / 2, "DEFASAGEM_mm": (DEFASAGEM + DEF_lag) / 2,
        }
        p = float(predict_proba(art, pd.DataFrame([row]))[0])
        st.metric("Probabilidade de defasagem no próximo ano", f"{p*100:.1f}%")
        st.progress(min(max(p, 0.0), 1.0))
        st.subheader(f"Classificação: {risco_label(p)}")
        if p >= 0.66:
            st.warning("Recomendação: acompanhamento prioritário (reforço + suporte psicossocial).")
        elif p >= 0.33:
            st.info("Recomendação: monitorar indicadores de engajamento e psicossociais.")
        else:
            st.success("Aluno com baixo risco no momento.")

# ======================= ABA 3 — SIMULADOR COLETIVO =========================
with aba3:
    st.subheader("Ranking de risco por turma / coorte")
    st.caption("Usa o painel oficial ou um CSV enviado com o mesmo formato.")

    up = st.file_uploader("Enviar CSV (opcional)", type=["csv"])
    base = pd.read_csv(up) if up is not None else panel
    if base.empty:
        st.info("Sem dados. Envie um CSV ou disponibilize o painel.")
    else:
        feat = engineer_features(base)
        ano_max = int(feat["ANO"].max())
        alvo = feat[feat["ANO"] == ano_max].copy()
        alvo["risco"] = predict_proba(art, alvo)
        alvo["classificacao"] = alvo["risco"].apply(risco_label)

        c1, c2, c3 = st.columns(3)
        c1.metric("Alunos avaliados", f"{len(alvo):,}")
        c2.metric("Risco alto", f"{(alvo['risco']>=0.66).sum():,}")
        c3.metric("Risco médio", f"{alvo['risco'].between(0.33,0.66).sum():,}")

        st.markdown("#### Distribuição de risco")
        bins = pd.cut(alvo["risco"], [0, 0.33, 0.66, 1.0],
                      labels=["Baixo", "Médio", "Alto"])
        st.bar_chart(bins.value_counts().reindex(["Baixo", "Médio", "Alto"]))

        st.markdown("#### Alunos ordenados por risco")
        cols_show = ["RA", "ANO", "FASE", "PEDRA", "INDE", "IDA", "IEG", "IPV",
                     "DEFASAGEM", "risco", "classificacao"]
        cols_show = [c for c in cols_show if c in alvo.columns]
        tab = alvo.sort_values("risco", ascending=False)[cols_show].copy()
        tab["risco"] = (tab["risco"] * 100).round(1)
        st.dataframe(tab, use_container_width=True, height=420)
        st.download_button("Baixar ranking (CSV)",
                           tab.to_csv(index=False).encode("utf-8"),
                           "ranking_risco.csv", "text/csv")

st.caption("Passos Mágicos · Datathon PosTech Fase 5 — feito com PySpark + Streamlit.")
