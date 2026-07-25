"""
=============================================================================
 DATATHON POSTECH - FASE 5 | Passos Mágicos
 MÓDULO 3b - TREINO + EXPORTAÇÃO DO MODELO PARA O STREAMLIT (deploy)
=============================================================================

Contexto
--------
O `model_risco_defasagem.py` treina o pipeline 100% em PySpark ML (requisito do
case). Para o **deploy no Streamlit Community Cloud**, porém, carregar um
PipelineModel Spark exigiria Java + Spark no servidor — inviável/pesado.

Por isso, seguindo a diretriz do projeto ("conversão controlada para
Pandas/Scikit-Learn apenas no estágio FINAL do modelo/Streamlit se necessário"),
este script:
  1. Faz a **engenharia de features em PySpark** (mesma lógica do Módulo 3);
  2. Converte o dataset final para pandas (`toPandas`) — estágio final;
  3. Treina RandomForest/GradientBoosting (scikit-learn);
  4. Avalia (ROC-AUC, PR-AUC, F1, precision, recall, matriz de confusão);
  5. **Exporta um .pkl leve** (modelo + imputer + lista de features) que o
     app Streamlit carrega sem depender de Spark.

Saídas
------
models/modelo_risco_defasagem.pkl
data/processed/metrics_risco.json
=============================================================================
"""
from __future__ import annotations
import os, json, pickle
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.model_selection import train_test_split
from sklearn.impute import SimpleImputer
from sklearn.metrics import (roc_auc_score, average_precision_score, f1_score,
    precision_score, recall_score, accuracy_score, confusion_matrix)

OUT_DIR = os.environ.get("PEDE_OUT_DIR", "data/processed")
PANEL = os.path.join(OUT_DIR, "pede_painel_longo.parquet")
MODEL_PKL = os.path.join("models", "modelo_risco_defasagem.pkl")

# Deve casar com model_risco_defasagem.py (mesmas features)
LAG_SRC = ["INDE", "IDA", "IEG", "DEFASAGEM"]
BASE = ["INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPV", "DEFASAGEM"]
CTX = ["IDADE", "ANOS_PM", "FASE_NIVEL", "PEDRA_ORD"]


def features_from_spark() -> pd.DataFrame:
    """Engenharia de features em PySpark; retorna pandas (estágio final)."""
    import sys
    sys.path.insert(0, os.path.dirname(__file__))
    from data_ingestion import get_spark
    from model_risco_defasagem import build_features, feature_columns
    spark = get_spark(); spark.sparkContext.setLogLevel("ERROR")
    d = build_features(spark.read.parquet(PANEL))
    pdf = d.select("ID_ALUNO_ANO", "ANO", "label", "GENERO", *feature_columns()).toPandas()
    spark.stop()
    return pdf


def features_from_pandas() -> pd.DataFrame:
    """Fallback sem Spark: replica a mesma engenharia de features em pandas.
    Útil quando Spark não está disponível no ambiente de treino."""
    df = pd.read_parquet(PANEL).sort_values(["RA", "ANO"])
    g = df.groupby("RA")
    df["DEF_next"] = g["DEFASADO"].shift(-1)
    for c in LAG_SRC:
        df[f"{c}_lag"] = g[c].shift(1)
        df[f"d_{c}"] = df[c] - df[f"{c}_lag"]
        df[f"{c}_mm"] = g[c].transform(lambda s: s.expanding().mean())
    d = df[df["DEF_next"].notna()].copy()
    d["label"] = d["DEF_next"].astype(int)
    return d


def build_matrix(pdf: pd.DataFrame):
    lag = [f"{c}_lag" for c in LAG_SRC]
    delta = [f"d_{c}" for c in LAG_SRC]
    mm = [f"{c}_mm" for c in LAG_SRC]
    pdf = pdf.copy()
    pdf["GEN_F"] = (pdf["GENERO"] == "F").astype(int)
    feats = BASE + CTX + lag + delta + mm + ["GEN_F"]
    X = pdf[feats].astype(float)
    y = pdf["label"].astype(int).values
    return X, y, feats


def report(model, Xte, yte, name):
    pr = model.predict(Xte); pp = model.predict_proba(Xte)[:, 1]
    cm = confusion_matrix(yte, pr)
    return {"modelo": name,
            "ROC_AUC": round(roc_auc_score(yte, pp), 4),
            "PR_AUC": round(average_precision_score(yte, pp), 4),
            "F1": round(f1_score(yte, pr), 4),
            "precision": round(precision_score(yte, pr), 4),
            "recall": round(recall_score(yte, pr), 4),
            "accuracy": round(accuracy_score(yte, pr), 4),
            "matriz_confusao": {"TN": int(cm[0, 0]), "FP": int(cm[0, 1]),
                                 "FN": int(cm[1, 0]), "TP": int(cm[1, 1])}}


def main(use_spark: bool = False):
    pdf = features_from_spark() if use_spark else features_from_pandas()
    X, y, feats = build_matrix(pdf)

    imp = SimpleImputer(strategy="median")
    Xi = imp.fit_transform(X)
    Xtr, Xte, ytr, yte = train_test_split(Xi, y, test_size=0.2,
                                          random_state=42, stratify=y)

    models = {
        "RandomForest": RandomForestClassifier(
            n_estimators=300, max_depth=7, random_state=42, class_weight="balanced"),
        "GradientBoosting": GradientBoostingClassifier(
            n_estimators=200, max_depth=3, random_state=42),
    }
    res, fitted = [], {}
    for name, m in models.items():
        m.fit(Xtr, ytr); fitted[name] = m
        r = report(m, Xte, yte, name); res.append(r)
        print(json.dumps(r, ensure_ascii=False))

    best = max(res, key=lambda r: r["ROC_AUC"])
    bm = fitted[best["modelo"]]
    fi = sorted(zip(feats, bm.feature_importances_), key=lambda x: -x[1])[:10]
    print(f"\n[MELHOR] {best['modelo']} | ROC-AUC={best['ROC_AUC']}")
    print("Top features:", [(c, round(float(v), 3)) for c, v in fi])

    os.makedirs("models", exist_ok=True)
    pickle.dump({"model": bm, "imputer": imp, "features": feats, "metrics": best},
                open(MODEL_PKL, "wb"))
    json.dump({"melhor": best["modelo"], "resultados": res,
               "top_features": [(c, round(float(v), 4)) for c, v in fi]},
              open(os.path.join(OUT_DIR, "metrics_risco.json"), "w"),
              indent=2, ensure_ascii=False)
    print(f"\n[OK] Modelo salvo em {MODEL_PKL}")


if __name__ == "__main__":
    import sys
    main(use_spark="--spark" in sys.argv)
