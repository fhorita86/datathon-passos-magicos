"""
=============================================================================
 DATATHON POSTECH - FASE 5 | Case Associação Passos Mágicos
 MÓDULO 3 - MODELO PREDITIVO DE RISCO DE DEFASAGEM (PySpark ML)
=============================================================================

Objetivo
--------
Prever a **probabilidade de um aluno estar defasado no ANO SEGUINTE**
(alerta precoce), a partir dos indicadores do ano corrente + variação
histórica. Isto operacionaliza os achados das perguntas Q5 e Q9 do Módulo 2.

Definição do alvo (label)
-------------------------
    DEF_next = 1  se DEFASADO no ano t+1  (DEFASAGEM_{t+1} < 0)
             = 0  caso contrário
Cada linha de treino é um par (aluno, ano t) que possui observação em t+1.

Feature Engineering (janelas temporais por aluno)
-------------------------------------------------
- Indicadores do ano corrente: INDE, IAN, IDA, IEG, IAA, IPS, IPV, DEFASAGEM
- Contexto: IDADE, ANOS_PM, FASE_NIVEL, PEDRA_ORD, GENERO
- Lag (t-1):  *_lag         -> nível do ano anterior
- Delta:      d_*           -> variação (corrente - anterior)
- Média móvel:*_mm          -> média histórica do aluno até t
IPP é EXCLUÍDO: a base de 2022 não possui IPP, logo ele é 100% nulo no
conjunto de treino do split temporal (2022->2023) e não traz sinal.

Sem vazamento (leakage): o alvo é do ano t+1; todas as features são de t ou
anteriores. Usar DEFASAGEM/IAN de t para prever defasagem em t+1 é legítimo
(estado atual prevendo estado futuro) — inclusive é o sinal mais útil.

Split
-----
ESTRATIFICADO 80/20 por classe (label), com semente fixa.
Motivo: a base tem apenas 3 anos e 2021 não existe no dataset, então as
features de lag/delta só têm valor nas transições com origem 2023 (que possuem
2022 como ano anterior). Um split estritamente temporal (treinar em 2022->2023)
zeraria todas as features de histórico no treino. O split estratificado
preserva a engenharia de features temporais e mantém o balanceamento de classes.
(O case admite explicitamente separação "temporal/estratificada".)

Saídas
------
models/pipeline_risco_defasagem/   (PipelineModel Spark salvo)
data/processed/metrics_risco.json  (métricas de avaliação)
=============================================================================
"""
from __future__ import annotations
import os, json
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer, OneHotEncoder, VectorAssembler, Imputer, StandardScaler
)
from pyspark.ml.classification import RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator, MulticlassClassificationEvaluator
)

OUT_DIR = os.environ.get("PEDE_OUT_DIR", "data/processed")
PANEL = os.path.join(OUT_DIR, "pede_painel_longo.parquet")
MODEL_DIR = os.environ.get("PEDE_MODEL_DIR", "models")

BASE_NUM = ["INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPV", "DEFASAGEM"]
CONTEXT_NUM = ["IDADE", "ANOS_PM", "FASE_NIVEL", "PEDRA_ORD"]
LAG_SRC = ["INDE", "IDA", "IEG", "DEFASAGEM"]  # geram *_lag, d_*, *_mm
CAT_COLS = ["GENERO"]


def get_spark():
    return (SparkSession.builder.appName("PassosMagicos-ML")
            .master("local[*]").config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())


# -----------------------------------------------------------------------------
# 1. FEATURE ENGINEERING (PySpark Window)
# -----------------------------------------------------------------------------
def build_features(p: DataFrame) -> DataFrame:
    w = Window.partitionBy("RA").orderBy("ANO")
    w_all = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    d = p
    # Alvo: defasado no próximo ano
    d = d.withColumn("DEF_next", F.lead("DEFASADO").over(w))

    # Lag, delta e média móvel para indicadores-chave
    for c in LAG_SRC:
        d = d.withColumn(f"{c}_lag", F.lag(c).over(w))
        d = d.withColumn(f"d_{c}", F.col(c) - F.col(f"{c}_lag"))
        d = d.withColumn(f"{c}_mm", F.avg(c).over(w_all))

    # Mantém apenas linhas que têm alvo (existe ano t+1 para o aluno)
    d = d.filter(F.col("DEF_next").isNotNull())
    d = d.withColumn("label", F.col("DEF_next").cast("double"))
    return d


def feature_columns() -> list[str]:
    lag_cols = [f"{c}_lag" for c in LAG_SRC]
    delta_cols = [f"d_{c}" for c in LAG_SRC]
    mm_cols = [f"{c}_mm" for c in LAG_SRC]
    return BASE_NUM + CONTEXT_NUM + lag_cols + delta_cols + mm_cols


# -----------------------------------------------------------------------------
# 2. PIPELINE PySpark ML
# -----------------------------------------------------------------------------
def build_pipeline(classifier) -> Pipeline:
    num_cols = feature_columns()

    # Imputação de nulos numéricos pela mediana (robusta a outliers).
    num_imp = [f"{c}_imp" for c in num_cols]
    imputer = Imputer(inputCols=num_cols, outputCols=num_imp, strategy="median")

    # Categóricas: índice + one-hot (handleInvalid=keep para categorias novas).
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
           for c in CAT_COLS]
    ohe = OneHotEncoder(inputCols=[f"{c}_idx" for c in CAT_COLS],
                        outputCols=[f"{c}_oh" for c in CAT_COLS],
                        handleInvalid="keep")

    assembler = VectorAssembler(
        inputCols=num_imp + [f"{c}_oh" for c in CAT_COLS],
        outputCol="features_raw", handleInvalid="keep")

    # Normalização (importa p/ modelos lineares; inofensiva p/ árvores).
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)

    return Pipeline(stages=idx + [imputer, ohe, assembler, scaler, classifier])


# -----------------------------------------------------------------------------
# 3. AVALIAÇÃO
# -----------------------------------------------------------------------------
def evaluate(model, test: DataFrame, name: str) -> dict:
    pred = model.transform(test)
    auc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC").evaluate(pred)
    pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR").evaluate(pred)
    f1 = MulticlassClassificationEvaluator(labelCol="label", metricName="f1").evaluate(pred)
    prec = MulticlassClassificationEvaluator(labelCol="label", metricName="weightedPrecision").evaluate(pred)
    rec = MulticlassClassificationEvaluator(labelCol="label", metricName="weightedRecall").evaluate(pred)
    acc = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy").evaluate(pred)

    # Matriz de confusão
    cm = (pred.groupBy("label", "prediction").count()
              .orderBy("label", "prediction").collect())
    cm_dict = {f"real{int(r['label'])}_pred{int(r['prediction'])}": r["count"] for r in cm}

    m = {"modelo": name, "ROC_AUC": round(auc, 4), "PR_AUC": round(pr, 4),
         "F1": round(f1, 4), "precision": round(prec, 4), "recall": round(rec, 4),
         "accuracy": round(acc, 4), "matriz_confusao": cm_dict}
    return m


# -----------------------------------------------------------------------------
# 4. MAIN
# -----------------------------------------------------------------------------
def main():
    spark = get_spark(); spark.sparkContext.setLogLevel("ERROR")
    p = spark.read.parquet(PANEL)
    d = build_features(p).cache()

    # Split estratificado 80/20 por classe (ver docstring p/ justificativa)
    train = d.stat.sampleBy("label", {0.0: 0.8, 1.0: 0.8}, seed=42)
    test = d.join(train.select("ID_ALUNO_ANO"), "ID_ALUNO_ANO", "left_anti")
    print(f"Treino: {train.count()} | Teste: {test.count()}")
    print("Balanceamento treino:"); train.groupBy("label").count().show()

    candidates = {
        "RandomForest": RandomForestClassifier(
            labelCol="label", featuresCol="features",
            numTrees=200, maxDepth=6, seed=42),
        "GBT": GBTClassifier(
            labelCol="label", featuresCol="features",
            maxIter=80, maxDepth=4, seed=42),
    }

    results, fitted = [], {}
    for name, clf in candidates.items():
        print(f"\n>> Treinando {name}...")
        model = build_pipeline(clf).fit(train)
        m = evaluate(model, test, name)
        fitted[name] = model
        results.append(m)
        print(json.dumps(m, indent=2, ensure_ascii=False))

    # Seleciona melhor por ROC-AUC
    best = max(results, key=lambda r: r["ROC_AUC"])
    best_name = best["modelo"]
    print(f"\n[MELHOR MODELO] {best_name} (ROC-AUC={best['ROC_AUC']})")

    # Importância de variáveis (se árvore)
    try:
        stages = fitted[best_name].stages
        clf_model = stages[-1]
        imp = clf_model.featureImportances
        cols = feature_columns()  # ordem aproximada (antes do one-hot cat)
        pairs = sorted(zip(cols, list(imp)[:len(cols)]), key=lambda x: -x[1])[:10]
        print("\nTop features (importância):")
        for c, v in pairs:
            print(f"  {c:14s} {v:.4f}")
    except Exception as e:
        print("Importância indisponível:", e)

    # Persistência
    os.makedirs(MODEL_DIR, exist_ok=True)
    model_path = os.path.join(MODEL_DIR, "pipeline_risco_defasagem")
    fitted[best_name].write().overwrite().save(model_path)
    with open(os.path.join(OUT_DIR, "metrics_risco.json"), "w", encoding="utf-8") as f:
        json.dump({"melhor": best_name, "resultados": results}, f, indent=2, ensure_ascii=False)
    print(f"\n[OK] Modelo salvo em: {model_path}")
    spark.stop()


if __name__ == "__main__":
    main()
