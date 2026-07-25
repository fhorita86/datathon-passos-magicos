"""
=============================================================================
 DATATHON POSTECH - FASE 5 | Case Associação Passos Mágicos
 MÓDULO 2 - ANÁLISE & STORYTELLING (PySpark) — respostas às 11 perguntas
=============================================================================

Lê o painel longitudinal gerado no Módulo 1 e responde, com agregações
100% PySpark, às 11 perguntas de negócio do case. Cada função `q1..q11`
retorna (e opcionalmente salva) as tabelas que sustentam o storytelling.

Entrada : data/processed/pede_painel_longo.parquet
Saída   : data/processed/insights/<pergunta>.csv  (uma pasta por resposta)

Uso:
    export PEDE_OUT_DIR=data/processed
    python src/analysis_storytelling.py
=============================================================================
"""
from __future__ import annotations
import os
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

OUT_DIR = os.environ.get("PEDE_OUT_DIR", "data/processed")
PANEL = os.path.join(OUT_DIR, "pede_painel_longo.parquet")
INSIGHTS = os.path.join(OUT_DIR, "insights")

IND = ["INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPP", "IPV"]


def get_spark():
    return (
        SparkSession.builder.appName("PassosMagicos-Analise")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def _save(df: DataFrame, name: str) -> DataFrame:
    """Salva um CSV único e legível de cada insight (base pequena)."""
    path = os.path.join(INSIGHTS, name)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)
    return df


# -----------------------------------------------------------------------------
# Q1. Adequação do nível (IAN): perfil de defasagem e evolução temporal.
# -----------------------------------------------------------------------------
def q1_defasagem(p: DataFrame) -> DataFrame:
    # Severidade a partir da DEFASAGEM (nº de níveis abaixo do ideal).
    sev = (
        F.when(F.col("DEFASAGEM") >= 0, F.lit("Adequado/Adiantado"))
         .when(F.col("DEFASAGEM") == -1, F.lit("Defasagem leve/moderada"))
         .when(F.col("DEFASAGEM") <= -2, F.lit("Defasagem severa"))
         .otherwise(F.lit("Sem informação"))
    )
    df = (
        p.withColumn("SEVERIDADE", sev)
         .groupBy("ANO", "SEVERIDADE").count()
         .withColumn("pct", F.round(F.col("count") /
                     F.sum("count").over(Window.partitionBy("ANO")) * 100, 1))
         .orderBy("ANO", "SEVERIDADE")
    )
    return _save(df, "q1_defasagem_por_ano")


# -----------------------------------------------------------------------------
# Q2. Desempenho acadêmico (IDA): tendência por fase e ano.
# -----------------------------------------------------------------------------
def q2_ida_tendencia(p: DataFrame) -> DataFrame:
    df = (
        p.groupBy("ANO", "FASE_NIVEL")
         .agg(F.round(F.avg("IDA"), 2).alias("IDA_medio"),
              F.count("*").alias("n"))
         .orderBy("FASE_NIVEL", "ANO")
    )
    return _save(df, "q2_ida_por_fase_ano")


# -----------------------------------------------------------------------------
# Q3. Engajamento (IEG) x desempenho (IDA) e ponto de virada (IPV).
# -----------------------------------------------------------------------------
def q3_engajamento(p: DataFrame) -> DataFrame:
    rows = []
    for y in [None, 2022, 2023, 2024]:
        d = p if y is None else p.filter(F.col("ANO") == y)
        rows.append((
            "Global" if y is None else str(y),
            d.stat.corr("IEG", "IDA"),
            d.stat.corr("IEG", "IPV"),
            d.stat.corr("IEG", "INDE"),
        ))
    spark = p.sparkSession
    df = spark.createDataFrame(rows, ["escopo", "corr_IEG_IDA", "corr_IEG_IPV", "corr_IEG_INDE"])
    df = df.select("escopo",
                   *[F.round(c, 3).alias(c) for c in ["corr_IEG_IDA", "corr_IEG_IPV", "corr_IEG_INDE"]])
    return _save(df, "q3_engajamento_correlacoes")


# -----------------------------------------------------------------------------
# Q4. Autoavaliação (IAA) x desempenho real (IDA) e engajamento (IEG).
# -----------------------------------------------------------------------------
def q4_autoavaliacao(p: DataFrame) -> DataFrame:
    # Gap entre percepção (IAA) e desempenho (IDA): positivo = superestima.
    d = p.withColumn("GAP_IAA_IDA", F.col("IAA") - F.col("IDA"))
    df = (
        d.groupBy("PEDRA")
         .agg(F.round(F.avg("IAA"), 2).alias("IAA_medio"),
              F.round(F.avg("IDA"), 2).alias("IDA_medio"),
              F.round(F.avg("GAP_IAA_IDA"), 2).alias("gap_medio"),
              F.count("*").alias("n"))
         .orderBy("PEDRA")
    )
    return _save(df, "q4_iaa_vs_ida_por_pedra")


# -----------------------------------------------------------------------------
# Q5. Psicossocial (IPS): padrões que antecedem quedas de desempenho.
#     Usa janela temporal por aluno (lag) para relacionar IPS do ano anterior
#     com a variação de IDA no ano seguinte.
# -----------------------------------------------------------------------------
def q5_ips_preditivo(p: DataFrame) -> DataFrame:
    w = Window.partitionBy("RA").orderBy("ANO")
    d = (
        p.withColumn("IPS_ant", F.lag("IPS").over(w))
         .withColumn("IDA_ant", F.lag("IDA").over(w))
         .withColumn("delta_IDA", F.col("IDA") - F.col("IDA_ant"))
         .filter(F.col("IPS_ant").isNotNull() & F.col("delta_IDA").isNotNull())
    )
    # Faixa de IPS do ano anterior -> queda média de IDA no ano seguinte.
    faixa = (
        F.when(F.col("IPS_ant") < 5, "IPS baixo (<5)")
         .when(F.col("IPS_ant") < 7, "IPS médio (5-7)")
         .otherwise("IPS alto (>=7)")
    )
    df = (
        d.withColumn("faixa_IPS_ant", faixa)
         .groupBy("faixa_IPS_ant")
         .agg(F.round(F.avg("delta_IDA"), 3).alias("delta_IDA_medio"),
              F.round(F.avg((F.col("delta_IDA") < 0).cast("double")) * 100, 1).alias("pct_com_queda"),
              F.count("*").alias("n"))
         .orderBy("faixa_IPS_ant")
    )
    return _save(df, "q5_ips_antecede_queda")


# -----------------------------------------------------------------------------
# Q6. Psicopedagógico (IPP) x adequação de nível (IAN).
# -----------------------------------------------------------------------------
def q6_ipp_vs_ian(p: DataFrame) -> DataFrame:
    d = p.filter(F.col("IPP").isNotNull())
    df = (
        d.withColumn("faixa_IPP",
                     F.when(F.col("IPP") < 5, "IPP baixo (<5)")
                      .when(F.col("IPP") < 7, "IPP médio (5-7)")
                      .otherwise("IPP alto (>=7)"))
         .groupBy("faixa_IPP")
         .agg(F.round(F.avg("IAN"), 2).alias("IAN_medio"),
              F.round(F.avg("DEFASAGEM"), 2).alias("defasagem_media"),
              F.count("*").alias("n"))
         .orderBy("faixa_IPP")
    )
    return _save(df, "q6_ipp_vs_ian")


# -----------------------------------------------------------------------------
# Q7. Ponto de virada (IPV): fatores que mais o influenciam.
#     Ranking de correlações do IPV com os demais indicadores.
# -----------------------------------------------------------------------------
def q7_ipv_fatores(p: DataFrame) -> DataFrame:
    rows = [(c, p.stat.corr("IPV", c)) for c in ["IEG", "IDA", "IPS", "IPP", "IAA", "IAN"]]
    spark = p.sparkSession
    df = (spark.createDataFrame(rows, ["fator", "corr_com_IPV"])
                .withColumn("corr_com_IPV", F.round("corr_com_IPV", 3))
                .orderBy(F.desc("corr_com_IPV")))
    return _save(df, "q7_ipv_fatores")


# -----------------------------------------------------------------------------
# Q8. Multidimensionalidade: qual combinação eleva mais o INDE.
#     Regressão linear (PySpark ML) do INDE sobre IDA+IEG+IPS+IPP -> coeficientes.
# -----------------------------------------------------------------------------
def q8_multidimensional(p: DataFrame) -> DataFrame:
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression
    feats = ["IDA", "IEG", "IPS", "IPP"]
    d = p.select("INDE", *feats).dropna()
    va = VectorAssembler(inputCols=feats, outputCol="features")
    model = LinearRegression(featuresCol="features", labelCol="INDE").fit(va.transform(d))
    spark = p.sparkSession
    rows = list(zip(feats, [float(c) for c in model.coefficients]))
    df = (spark.createDataFrame(rows, ["indicador", "coeficiente_no_INDE"])
                .withColumn("coeficiente_no_INDE", F.round("coeficiente_no_INDE", 4))
                .orderBy(F.desc("coeficiente_no_INDE")))
    print(f"[Q8] R2={model.summary.r2:.3f} | intercepto={model.intercept:.3f}")
    return _save(df, "q8_pesos_INDE")


# -----------------------------------------------------------------------------
# Q9. Risco (setup ML): perfil de quem entra em defasagem no ano seguinte.
# -----------------------------------------------------------------------------
def q9_risco_perfil(p: DataFrame) -> DataFrame:
    w = Window.partitionBy("RA").orderBy("ANO")
    d = (
        p.withColumn("DEFASADO_prox", F.lead("DEFASADO").over(w))
         .filter(F.col("DEFASADO_prox").isNotNull() & (F.col("DEFASADO") == 0))
    )  # alunos hoje adequados; viram defasados no próximo ano?
    df = (
        d.groupBy("DEFASADO_prox")
         .agg(*[F.round(F.avg(c), 2).alias(f"{c}_medio") for c in ["IDA", "IEG", "IPS", "IPP", "IPV"]],
              F.count("*").alias("n"))
         .orderBy("DEFASADO_prox")
    )
    return _save(df, "q9_perfil_risco")


# -----------------------------------------------------------------------------
# Q10. Efetividade do programa: evolução por pedra e indicadores ao longo do ciclo.
# -----------------------------------------------------------------------------
def q10_efetividade(p: DataFrame) -> DataFrame:
    df = (
        p.groupBy("ANO")
         .agg(F.round(F.avg("INDE"), 2).alias("INDE_medio"),
              F.round(F.avg("DEFASAGEM"), 2).alias("defasagem_media"),
              F.round(F.avg((F.col("PEDRA_ORD") >= 3).cast("double")) * 100, 1).alias("pct_ametista_ou_topazio"),
              F.round(F.avg("IDA"), 2).alias("IDA"), F.round(F.avg("IEG"), 2).alias("IEG"),
              F.count("*").alias("n"))
         .orderBy("ANO")
    )
    return _save(df, "q10_efetividade_por_ano")


# -----------------------------------------------------------------------------
# Q11. Insight criativo: evolução individual (alunos com os 3 anos) — quem
#      mais avançou de pedra e a taxa de "ascensão" do programa.
# -----------------------------------------------------------------------------
def q11_evolucao_individual(p: DataFrame) -> DataFrame:
    tres = (p.groupBy("RA").agg(F.countDistinct("ANO").alias("anos"))
             .filter("anos = 3").select("RA"))
    d = p.join(tres, "RA")
    w = Window.partitionBy("RA").orderBy("ANO")
    d = (d.withColumn("pedra_ini", F.first("PEDRA_ORD").over(w))
          .withColumn("pedra_fim", F.last("PEDRA_ORD").over(
              w.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))))
    ev = d.select("RA", "pedra_ini", "pedra_fim").distinct().dropna()
    ev = ev.withColumn("evolucao",
                       F.when(F.col("pedra_fim") > F.col("pedra_ini"), "Subiu")
                        .when(F.col("pedra_fim") < F.col("pedra_ini"), "Caiu")
                        .otherwise("Manteve"))
    df = (ev.groupBy("evolucao").count()
            .withColumn("pct", F.round(F.col("count") / F.sum("count").over(Window.partitionBy()) * 100, 1))
            .orderBy(F.desc("count")))
    return _save(df, "q11_evolucao_pedra")


def main():
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    p = spark.read.parquet(PANEL).cache()
    os.makedirs(INSIGHTS, exist_ok=True)

    funcs = [q1_defasagem, q2_ida_tendencia, q3_engajamento, q4_autoavaliacao,
             q5_ips_preditivo, q6_ipp_vs_ian, q7_ipv_fatores, q8_multidimensional,
             q9_risco_perfil, q10_efetividade, q11_evolucao_individual]
    for fn in funcs:
        print(f"\n================ {fn.__name__} ================")
        fn(p).show(20, truncate=False)

    print(f"\n[OK] Insights salvos em: {INSIGHTS}")
    spark.stop()


if __name__ == "__main__":
    main()
