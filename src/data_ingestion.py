"""
=============================================================================
 DATATHON POSTECH - FASE 5 | Case Associação Passos Mágicos
 MÓDULO 1 - INGESTÃO, TRATAMENTO E PADRONIZAÇÃO DE DADOS (PySpark)
=============================================================================

Objetivo
--------
Ler a base "BASE DE DADOS PEDE 2024 - DATATHON.xlsx", que contém TRÊS abas
(PEDE2022, PEDE2023, PEDE2024) com *schemas diferentes* entre si, e produzir
um único painel longitudinal ("painel longo") padronizado, limpo e tipado,
com UMA linha por (aluno, ano).

Por que este passo é o mais importante do projeto?
--------------------------------------------------
Todas as 11 perguntas de negócio e o modelo de ML dependem de comparar o MESMO
aluno ao longo de 2022 -> 2023 -> 2024. Como cada aba nomeia as colunas de forma
diferente ("INDE 22" vs "INDE 2023"), usa gênero em formatos distintos
("Menina" vs "Feminino") e a aba de 2022 NÃO possui a coluna IPP, sem uma
harmonização rigorosa qualquer análise sairia errada.

Tecnologia
----------
Toda a manipulação, limpeza, casting, tratamento de nulos e criação de
identificadores é feita em PySpark (pyspark.sql). O Excel é lido com pandas
APENAS como ponte de leitura (Spark não lê .xlsx nativamente sem pacote extra);
imediatamente convertemos para Spark DataFrame e daí em diante tudo é Spark.

Saídas
------
data/processed/pede_painel_longo.parquet   (formato colunar, para o pipeline ML)
data/processed/pede_painel_longo.csv        (para inspeção rápida / Streamlit)

Autor: Flavio | PosTech Data Analytics
=============================================================================
"""

from __future__ import annotations

import os
import pandas as pd

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


# =============================================================================
# 0. CONFIGURAÇÃO DE CAMINHOS
# =============================================================================
# Ajuste RAW_XLSX para o local do arquivo. No Colab, após montar o Drive ou
# fazer upload, algo como "/content/BASE DE DADOS PEDE 2024 - DATATHON.xlsx".
RAW_XLSX = os.environ.get(
    "PEDE_XLSX_PATH", "data/raw/BASE DE DADOS PEDE 2024 - DATATHON.xlsx"
)
OUT_DIR = os.environ.get("PEDE_OUT_DIR", "data/processed")

SHEETS = ["PEDE2022", "PEDE2023", "PEDE2024"]


# =============================================================================
# 1. SESSÃO SPARK
# =============================================================================
def get_spark(app_name: str = "PassosMagicos-Ingestao") -> SparkSession:
    """Cria (ou recupera) uma SparkSession local, adequada ao Google Colab.

    - spark.sql.shuffle.partitions reduzido: a base é pequena (~3k linhas);
      o default 200 geraria overhead desnecessário.
    - legacy timeParserPolicy: evita erros ao interpretar datas mistas.
    """
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


# =============================================================================
# 2. DICIONÁRIO DE-PARA (a peça central da padronização)
# =============================================================================
# Para cada ano, mapeamos o NOME ORIGINAL da coluna na planilha -> NOME CANÔNICO.
# Só trazemos as colunas que interessam ao case. Colunas ausentes num ano
# (ex.: IPP em 2022) simplesmente não aparecem no mapa e serão preenchidas com
# NULL mais adiante, garantindo que os três anos tenham exatamente o mesmo schema.
COLUMN_MAP = {
    2022: {
        "RA": "RA",
        "Nome": "NOME",
        "Fase": "FASE",
        "Turma": "TURMA",
        "Idade 22": "IDADE",
        "Gênero": "GENERO",
        "Ano ingresso": "ANO_INGRESSO",
        "Instituição de ensino": "INSTITUICAO",
        "Pedra 22": "PEDRA",
        "INDE 22": "INDE",
        "IAA": "IAA",
        "IEG": "IEG",
        "IPS": "IPS",
        "IDA": "IDA",
        # "IPP" NÃO existe na aba de 2022 -> ficará NULL (tratado adiante)
        "IPV": "IPV",
        "IAN": "IAN",
        "Fase ideal": "FASE_IDEAL",
        "Defas": "DEFASAGEM",
        "Atingiu PV": "PONTO_VIRADA",
        "Matem": "NOTA_MAT",
        "Portug": "NOTA_PORT",
        "Inglês": "NOTA_ING",
    },
    2023: {
        "RA": "RA",
        "Nome Anonimizado": "NOME",
        "Fase": "FASE",
        "Turma": "TURMA",
        "Idade": "IDADE",
        "Gênero": "GENERO",
        "Ano ingresso": "ANO_INGRESSO",
        "Instituição de ensino": "INSTITUICAO",
        "Pedra 2023": "PEDRA",
        "INDE 2023": "INDE",
        "IAA": "IAA",
        "IEG": "IEG",
        "IPS": "IPS",
        "IPP": "IPP",
        "IDA": "IDA",
        "IPV": "IPV",
        "IAN": "IAN",
        "Fase Ideal": "FASE_IDEAL",
        "Defasagem": "DEFASAGEM",
        "Atingiu PV": "PONTO_VIRADA",
        "Mat": "NOTA_MAT",
        "Por": "NOTA_PORT",
        "Ing": "NOTA_ING",
    },
    2024: {
        "RA": "RA",
        "Nome Anonimizado": "NOME",
        "Fase": "FASE",
        "Turma": "TURMA",
        "Idade": "IDADE",
        "Gênero": "GENERO",
        "Ano ingresso": "ANO_INGRESSO",
        "Instituição de ensino": "INSTITUICAO",
        "Pedra 2024": "PEDRA",
        "INDE 2024": "INDE",
        "IAA": "IAA",
        "IEG": "IEG",
        "IPS": "IPS",
        "IPP": "IPP",
        "IDA": "IDA",
        "IPV": "IPV",
        "IAN": "IAN",
        "Fase Ideal": "FASE_IDEAL",
        "Defasagem": "DEFASAGEM",
        "Atingiu PV": "PONTO_VIRADA",
        "Mat": "NOTA_MAT",
        "Por": "NOTA_PORT",
        "Ing": "NOTA_ING",
    },
}

# Schema canônico final (ordem das colunas do painel longo).
CANONICAL_COLS = [
    "RA", "NOME", "ANO", "FASE", "FASE_NIVEL", "TURMA", "IDADE", "GENERO",
    "ANO_INGRESSO", "ANOS_PM", "INSTITUICAO", "PEDRA", "PEDRA_ORD",
    "INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPP", "IPV",
    "NOTA_MAT", "NOTA_PORT", "NOTA_ING",
    "FASE_IDEAL", "DEFASAGEM", "PONTO_VIRADA",
]

# Colunas numéricas (indicadores + notas) que serão convertidas para double.
NUMERIC_COLS = [
    "INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPP", "IPV",
    "NOTA_MAT", "NOTA_PORT", "NOTA_ING", "DEFASAGEM",
]


# =============================================================================
# 3. LEITURA DAS ABAS (pandas como ponte) -> SPARK
# =============================================================================
def read_sheet_to_spark(spark: SparkSession, path: str, sheet: str) -> DataFrame:
    """Lê uma aba do Excel e devolve um Spark DataFrame *bruto* (tudo string).

    Forçamos dtype=str na leitura para não deixar o pandas "adivinhar" tipos de
    forma inconsistente entre anos (ex.: RA como int em um ano e float em outro).
    A tipagem correta é responsabilidade do PySpark, mais adiante.
    """
    pdf = pd.read_excel(path, sheet_name=sheet, dtype=str)
    # pandas cria nomes duplicados como "Destaque IPV.1"; como selecionamos só
    # colunas mapeadas, esses duplicados são naturalmente descartados.
    pdf.columns = [str(c).strip() for c in pdf.columns]
    pdf = pdf.astype(object).where(pd.notnull(pdf), None)  # NaN -> None (NULL no Spark)

    # Schema explícito: TODAS as colunas como StringType. Sem isso, o Spark
    # tenta inferir o tipo e falha quando uma coluna está inteira vazia (NULL).
    # A tipagem definitiva (double/int) é feita depois, dentro do PySpark.
    schema = StructType([StructField(c, StringType(), True) for c in pdf.columns])
    rows = pdf.to_dict("records")
    return spark.createDataFrame(rows, schema=schema)


# =============================================================================
# 4. PADRONIZAÇÃO DE UMA ABA PARA O SCHEMA CANÔNICO
# =============================================================================
def standardize_year(df_raw: DataFrame, year: int) -> DataFrame:
    """Recebe a aba bruta de um ano e devolve no schema canônico, tipado e limpo."""
    mapping = COLUMN_MAP[year]

    # 4.1 Seleciona e renomeia apenas as colunas de interesse.
    present = [c for c in mapping.keys() if c in df_raw.columns]
    df = df_raw.select([F.col(f"`{c}`").alias(mapping[c]) for c in present])

    # 4.2 Cria colunas canônicas ausentes neste ano (ex.: IPP em 2022) como NULL.
    for canon in set(mapping.values()):
        if canon not in df.columns:
            df = df.withColumn(canon, F.lit(None))

    # 4.3 Coluna de ano (chave temporal do painel).
    df = df.withColumn("ANO", F.lit(year).cast(IntegerType()))

    # 4.4 Limpeza de strings numéricas: troca vírgula decimal por ponto e
    #     remove espaços, depois converte para double. Robusto a formatos mistos.
    for c in NUMERIC_COLS:
        if c in df.columns:
            cleaned = F.regexp_replace(F.trim(F.col(c)), ",", ".")
            cleaned = F.regexp_replace(cleaned, "[^0-9.\\-]", "")
            df = df.withColumn(
                c,
                F.when(cleaned.isin("", "-", "."), None).otherwise(cleaned).cast(DoubleType()),
            )

    # 4.5 IDADE e ANO_INGRESSO -> inteiro (chegam como "19.0", "2016.0").
    for c in ["IDADE", "ANO_INGRESSO"]:
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast(DoubleType()).cast(IntegerType()))

    # 4.6 Padroniza GÊNERO: {Menina, Feminino, F} -> "F" ; {Menino, Masculino, M} -> "M".
    g = F.lower(F.trim(F.col("GENERO")))
    df = df.withColumn(
        "GENERO",
        F.when(g.startswith("men") & (~g.startswith("menin")), F.lit("M"))  # segurança
         .when(g.isin("menina", "feminino", "f"), F.lit("F"))
         .when(g.isin("menino", "masculino", "m"), F.lit("M"))
         .otherwise(F.lit(None)),
    )

    # 4.7 Padroniza PONTO_VIRADA (booleano de negócio): "Sim"->1, "Não"->0.
    pv = F.lower(F.trim(F.col("PONTO_VIRADA")))
    df = df.withColumn(
        "PONTO_VIRADA",
        F.when(pv.isin("sim", "atingiu", "1", "true"), F.lit(1))
         .when(pv.isin("não", "nao", "0", "false"), F.lit(0))
         .otherwise(F.lit(None)).cast(IntegerType()),
    )

    # 4.8 FASE_NIVEL: extrai o nível numérico da fase de forma comparável entre anos.
    #     2022 usa "7"; 2023/2024 usam "ALFA" (educação infantil) ou números.
    #     Convencionamos ALFA = 0 e demais = número presente na string.
    fase_str = F.upper(F.trim(F.col("FASE").cast("string")))
    fase_num = F.regexp_extract(fase_str, "(\\d+)", 1)
    df = df.withColumn(
        "FASE_NIVEL",
        F.when(fase_str.contains("ALFA"), F.lit(0))
         .when(fase_num == "", None)
         .otherwise(fase_num.cast(IntegerType())),
    )

    # 4.9 ANOS_PM (tempo de casa) = ano da pesquisa - ano de ingresso.
    df = df.withColumn(
        "ANOS_PM",
        F.when(F.col("ANO_INGRESSO").isNotNull(), F.col("ANO") - F.col("ANO_INGRESSO"))
         .otherwise(F.lit(None)).cast(IntegerType()),
    )

    # 4.10 Normaliza PEDRA (classificação por faixa de INDE). Corrige a
    #      inconsistência de acento entre anos ("Agata" 2023/24 vs "Ágata" 2022)
    #      e trata rótulos não-pedra ("Incluir") como categoria própria.
    pedra = F.initcap(F.trim(F.col("PEDRA").cast("string")))
    df = df.withColumn(
        "PEDRA",
        F.when(pedra.isin("Agata", "Ágata"), F.lit("Ágata"))
         .when(pedra.isin("", "Nan", "None"), None)
         .otherwise(pedra),
    )
    # 4.10b PEDRA_ORD: ordinal p/ análises (Quartzo<Ágata<Ametista<Topázio).
    df = df.withColumn(
        "PEDRA_ORD",
        F.when(F.col("PEDRA") == "Quartzo", 1)
         .when(F.col("PEDRA") == "Ágata", 2)
         .when(F.col("PEDRA") == "Ametista", 3)
         .when(F.col("PEDRA") == "Topázio", 4)
         .otherwise(F.lit(None)).cast(IntegerType()),
    )

    # 4.11 Reordena para o schema canônico (cria como NULL o que faltar).
    for c in CANONICAL_COLS:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None))
    return df.select(*CANONICAL_COLS)


# =============================================================================
# 5. UNIÃO DOS TRÊS ANOS + LIMPEZA FINAL / IDENTIFICADOR ÚNICO
# =============================================================================
def build_panel(spark: SparkSession, path: str) -> DataFrame:
    """Orquestra: lê as 3 abas, padroniza, une e faz a limpeza final do painel."""
    frames = []
    for sheet in SHEETS:
        year = int(sheet.replace("PEDE", ""))
        raw = read_sheet_to_spark(spark, path, sheet)
        frames.append(standardize_year(raw, year))

    # union por NOME de coluna (todas já têm o mesmo schema canônico).
    panel = frames[0]
    for f in frames[1:]:
        panel = panel.unionByName(f)

    # 5.1 Identificador único de aluno.
    #     RA já é o identificador anonimizado do aluno na Passos Mágicos e é
    #     estável entre anos -> usamos como chave. Criamos também uma chave
    #     de linha (aluno-ano) para joins/lag features do modelo.
    panel = panel.withColumn("RA", F.upper(F.trim(F.col("RA").cast("string"))))
    panel = panel.withColumn("ID_ALUNO", F.col("RA"))
    panel = panel.withColumn("ID_ALUNO_ANO", F.concat_ws("_", F.col("RA"), F.col("ANO")))

    # 5.2 Remove linhas sem identificador ou sem NENHUM indicador (linhas vazias).
    ind_cols = ["INDE", "IAN", "IDA", "IEG", "IAA", "IPS", "IPP", "IPV"]
    algum_indicador = F.coalesce(*[F.col(c) for c in ind_cols])
    panel = panel.filter(F.col("RA").isNotNull() & (F.col("RA") != "") & algum_indicador.isNotNull())

    # 5.3 Remove duplicatas exatas de aluno-ano (mantém a 1ª ocorrência).
    panel = panel.dropDuplicates(["ID_ALUNO_ANO"])

    # 5.4 Sanidade dos indicadores: recortar ao intervalo válido [0, 10].
    #     (INDE pode passar de 10 em casos raros; mantemos INDE sem clip e
    #      apenas os indicadores-componentes são limitados.)
    for c in ["IAN", "IDA", "IEG", "IAA", "IPS", "IPP", "IPV"]:
        panel = panel.withColumn(
            c, F.when((F.col(c) < 0) | (F.col(c) > 10), None).otherwise(F.col(c))
        )

    # 5.5 Flag de defasagem (regra de negócio): DEFASAGEM < 0 indica aluno
    #     abaixo do nível ideal. Também derivamos a severidade a partir do IAN,
    #     que na metodologia PEDE mede adequação ao nível (quanto menor, pior).
    panel = panel.withColumn(
        "DEFASADO",
        F.when(F.col("DEFASAGEM") < 0, F.lit(1))
         .when(F.col("DEFASAGEM") >= 0, F.lit(0))
         .otherwise(F.lit(None)).cast(IntegerType()),
    )

    return panel.orderBy("RA", "ANO")


# =============================================================================
# 6. RELATÓRIO RÁPIDO DE QUALIDADE DOS DADOS
# =============================================================================
def data_quality_report(panel: DataFrame) -> None:
    """Imprime contagens e % de nulos por coluna — útil para o storytelling."""
    total = panel.count()
    print(f"\n[QUALIDADE] Linhas no painel: {total}")
    print("[QUALIDADE] Linhas por ano:")
    panel.groupBy("ANO").count().orderBy("ANO").show()

    print("[QUALIDADE] % de nulos por coluna:")
    exprs = [
        (F.sum(F.col(c).isNull().cast("int")) / F.lit(total) * 100).alias(c)
        for c in panel.columns
    ]
    panel.select(*exprs).show(vertical=True, truncate=False)


# =============================================================================
# 7. PERSISTÊNCIA
# =============================================================================
def save_panel(panel: DataFrame, out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    parquet_path = os.path.join(out_dir, "pede_painel_longo.parquet")
    csv_path = os.path.join(out_dir, "pede_painel_longo.csv")

    panel.write.mode("overwrite").parquet(parquet_path)
    # coalesce(1) para gerar um único CSV legível (base pequena).
    panel.coalesce(1).write.mode("overwrite").option("header", True).csv(csv_path)
    print(f"\n[OK] Parquet salvo em: {parquet_path}")
    print(f"[OK] CSV salvo em:     {csv_path}")


# =============================================================================
# 8. MAIN
# =============================================================================
def main() -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    print(">> Construindo painel longitudinal (2022-2024) em PySpark...")
    panel = build_panel(spark, RAW_XLSX)
    panel.cache()

    data_quality_report(panel)

    print("\n[AMOSTRA] Painel padronizado:")
    panel.select(
        "RA", "ANO", "FASE", "FASE_NIVEL", "PEDRA", "INDE",
        "IAN", "IDA", "IEG", "IPV", "DEFASADO"
    ).show(10, truncate=False)

    save_panel(panel, OUT_DIR)
    spark.stop()


if __name__ == "__main__":
    main()
