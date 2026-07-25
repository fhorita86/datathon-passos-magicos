# Datathon PosTech – Fase 5 · Associação Passos Mágicos

Solução de **Data Analytics + Machine Learning + Storytelling** para o case da
Associação Passos Mágicos, usando a base PEDE (Pesquisa Extensiva do
Desenvolvimento Educacional) de **2022, 2023 e 2024**.

> Engenharia de dados, análise e feature engineering 100% em **PySpark**
> (`pyspark.sql` / `pyspark.ml`). Modelo preditivo de risco de defasagem
> servido via **Streamlit** (Community Cloud).

## Estrutura do repositório

```
Datathon_Passos_Magicos/
├── data/
│   ├── raw/            # base original (BASE DE DADOS PEDE 2024 - DATATHON.xlsx)
│   └── processed/      # painel longo (csv), features e métricas [gerados]
├── notebooks/
│   ├── 01_ingestao_tratamento_PySpark.ipynb      # Módulo 1
│   ├── 02_analise_storytelling_PySpark.ipynb     # Módulo 2 (11 perguntas)
│   └── 03_modelo_risco_defasagem_PySparkML.ipynb # Módulo 3 (ML)
├── src/
│   ├── data_ingestion.py           # ingestão/limpeza/padronização (PySpark)
│   ├── analysis_storytelling.py    # 11 perguntas (PySpark)
│   ├── model_risco_defasagem.py    # pipeline PySpark ML (RF/GBT)
│   └── train_export_sklearn.py     # export do modelo p/ o app (deploy)
├── app/
│   └── app.py                      # aplicação Streamlit (simulador de risco)
├── models/
│   └── modelo_risco_defasagem.pkl  # modelo treinado (deploy)
├── docs/
│   ├── apresentacao_executiva.md   # storytelling gerencial
│   ├── roteiro_video_5min.md       # roteiro do vídeo
│   ├── DEPLOY_streamlit.md         # guia de deploy
│   └── graficos/                   # gráficos do storytelling (.png)
├── requirements.txt        # LEVE (deploy do app)
├── requirements-dev.txt    # PySpark (análise + treino)
└── README.md
```

## Roadmap dos módulos

| # | Módulo | Status |
|---|--------|--------|
| 1 | Ingestão, tratamento e padronização (PySpark) | ✅ Concluído |
| 2 | Análise & Storytelling (11 perguntas) | ✅ Concluído |
| 3 | Machine Learning – risco de defasagem (PySpark ML) | ✅ Concluído |
| 4 | App Streamlit + deploy Community Cloud | ✅ Concluído |
| 5 | Roteiro do vídeo (5 min) + apresentação executiva | ✅ Concluído |

## Como rodar

### Análise e treino (PySpark — Google Colab recomendado)
```bash
pip install -r requirements-dev.txt
export PEDE_XLSX_PATH="data/raw/BASE DE DADOS PEDE 2024 - DATATHON.xlsx"
python src/data_ingestion.py          # Módulo 1 -> painel longo
python src/analysis_storytelling.py   # Módulo 2 -> insights
python src/model_risco_defasagem.py   # Módulo 3 -> pipeline PySpark ML
python src/train_export_sklearn.py    # export do modelo p/ o app (.pkl)
```
Ou abra os notebooks `01`, `02`, `03` no Colab (a 1ª célula instala o PySpark).

### App (Streamlit)
```bash
pip install -r requirements.txt
streamlit run app/app.py
```
Deploy no Community Cloud: ver `docs/DEPLOY_streamlit.md`.

## Principais resultados

- **Impacto do programa:** defasagem severa caiu de **22% (2022) → 8% (2024)**;
  INDE médio subiu de **7,04 → 7,40**.
- **Maior alavanca:** engajamento (IEG) — correlação de **0,93** com o INDE (2024).
- **Alerta precoce:** IPS/IPP baixos antecedem quedas de desempenho e defasagem.
- **Modelo de risco:** ROC-AUC ≈ **0,88**, F1 ≈ **0,78**, recall ≈ **0,79**.

## Nota metodológica

O `.xlsx` tem 3 abas com schemas diferentes (42/48/50 colunas; `INDE 22` vs
`INDE 2023`; `Menina` vs `Feminino`; fase numérica vs `ALFA`; e **2022 sem IPP**).
O Módulo 1 harmoniza tudo num painel único (uma linha por aluno-ano, id = `RA`).
O `.xlsx` é lido via pandas apenas como *ponte* (Spark não lê Excel nativo); daí
em diante o processamento é PySpark. O modelo é treinado em PySpark ML e o
**estágio final** é exportado para scikit-learn (`.pkl`) para viabilizar o deploy
leve no Streamlit — conforme permitido pelo escopo do projeto.
