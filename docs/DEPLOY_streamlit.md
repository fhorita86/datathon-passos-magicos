# Deploy do app no Streamlit Community Cloud

## Pré-requisitos
- Conta no GitHub e o repositório deste projeto publicado (público).
- Os arquivos abaixo **precisam estar versionados** (não ignorados):
  - `app/app.py`
  - `models/modelo_risco_defasagem.pkl`
  - `data/processed/pede_painel_longo.csv`
  - `requirements.txt` (versão leve, sem PySpark)

> ⚠️ O `.gitignore` ignora `data/processed/` por padrão. Para o deploy funcionar,
> **force o versionamento** dos dois artefatos usados pelo app:
> ```bash
> git add -f models/modelo_risco_defasagem.pkl
> git add -f data/processed/pede_painel_longo.csv
> git commit -m "Adiciona artefatos do app (modelo + painel)"
> ```

## Passo a passo
1. Acesse **https://share.streamlit.io** e faça login com o GitHub.
2. Clique em **"New app"**.
3. Selecione o repositório e o branch (ex.: `main`).
4. Em **"Main file path"**, informe: `app/app.py`.
5. Clique em **"Deploy"**. O Community Cloud instala as dependências do
   `requirements.txt` (leve: streamlit, pandas, scikit-learn, numpy, pyarrow).
6. Aguarde o build. O app ficará disponível numa URL pública
   `https://<seu-app>.streamlit.app`.

## Rodar localmente (teste antes do deploy)
```bash
pip install -r requirements.txt
streamlit run app/app.py
```

## Por que o app usa scikit-learn e não PySpark?
Toda a **engenharia de dados, análise e feature engineering** é feita em PySpark
(Módulos 1–3). Apenas o **estágio final** do modelo é exportado para scikit-learn
(`.pkl`), pois o Community Cloud não roda Spark/Java de forma prática. Isso mantém
o app leve e o deploy simples, sem abrir mão do processamento em PySpark exigido
pelo case.

## Solução de problemas
- **"ModuleNotFoundError"**: confirme que o `requirements.txt` (leve) está na raiz.
- **"Modelo não encontrado"**: o `.pkl` não subiu — use `git add -f` (ver acima).
- **App lento no 1º acesso**: normal (cold start do Community Cloud).
