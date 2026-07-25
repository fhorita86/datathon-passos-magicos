# Como subir o projeto para o GitHub

> **Importante:** rode estes comandos **na sua máquina** (Git Bash ou PowerShell),
> dentro da pasta do projeto. O ambiente automatizado não conseguiu concluir o
> `git` porque o OneDrive bloqueia os arquivos internos do `.git` — no seu
> Windows isso funciona normalmente.

## 0. (Se existir) apagar o `.git` parcial criado automaticamente
Uma pasta oculta `.git` pode ter ficado incompleta. Apague-a antes de começar:

- **PowerShell:**
  ```powershell
  Remove-Item -Recurse -Force ".git"
  ```
- Ou pelo Explorer: ative "Itens ocultos" e exclua a pasta `.git`.

> Dica: para evitar conflito de lock do OneDrive durante o `git`, você pode
> pausar a sincronização do OneDrive enquanto cria o repositório.

## 1. Abrir o terminal na pasta do projeto
```powershell
cd "$env:USERPROFILE\OneDrive - CAFE PACÍFICO S.A\Documentos\Pessoal\Pós\Datathon_Passos_Magicos"
```

## 2. Inicializar o repositório e fazer o primeiro commit
```bash
git init
git branch -M main
git config user.email "fhorita@starbucks.com.br"
git config user.name "Flavio Horita"

git add -A
# Artefatos do app que o .gitignore ignora (necessários para o deploy):
git add -f data/processed/pede_painel_longo.csv
git add -f models/modelo_risco_defasagem.pkl

git commit -m "Datathon Fase 5 - Passos Magicos: analise PySpark, modelo de risco e app Streamlit"
```

## 3. Criar o repositório no GitHub

**Opção A — pelo site (mais simples):**
1. Acesse https://github.com/new
2. Nome sugerido: `datathon-passos-magicos`
3. Deixe **público** (necessário para o Streamlit Community Cloud gratuito).
4. **Não** marque "Add a README" (já temos um).
5. Clique em **Create repository** e copie a URL (ex.:
   `https://github.com/SEU_USUARIO/datathon-passos-magicos.git`).

**Opção B — via GitHub CLI (se tiver o `gh` instalado):**
```bash
gh repo create datathon-passos-magicos --public --source . --remote origin --push
```
(Se usar a opção B, pule o passo 4.)

## 4. Conectar o remoto e enviar (push)
```bash
git remote add origin https://github.com/SEU_USUARIO/datathon-passos-magicos.git
git push -u origin main
```
Se pedir login, use seu usuário do GitHub e um **Personal Access Token** como
senha (Settings → Developer settings → Personal access tokens).

## 5. Conferir
Abra `https://github.com/SEU_USUARIO/datathon-passos-magicos` e confirme que
aparecem as pastas `src/`, `notebooks/`, `app/`, `models/`, `docs/` e o `README.md`.

## 6. Próximo passo: deploy do app
Com o repositório no ar, siga `docs/DEPLOY_streamlit.md` para publicar o app no
Streamlit Community Cloud (Main file path: `app/app.py`).

---

### Observações
- O arquivo `models/modelo_risco_defasagem.pkl` (~3 MB) e o
  `data/processed/pede_painel_longo.csv` (~0,5 MB) vão para o repositório porque
  o app precisa deles em runtime. Ambos são pequenos e não exigem Git LFS.
- A base bruta `data/raw/BASE DE DADOS PEDE 2024 - DATATHON.xlsx` também está
  incluída para reprodutibilidade. Se preferir não versioná-la, adicione
  `data/raw/*.xlsx` ao `.gitignore` antes do `git add`.
