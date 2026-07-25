# Roteiro do Vídeo (até 5 minutos)
### Datathon PosTech · Fase 5 — Passos Mágicos

Formato: 1 apresentador + tela compartilhada (slides + app Streamlit).
Tempo total alvo: **4min50s**. Marcações de tempo entre colchetes.

---

## [0:00–0:30] Abertura e contexto
> "Olá, somos o grupo [nome]. A Associação Passos Mágicos transforma a vida de crianças e jovens pela educação. Nosso desafio: usar os dados das pesquisas PEDE de 2022 a 2024 para responder se o programa funciona — e, principalmente, para **prever quais alunos correm risco de defasagem antes que ela aconteça**."

*Tela:* capa + foto/tema Passos Mágicos.

---

## [0:30–1:10] Os dados e o tratamento
> "Partimos de uma planilha com três anos, mas cada ano tinha um formato diferente: nomes de colunas distintos, gênero escrito de formas diferentes, e 2022 sequer tinha o indicador IPP. Em **PySpark**, unificamos tudo num painel longitudinal — uma linha por aluno e ano, com identificador único (RA). Resultado: **3.030 registros limpos e comparáveis**."

*Tela:* diagrama das 3 abas → painel único (ou notebook 01 rodando).

---

## [1:10–2:20] Storytelling — o que os dados dizem
> "Primeiro achado: **o programa funciona**. A defasagem severa caiu de 22% para 8% em três anos, e o INDE médio subiu de 7,04 para 7,40."

*Tela:* gráfico `q1_defasagem.png` e `q10_efetividade.png`.

> "Segundo: o **engajamento é a maior alavanca**. É o indicador mais ligado à nota global — correlação de 0,93 em 2024 — e o de maior peso na composição do INDE."

*Tela:* gráfico `q8_pesos_inde.png`.

> "Terceiro, e o mais importante para a ação: **existe alerta precoce**. Alunos com indicador psicossocial baixo num ano têm queda de desempenho no ano seguinte. O problema aparece nos indicadores **antes** da queda acadêmica."

*Tela:* gráfico `q5_ips_preditivo.png`.

---

## [2:20–3:30] O modelo preditivo
> "Transformamos esse insight num modelo. Com **feature engineering temporal em PySpark** — variáveis defasadas, deltas e médias móveis por aluno — treinamos um classificador para estimar a **probabilidade de defasagem no ano seguinte**."

> "O modelo atingiu **ROC-AUC de 0,88 e recall de 0,79** — ou seja, identifica corretamente a maioria dos alunos que entram em risco. As variáveis mais importantes confirmam a análise: histórico de defasagem, fase, ponto de virada e INDE."

*Tela:* notebook 03 (matriz de confusão + importância de variáveis).

---

## [3:30–4:20] A aplicação (demo Streamlit)
> "Para a Passos usar no dia a dia, entregamos um app no Streamlit. No **simulador individual**, a equipe insere os indicadores de um aluno e recebe a probabilidade de risco e a recomendação. No **simulador coletivo**, sobe a base da turma e recebe um **ranking de risco** — para priorizar o acompanhamento."

*Tela:* demo ao vivo do app — aba Individual (mover um slider) e aba Coletivo (ranking).

---

## [4:20–4:50] Recomendações e fechamento
> "Nossas recomendações: criar um **painel de alerta precoce** monitorando IPS e IPP; investir em **engajamento**, a alavanca de maior retorno; e usar o modelo a cada ciclo para direcionar recursos aos ~26% em maior risco. Assim, a Passos age de forma **preventiva**, não reativa. Obrigado!"

*Tela:* slide de recomendações + link do app e do GitHub.

---

### Checklist de gravação
- [ ] Áudio limpo e boa iluminação.
- [ ] App já aberto e testado antes de gravar (evitar espera de carregamento).
- [ ] Gráficos em tela cheia e legíveis.
- [ ] Ensaiar para caber em 5 minutos.
- [ ] Mostrar rapidamente o repositório GitHub no final.
