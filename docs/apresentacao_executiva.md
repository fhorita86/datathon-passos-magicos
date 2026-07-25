# Passos Mágicos — Storytelling Executivo
### Datathon PosTech · Fase 5 | Análise PEDE 2022–2024

---

## 1. O desafio
A Associação Passos Mágicos usa a educação para transformar a vida de crianças e jovens em vulnerabilidade social. A pergunta central: **os indicadores mostram que o programa está funcionando — e conseguimos agir antes que um aluno regrida?**

Base analisada: **3.030 registros aluno-ano** (1.661 alunos únicos) das pesquisas PEDE de 2022, 2023 e 2024, harmonizadas num painel longitudinal único.

---

## 2. O programa está funcionando (e dá para provar)

| Indicador | 2022 | 2023 | 2024 |
|---|---|---|---|
| **Defasagem severa** (% alunos) | 22,2% | 14,2% | **8,0%** |
| **Alunos adequados/adiantados** | 30,1% | 45,6% | **53,8%** |
| **INDE médio** (nota global) | 7,04 | 7,34 | **7,40** |
| **% Ametista ou Topázio** | 55,6% | 65,8% | **68,0%** |

> Em três anos, a defasagem severa caiu **quase dois terços** e a maioria dos alunos passou a estar no nível adequado. *(Q1, Q10)*

Na coorte com histórico completo (3 anos), **29,5% subiram de pedra** e apenas 26% caíram. *(Q11)*

---

## 3. Engajamento é a maior alavanca
O engajamento (IEG) é o indicador mais correlacionado com a nota global — e essa relação **cresce ano a ano**:

- IEG ↔ INDE: 0,80 (2022) → 0,91 (2023) → **0,93 (2024)**
- Na regressão do INDE (R²=0,82), os pesos são: **IEG 0,25 > IDA 0,24 > IPP 0,23 > IPS 0,12**. *(Q3, Q8)*

**Implicação:** ações que aumentam a participação do aluno tendem a puxar todos os demais indicadores.

---

## 4. Existe alerta precoce — e ele é acionável
- Alunos com **IPS baixo (<5)** num ano sofrem queda média de **−0,63 no IDA** no ano seguinte (58% caem), contra −0,04 de quem tem IPS alto. *(Q5)*
- Quem **entra em defasagem** no ano seguinte já apresentava **IPP mais baixo (7,1 vs 8,0)** e IPV/IDA menores. *(Q9)*
- O IPP **confirma** a defasagem do IAN (duas lentes independentes apontam o mesmo aluno). *(Q6)*
- O ponto de virada (IPV) é puxado sobretudo por **engajamento (0,79)** e **desempenho (0,69)**. *(Q7)*

Um sinal comportamental/psicossocial aparece **antes** da queda acadêmica — a base perfeita para um modelo de risco.

---

## 5. Modelo preditivo de risco de defasagem
Construímos um modelo (PySpark ML → export scikit-learn) que estima a **probabilidade de um aluno estar defasado no ano seguinte**.

- **Feature engineering temporal:** lags, deltas e médias móveis por aluno (janelas PySpark).
- **Desempenho:** ROC-AUC ≈ **0,88**, F1 ≈ **0,78**, recall ≈ **0,79**.
- **Variáveis mais importantes:** histórico de defasagem (nível e média móvel), fase, IPV e INDE — coerente com o storytelling.

Entregue como **app Streamlit** com simulador **individual** (por aluno) e **coletivo** (ranking de turma), pronto para a equipe pedagógica priorizar acompanhamento.

---

## 6. Recomendações acionáveis
1. **Painel de alerta precoce:** monitorar IPS e IPP em queda como gatilho de intervenção *antes* da regressão acadêmica.
2. **Investir em engajamento:** é a alavanca de maior retorno sobre a nota global e o ponto de virada.
3. **Feedback calibrado aos alunos de menor desempenho:** eles se superestimam mais (gap IAA−IDA: Quartzo +2,1 vs Topázio +0,75). *(Q4)*
4. **Intervenção precoce por fase:** fases iniciais respondem mais rápido à melhora de IDA.
5. **Usar o modelo de risco** a cada ciclo para direcionar recursos aos ~26% em maior risco.

---

## 7. Impacto esperado
Com o alerta precoce, a Passos deixa de agir **reativamente** (depois da queda) e passa a agir **preventivamente** — concentrando esforço nos alunos certos, no momento certo, para sustentar a tendência de queda da defasagem.
