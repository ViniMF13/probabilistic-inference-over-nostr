# 04. Documentação Didática — Módulo de Modelagem (`src/modeling/`)

O pacote `src/modeling/` implementa as Tarefas 2, 3, 4 e 5 da análise probabilística usando `pgmpy`, `networkx`, `graphviz` e `matplotlib`.

---

## 1. `src/modeling/structure.py` — Aprendizado e Comparação Estrutural

**Responsabilidade:** Confrontar a hipótese de engenharia elicitada manualmente contra duas famílias opostas de aprendizado estrutural a partir dos dados.

### O que o script executa
1. **DAG Manual (`config/dag_manual.yaml`):** Carrega as 21 arestas elicitadas e calcula seu **Score BIC** nos dados reais.
2. **Hill-Climbing + BIC (*Score-based*):** Busca gulosa no espaço de DAGs (adicionando, removendo e invertendo arestas) para maximizar $\text{BIC}(G)$. Tende a capturar relações densas de alta verossimilhança penalizadas pelo custo de parâmetros.
3. **Algoritmo PC (*Constraint-based*, `variant="stable"`, $\chi^2$, $\alpha = 0{,}01$):** Remove arestas por testes estatísticos de independência condicional e orienta setas via detecção de estruturas em V (colisores). Converte o CPDAG resultante em um DAG válido (`to_dag()`).
4. **Métricas Estruturais (`compare_dags`):** Compara par a par (*Manual vs. HC-BIC*, *Manual vs. PC*, *HC-BIC vs. PC*) calculando:
   * Arestas exatas, invertidas, ausentes e extras;
   * **SHD (*Structural Hamming Distance*):** número mínimo de operações (adições, remoções ou inversões) para transformar um grafo no outro;
   * **Precisão, Recall e F1 do esqueleto não-direcionado.**
5. **Auditoria de d-Separação (`run_dsep_checks`):** Verifica automaticamente nos três grafos o comportamento de cadeia (`WoT → Perfil → NIP-05`), causa comum (`Tags ← Burst → URL`) e colisor (`PoW → Curado ← WoT`).

### Artefatos Gerados
* `report/figures/dag_manual.{png,pdf}`, `dag_hc_bic.{png,pdf}`, `dag_pc.{png,pdf}`
* `data/processed/learned_structures.json`

---

## 2. `src/modeling/inference.py` — Estimação de CPTs e Inferência Exata

**Responsabilidade:** Estimar os parâmetros probabilísticos da rede selecionada (`--model hc_bic`, `pc` ou `manual`) e executar inferência exata sobre as perguntas de interesse.

### Estimação de Parâmetros: MLE vs. BDeu
O script ajusta a mesma estrutura com dois estimadores e audita anomalias (`count_cpd_anomalies`):
* **`MaximumLikelihoodEstimator` (MLE):** Contabiliza quantas células da CPT caem em `0.0` exato ou `NaN` (combinações de pais nunca observadas no CSV).
* **`BayesianEstimator` (`prior_type="BDeu"`, `equivalent_sample_size=10.0`):** Elimina divisões por zero e probabilidades extremas em cenários raros sem distorcer combinações frequentes. É o modelo usado em todas as consultas subsequentes.

### Consultas Executadas (`VariableElimination`)
1. **Pergunta 1 (Preditiva):** Compara $P(\text{accepted\_curated}=\text{Sim})$ e $P(\text{relay\_reach}=\text{Amplo})$ em seis perfis progressivos — da marginal geral até `Fora WoT + Sem PoW`, `Fora WoT + Com PoW`, `2º Grau`, `1º Grau` e `1º Grau + NIP-65 + NIP-05`.
2. **Pergunta 2 (Diagnóstica):** Fixa os sintomas de isolamento (`accepted_curated=Nao`, `relay_reach=Isolado`, `has_engagement=Nao`) e compara *prior* vs. *posterior* de `author_burst_rate`, `tag_count` e `author_in_wot`.
3. **Teste de *Explaining Away*:** Observa `accepted_curated=Sim` e mede como $P(\text{has\_pow\_nip13}=\text{Sim})$ reage ao condicionar em `author_in_wot=1_grau` versus `author_in_wot=Fora`.

### Artefatos Gerados
* `report/figures/inference_queries.{png,pdf}`
* `data/processed/inference_results.json`

---

## 3. `src/modeling/explain.py` — Explicabilidade e Análise Contrafactual

**Responsabilidade:** Traduzir a Rede Bayesiana em recomendações práticas de arquitetura para operadores de relays Nostr.

### As 4 Camadas de Análise
1. **Extração e Visualização do *Markov Blanket* (`get_markov_blanket_breakdown`):** Separa explicitamente os nós em **pais**, **filhos**, **co-pais** e **variáveis condicionalmente independentes fora do MB** para `accepted_curated` e `relay_reach`. Mostra quais atributos um relay pode ignorar em produção sem perda de poder preditivo.
2. **Análise de Sensibilidade Univariada:** Para cada uma das 12 demais variáveis, varia isoladamente seu estado e calcula a amplitude (*swing* em pontos percentuais) induzida em $P(\text{accepted\_curated}=\text{Sim})$, destacando visualmente quais variáveis pertencem ao *Markov Blanket*.
3. **Análise Contrafactual por Cirurgia de Grafo (`query_do_intervention`):**
   * Constrói um grafo mutilado removendo todas as arestas direcionadas que entram na variável intervencionada $X$.
   * Substitui a CPT de $X$ por uma distribuição determinística (probabilidade `1.0` no estado forçado) mantendo intactas as CPTs dos demais nós.
   * Compara lado a lado o **efeito observacional** $P(Y \mid X=x)$ e o **efeito causal** $P(Y \mid do(X=x))$, quantificando o ganho real de intervenções de política (`do(author_in_wot=1_grau)`, `do(has_pow_nip13=Sim)`, `do(author_burst_rate=Baixo)`, etc.).
4. **Explicação em Linguagem Natural e Rastro Sequencial:** Toma um caso concreto de perfil suspeito (`Fora da WoT`, `Sem perfil`, `Burst Alto`, `Tags Altas`, `Sem PoW`), registra o deslocamento passo a passo da probabilidade à medida que cada evidência é adicionada, lista os caminhos ativos até o nó alvo (`nx.all_simple_paths`) e sintetiza a explicação textual.

### Artefatos Gerados
* `report/figures/markov_blanket_accepted.{png,pdf}`
* `report/figures/sensitivity_analysis.{png,pdf}`
* `data/processed/explain_results.json`

**Execução completa do módulo:** `make model`