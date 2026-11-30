# 03. Documentação Didática — Módulo de Pré-processamento (`src/preprocess/`)

O módulo `src/preprocess/build_dataset.py` é a ponte entre o banco relacional bruto (`nostr_raw.db`) e a matriz tabular categórica exigida pelos algoritmos discretos do `pgmpy`.

---

## Etapas Internas de `build_dataset.py`

### 1. Extração Simétrica e Filtro Anti-Censura (SQL CTE)
Uma consulta SQL usando *Common Table Expression* (`WITH panel_sightings AS (...)`) agrega `event_sightings` restringindo **exclusivamente** aos relays listados em `config/relays.yaml`. Em seguida, realiza `INNER JOIN` com `event_engagement` e aplica o corte `e.created_at <= agora - min_age_hours`.
* **Garantia:** Nenhuma linha entra no CSV com engajamento não verificado ou medida contra relays fora do painel simétrico.

### 2. Auditoria Empírica de Cobertura NIP-65
Consulta `author_nip65_relays` para calcular qual percentual dos autores que publicam listas Outbox declara pelo menos um dos 9 relays do painel, além de registrar o Top 15 relays mais declarados pela comunidade no arquivo `preprocessing_summary.json`.

### 3. Validação Real de Prova de Trabalho (NIP-13)
A função `has_valid_nip13_pow(event_id, tags, min_bits=8)` não confia cegamente na presença da tag `nonce`:
1. Converte o hash hexadecimal `event_id` (256 bits) para inteiro e calcula o número exato de zeros à esquerda: `256 - val.bit_length()`.
2. Se a tag `nonce` declara dificuldade alvo comprometida (`["nonce", "<n>", "<target>"]`), exige `committed >= min_bits` **e** `leading_zeros >= committed`, seguindo fielmente a proteção contra sorte acidental descrita no NIP-13.

### 4. Taxa de Rajada em Janela Deslizante (`compute_sliding_burst_counts`)
Para cada evento publicado pela chave $p$ no instante $t$, calcula quantas notas a mesma chave $p$ publicou no intervalo $[t - 1800\text{s}, t + 1800\text{s}]$ (janela total de 60 minutos).
* **Eficiência algorítmica:** Em vez de um loop quadrático $O(N^2)$, agrupa e ordena os timestamps por autor e usa busca binária (`bisect.bisect_left` e `bisect.bisect_right`), executando sobre 20.944 eventos em poucos milissegundos com complexidade $O(N \log N)$.

### 5. Discretização em 3 Faixas com Tratamento de Empates (`discretize_three_bins`)
* Aplica `pandas.qcut(..., q=3, labels=["Baixo", "Medio", "Alto"])` para variáveis contínuas (`author_burst_rate`, `content_length`, `tag_count`).
* **Fallback transparente:** Em distribuições altamente assimétricas onde mais de 33% dos valores empata no mínimo (caso típico de `tag_count`, pois muitas notas têm 0 tags), `qcut` levanta `ValueError`. O fallback separa o piso concentrado em `Baixo` e divide o restante pela mediana condicional entre `Medio` e `Alto`, gravando o método e os cortes exatos em `preprocessing_summary.json`.

### 6. Artefatos Gerados
| Arquivo | Conteúdo |
| :--- | :--- |
| `data/interim/nostr_events_raw_features.csv` | Métricas contínuas brutas (sem texto) para eventuais análises exploratórias. |
| `data/processed/nostr_events_discretized.csv` | Dataset final (`20.944 × 13`) pronto para o `pgmpy`. |
| `data/processed/preprocessing_summary.json` | Marginais absolutas e percentuais, limiares de discretização e cobertura NIP-65. |

**Execução:** `make preprocess`