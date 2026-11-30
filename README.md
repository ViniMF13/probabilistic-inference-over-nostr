# Probabilistic Inference over Nostr Events

Modelagem probabilística e análise causal de propagação, curadoria e resistência a spam no protocolo **Nostr** utilizando **Redes Bayesianas Discretas** (*Directed Acyclic Graphs*, aprendizado estrutural, estimação Bayesiana de parâmetros e cirurgia de grafo via *do-calculus*).

---

## Visão Sistêmica do Problema

Diferente de redes sociais centralizadas ou de blockchains com consenso global e mercado de taxas (como o Bitcoin), o protocolo **Nostr** opera como uma topologia descentralizada de *relays* heterogêneos sem estado compartilhado. Cada operador de relay define de forma unilateral suas regras de admissão: desde servidores totalmente abertos (*open firehose*) até relays pagos, restritos ou filtrados por *Web of Trust* (WoT).

Este repositório implementa um pipeline completo de **Engenharia de Sistemas e Inteligência Artificial Probabilística** para responder a três perguntas centrais sobre a dinâmica real da rede:

1. **Inferência Preditiva (Eficácia de WoT vs. PoW NIP-13):** Qual a probabilidade de um evento publicado por um autor fora da *Web of Trust* ser aceito em relays curados e atingir propagação ampla ao anexar Prova de Trabalho (NIP-13)?
2. **Inferência Diagnóstica (Assinatura Comportamental de Ruído):** Dada a evidência de que um evento ficou isolado em um único relay aberto e sem engajamento na janela pós-publicação, qual a distribuição posterior para rajada de envio (`author_burst_rate`) e excesso de tags (`tag_count`)?
3. **Explicabilidade e Engenharia de Políticas (*Markov Blanket* e Contrafactuais):** Qual o conjunto mínimo de variáveis (*Markov Blanket*) que um relay precisa inspecionar para decidir sobre admissão, e qual o efeito causal de intervenções (`do(WoT)` vs. `do(PoW)`)?

---

## Arquitetura do Repositório

```text
probabilistic-inference-over-nostr-events/
├── config/
│   ├── relays.yaml                 # Painel simétrico de 9 relays, sementes WoT e parâmetros
│   └── dag_manual.yaml             # DAG elicitação especialista (13 nós, 21 arestas)
├── data/
│   ├── raw/                        # Banco SQLite (modo WAL), JSONL bruto e snapshots NIP-11
│   ├── interim/                    # Tabela com features contínuas pré-discretização
│   └── processed/                  # Dataset discretizado e relatórios JSON de modelagem
├── report/
│   └── figures/                    # Grafos (Graphviz) e gráficos (Matplotlib) em PNG e PDF
├── src/
│   ├── collect/                    # Camada de aquisição assíncrona (WebSockets / NIP-01/11/65)
│   ├── preprocess/                 # Engenharia de atributos, controle de censura e discretização
│   └── modeling/                   # Aprendizado estrutural, inferência exata e explicabilidade
├── Makefile                        # Orquestração reproduzível de ponta a ponta
└── requirements.txt                # Dependências Python