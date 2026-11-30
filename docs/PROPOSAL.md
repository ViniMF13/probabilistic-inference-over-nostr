# Proposta de Conjunto de Dados — Trabalho Prático III (Redes Bayesianas)

**Disciplina:** Fundamentos de Inteligência Artificial (UFMG / DEE)  
**Tema:** Modelagem Probabilística da Propagação, Aceitação e Moderação de Eventos no Protocolo Nostr

## 1. Domínio e Motivação
O Nostr é um protocolo descentralizado de comunicação baseado em clientes e servidores (*relays*) conectados via WebSockets. Por não possuir autoridade central nem custo nativo para criação de identidades criptográficas, os operadores de relays enfrentam um problema clássico de *decisão sob incerteza*: separar eventos legítimos de spam/ruído utilizando sinais heterogêneos (grafo social *Web of Trust*, verificação NIP-05, prova de trabalho NIP-13, padrões de tags e taxa de envio).

## 2. Coleta e Características do Conjunto de Dados
Os dados serão coletados passivamente via assinaturas `REQ` (somente leitura) em um conjunto de 8 a 10 relays públicos com políticas distintas (relays abertos vs. relays pagos/curados, verificados via documento NIP-11), totalizando entre **10.000 e 20.000 eventos únicos** (`kind: 1`).

O conjunto tabular final possuirá **13 variáveis** (majoritariamente categóricas naturais, complementadas por 3 variáveis contínuas discretizadas em 3 faixas por quantis):
- **Autor (5):** `author_in_wot`, `author_has_profile`, `author_has_nip05`, `author_uses_nip65`, `author_burst_rate`.
- **Evento (5):** `is_reply`, `has_pow_nip13`, `tag_count`, `content_length`, `has_url_or_media`.
- **Desfecho (3):** `accepted_curated`, `relay_reach`, `has_engagement`.

## 3. Perguntas de Interesse
1. Qual a probabilidade de um evento publicado por um autor fora da *Web of Trust* ser aceito em relays curados e atingir propagação ampla caso utilize Prova de Trabalho (NIP-13)?
2. Dada a evidência de que um evento ficou restrito a relays abertos e não recebeu engajamento, qual a distribuição posterior para o padrão de rajada (`author_burst_rate`) e excesso de tags (`tag_count`)?
3. Qual é o *Markov Blanket* mínimo que um relay precisa inspecionar para decidir sobre a aceitação de um evento, e qual o efeito contrafactual de exigir PoW vs. pertencimento à WoT?


 