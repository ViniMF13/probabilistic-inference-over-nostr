# Dicionário de Dados — Dataset Nostr (13 Variáveis)

| Variável | Tipo | Domínio / Faixas | Fonte no Protocolo |
| :--- | :--- | :--- | :--- |
| `author_in_wot` | Categórica | `Fora`, `2_grau`, `1_grau` | Grafo de `kind: 3` a partir das sementes |
| `author_has_profile` | Binária | `Nao`, `Sim` | Existência de evento `kind: 0` para a pubkey |
| `author_has_nip05` | Binária | `Nao`, `Sim` | Campo `nip05` preenchido no `kind: 0` |
| `author_uses_nip65` | Binária | `Nao`, `Sim` | Existência de lista de relays `kind: 10002` |
| `author_burst_rate` | Discretizada (3 quantis) | `Baixo`, `Medio`, `Alto` | Nº de eventos da mesma pubkey na janela coletada |
| `is_reply` | Binária | `Nao`, `Sim` | Presença de tag `"e"` no evento (NIP-10) |
| `has_pow_nip13` | Binária | `Nao`, `Sim` | Tag `"nonce"` + bits zero válidos no `id` (NIP-13) |
| `tag_count` | Discretizada (3 quantis) | `Baixo`, `Medio`, `Alto` | Quantidade total de elementos na lista `tags` |
| `content_length` | Discretizada (3 quantis) | `Baixo`, `Medio`, `Alto` | Comprimento do campo `content` em caracteres |
| `has_url_or_media` | Binária | `Nao`, `Sim` | Presença de URL (`http/https`) ou tag `imeta` |
| `accepted_curated` | Binária | `Nao`, `Sim` | `event_id` observado em >= 1 relay curado/pago |
| `relay_reach` | Categórica | `Isolado` (1), `Moderado` (2-3), `Amplo` (4+) | Contagem de relays distintos onde o `event_id` apareceu |
| `has_engagement` | Binária | `Nao`, `Sim` | Recebeu >= 1 resposta, reação (`kind: 7`) ou Zap (`kind: 9735`) |