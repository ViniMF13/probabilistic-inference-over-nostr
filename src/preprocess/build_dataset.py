import argparse
import bisect
import json
import logging
import re
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from src.collect.db import get_connection


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_preprocess")

URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)

FEATURE_COLUMNS = [
    "author_in_wot",
    "author_has_profile",
    "author_has_nip05",
    "author_uses_nip65",
    "author_burst_rate",
    "is_reply",
    "has_pow_nip13",
    "tag_count",
    "content_length",
    "has_url_or_media",
    "accepted_curated",
    "relay_reach",
    "has_engagement",
]


def count_leading_zero_bits(hex_id: str) -> int:
    val = int(hex_id, 16)
    if val == 0:
        return 256
    return 256 - val.bit_length()


def has_valid_nip13_pow(event_id: str, tags: list, min_bits: int = 8) -> bool:
    for tag in tags:
        if isinstance(tag, list) and len(tag) >= 2 and tag[0] == "nonce":
            lz = count_leading_zero_bits(event_id)
            if len(tag) >= 3:
                try:
                    committed = int(tag[2])
                    return committed >= min_bits and lz >= committed
                except (ValueError, TypeError):
                    return lz >= min_bits
            return lz >= min_bits
    return False


def discretize_three_bins(
    series: pd.Series, labels: tuple[str, str, str] = ("Baixo", "Medio", "Alto")
) -> tuple[pd.Series, dict]:
    """Discretiza em 3 faixas por quantis; trata empates extremos no mínimo de forma explícita."""
    try:
        binned, bins = pd.qcut(series, q=3, labels=list(labels), retbins=True)
        return binned.astype(str), {
            "method": "qcut_tercis",
            "edges": [float(b) for b in bins],
        }
    except ValueError:
        min_v = float(series.min())
        max_v = float(series.max())
        if min_v == max_v:
            return pd.Series([labels[0]] * len(series), index=series.index), {
                "method": "constante",
                "edges": [min_v, max_v],
            }

        q33 = float(series.quantile(1 / 3))
        c1 = min_v if (q33 <= min_v or q33 >= max_v) else q33
        above_c1 = series[series > c1]
        c2 = float(above_c1.median()) if len(above_c1) > 0 else float(series.quantile(0.90))
        if c2 <= c1:
            c2 = float(above_c1.quantile(0.75)) if len(above_c1) > 0 else max_v
        if c2 >= max_v or c2 <= c1:
            c2 = (c1 + max_v) / 2.0

        edges = [min_v - 1e-6, c1, c2, max_v + 1e-6]
        binned = pd.cut(series, bins=edges, labels=list(labels), include_lowest=True)
        return binned.astype(str), {
            "method": "quantil_com_empate_no_minimo",
            "edges": [float(b) for b in edges],
            "interpretation": {
                labels[0]: f"<= {c1:.2f}",
                labels[1]: f"({c1:.2f}, {c2:.2f}]",
                labels[2]: f"> {c2:.2f}",
            },
        }


def compute_sliding_burst_counts(events_df: pd.DataFrame, half_window_sec: int = 1800) -> np.ndarray:
    """Conta quantos eventos a mesma pubkey publicou em [t - 30min, t + 30min]."""
    ts_by_author: dict[str, list[int]] = defaultdict(list)
    for pk, ts in zip(events_df["pubkey"], events_df["created_at"]):
        ts_by_author[pk].append(int(ts))

    for pk in ts_by_author:
        ts_by_author[pk].sort()

    bursts = np.empty(len(events_df), dtype=np.int32)
    for idx, (pk, ts) in enumerate(zip(events_df["pubkey"], events_df["created_at"])):
        arr = ts_by_author[pk]
        left = bisect.bisect_left(arr, int(ts) - half_window_sec)
        right = bisect.bisect_right(arr, int(ts) + half_window_sec)
        bursts[idx] = right - left
    return bursts


def main(config_path: str, min_age_hours: float) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    db_path = cfg["collection"]["sqlite_path"]
    out_csv = Path(cfg["preprocessing"]["output_csv"])
    labels = tuple(cfg["preprocessing"].get("quantile_labels", ["Baixo", "Medio", "Alto"]))
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    Path("data/interim").mkdir(parents=True, exist_ok=True)

    panel_relays: dict[str, str] = {}
    for group_name, entries in cfg["relays"].items():
        for entry in entries:
            panel_relays[entry["url"]] = group_name

    curated_set = {u for u, g in panel_relays.items() if g == "curated_or_paid"}
    panel_list = list(panel_relays.keys())

    conn = get_connection(db_path)

    # 1. Carrega eventos elegíveis (anti-censura à direita + engajamento verificado)
    cutoff_ts = int(time.time() - min_age_hours * 3600)
    placeholders = ",".join("?" for _ in panel_list)

    query = f"""
    WITH panel_sightings AS (
        SELECT
            event_id,
            COUNT(DISTINCT relay_url) AS relay_count,
            MAX(CASE WHEN relay_url IN ({",".join("?" for _ in curated_set)}) THEN 1 ELSE 0 END) AS in_curated
        FROM event_sightings
        WHERE relay_url IN ({placeholders})
        GROUP BY event_id
    )
    SELECT
        e.event_id,
        e.pubkey,
        e.created_at,
        e.content,
        e.tags_json,
        ps.relay_count,
        ps.in_curated,
        w.hop_distance,
        COALESCE(a.has_profile, 0) AS has_profile,
        COALESCE(a.has_nip05, 0) AS has_nip05,
        COALESCE(a.uses_nip65, 0) AS uses_nip65,
        g.reply_count,
        g.reaction_count,
        g.zap_count
    FROM events e
    INNER JOIN panel_sightings ps ON ps.event_id = e.event_id
    INNER JOIN event_engagement g ON g.event_id = e.event_id
    LEFT JOIN wot_nodes w ON w.pubkey = e.pubkey
    LEFT JOIN author_metadata a ON a.pubkey = e.pubkey
    WHERE e.created_at <= ?
    """
    params = list(curated_set) + panel_list + [cutoff_ts]
    df = pd.read_sql_query(query, conn, params=params)

    # Estatística de cobertura NIP-65 do painel de relays (para o relatório)
    nip65_summary = {}
    try:
        total_nip65_authors = conn.execute(
            "SELECT COUNT(DISTINCT pubkey) FROM author_nip65_relays"
        ).fetchone()[0]
        if total_nip65_authors > 0:
            norm_panel = [u.strip().rstrip("/").lower() for u in panel_list]
            p_ph = ",".join("?" for _ in norm_panel)
            covered = conn.execute(
                f"SELECT COUNT(DISTINCT pubkey) FROM author_nip65_relays WHERE relay_url IN ({p_ph})",
                norm_panel,
            ).fetchone()[0]
            top_relays = conn.execute(
                """
                SELECT relay_url, COUNT(DISTINCT pubkey) AS authors
                FROM author_nip65_relays
                GROUP BY relay_url
                ORDER BY authors DESC
                LIMIT 15
                """
            ).fetchall()
            nip65_summary = {
                "authors_with_nip65_urls": int(total_nip65_authors),
                "authors_covered_by_panel": int(covered),
                "panel_coverage_pct": round(100.0 * covered / total_nip65_authors, 2),
                "top_15_declared_relays": [
                    {"relay_url": r[0], "authors": int(r[1])} for r in top_relays
                ],
            }
    except Exception:
        pass

    conn.close()

    if df.empty:
        raise RuntimeError(
            "Nenhum evento retornado. Verifique se make enrich já rodou sobre os eventos elegíveis."
        )

    logger.info("Eventos elegíveis carregados (painel simétrico + >= %.1fh + engajamento): %d", min_age_hours, len(df))

    # 2. Engenharia de atributos estruturais do evento
    is_reply_list = []
    has_pow_list = []
    tag_count_list = []
    has_url_media_list = []

    for ev_id, content, tags_json in zip(df["event_id"], df["content"], df["tags_json"]):
        try:
            tags = json.loads(tags_json) if tags_json else []
        except json.JSONDecodeError:
            tags = []

        tag_count_list.append(len(tags))
        is_reply_list.append(
            any(isinstance(t, list) and len(t) >= 2 and t[0] == "e" for t in tags)
        )
        has_pow_list.append(has_valid_nip13_pow(ev_id, tags, min_bits=8))
        has_imeta = any(isinstance(t, list) and len(t) >= 1 and t[0] == "imeta" for t in tags)
        has_url_media_list.append(has_imeta or bool(URL_RE.search(content or "")))

    df["burst_count_60m"] = compute_sliding_burst_counts(df, half_window_sec=1800)
    df["tag_count_raw"] = tag_count_list
    df["content_length_raw"] = df["content"].fillna("").str.len()
    df["is_reply_raw"] = is_reply_list
    df["has_pow_raw"] = has_pow_list
    df["has_url_media_raw"] = has_url_media_list
    df["total_engagement"] = df["reply_count"] + df["reaction_count"] + df["zap_count"]

    # Salva tabela intermediária com valores contínuos brutos
    interim_path = Path("data/interim/nostr_events_raw_features.csv")
    df.drop(columns=["content", "tags_json"]).to_csv(interim_path, index=False)

    # 3. Codificação categórica e discretização em 3 faixas
    out = pd.DataFrame(index=df.index)

    def map_wot(hop):
        if pd.isna(hop):
            return "Fora"
        hop_int = int(hop)
        if hop_int <= 1:
            return "1_grau"
        return "2_grau"

    def map_reach(cnt: int) -> str:
        if cnt <= 1:
            return "Isolado"
        if cnt == 2:
            return "Moderado"
        return "Amplo"

    out["author_in_wot"] = df["hop_distance"].apply(map_wot)
    out["author_has_profile"] = np.where(df["has_profile"] == 1, "Sim", "Nao")
    out["author_has_nip05"] = np.where(df["has_nip05"] == 1, "Sim", "Nao")
    out["author_uses_nip65"] = np.where(df["uses_nip65"] == 1, "Sim", "Nao")

    out["author_burst_rate"], burst_meta = discretize_three_bins(df["burst_count_60m"], labels=labels)
    out["is_reply"] = np.where(df["is_reply_raw"], "Sim", "Nao")
    out["has_pow_nip13"] = np.where(df["has_pow_raw"], "Sim", "Nao")
    out["tag_count"], tag_meta = discretize_three_bins(df["tag_count_raw"], labels=labels)
    out["content_length"], len_meta = discretize_three_bins(df["content_length_raw"], labels=labels)
    out["has_url_or_media"] = np.where(df["has_url_media_raw"], "Sim", "Nao")

    out["accepted_curated"] = np.where(df["in_curated"] == 1, "Sim", "Nao")
    out["relay_reach"] = df["relay_count"].apply(map_reach)
    out["has_engagement"] = np.where(df["total_engagement"] > 0, "Sim", "Nao")

    out = out[FEATURE_COLUMNS]
    out.to_csv(out_csv, index=False)

    # 4. Resumo estruturado para o relatório em LaTeX
    marginals = {}
    for col in FEATURE_COLUMNS:
        vc = out[col].value_counts()
        marginals[col] = {
            k: {"count": int(v), "pct": round(100.0 * v / len(out), 2)}
            for k, v in vc.items()
        }

    summary = {
        "n_events": int(len(out)),
        "n_unique_authors": int(df["pubkey"].nunique()),
        "min_age_hours": min_age_hours,
        "panel_relays": panel_relays,
        "discretization": {
            "author_burst_rate": burst_meta,
            "tag_count": tag_meta,
            "content_length": len_meta,
        },
        "marginals": marginals,
        "nip65_panel_coverage": nip65_summary,
    }

    summary_path = Path("data/processed/preprocessing_summary.json")
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    logger.info("Dataset final salvo em: %s (%d linhas x %d colunas)", out_csv, len(out), len(out.columns))
    logger.info("Resumo de pré-processamento salvo em: %s", summary_path)
    for col in FEATURE_COLUMNS:
        dist_str = ", ".join(f"{k}={v['pct']:.1f}% ({v['count']})" for k, v in marginals[col].items())
        logger.info("  %-20s | %s", col, dist_str)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Gera dataset discretizado (Tarefa 1) a partir do SQLite.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--min-age-hours", type=float, default=6.0, help="Idade mínima do evento em horas")
    args = parser.parse_args()
    main(args.config, args.min_age_hours)