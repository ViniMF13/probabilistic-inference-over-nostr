import argparse
import inspect
import json
import logging
import time
from pathlib import Path

import graphviz
import pandas as pd
import yaml
from pgmpy.base import DAG
from pgmpy.estimators import HillClimbSearch, PC

try:
    from pgmpy.structure_score import BIC as BicScorer
except ImportError:
    try:
        from pgmpy.estimators import BIC as BicScorer
    except ImportError:
        from pgmpy.estimators import BicScore as BicScorer


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_structure")

LAYER_COLORS = {
    "author_in_wot": "#D6EAF8",
    "author_has_profile": "#D6EAF8",
    "author_has_nip05": "#D6EAF8",
    "author_uses_nip65": "#D6EAF8",
    "author_burst_rate": "#D6EAF8",
    "is_reply": "#FCF3CF",
    "has_pow_nip13": "#FCF3CF",
    "tag_count": "#FCF3CF",
    "content_length": "#FCF3CF",
    "has_url_or_media": "#FCF3CF",
    "accepted_curated": "#D5F5E3",
    "relay_reach": "#D5F5E3",
    "has_engagement": "#D5F5E3",
}


def render_dag(nodes: list[str], edges: list[tuple[str, str]], title: str, out_base: Path) -> None:
    dot = graphviz.Digraph(comment=title)
    dot.attr(rankdir="TB", dpi="300", labelloc="t", label=title, fontsize="14", fontname="Helvetica")
    dot.attr("node", shape="box", style="rounded,filled", fontname="Helvetica", fontsize="10")
    dot.attr("edge", color="#2C3E50", arrowsize="0.8")

    for n in nodes:
        border = "#C0392B" if n == "accepted_curated" else "#34495E"
        penwidth = "2.2" if n == "accepted_curated" else "1.1"
        dot.node(n, fillcolor=LAYER_COLORS.get(n, "#EAECEE"), color=border, penwidth=penwidth)

    for u, v in sorted(edges):
        dot.edge(u, v)

    out_base.parent.mkdir(parents=True, exist_ok=True)
    dot.render(str(out_base), format="png", cleanup=True)
    dot.render(str(out_base), format="pdf", cleanup=True)


def compare_dags(ref_edges: set[tuple[str, str]], cand_edges: set[tuple[str, str]]) -> dict:
    exact_match = sorted(ref_edges & cand_edges)
    reversed_edges = sorted((u, v) for (u, v) in cand_edges if (v, u) in ref_edges)
    only_in_ref = sorted(
        (u, v) for (u, v) in ref_edges if (u, v) not in cand_edges and (v, u) not in cand_edges
    )
    only_in_cand = sorted(
        (u, v) for (u, v) in cand_edges if (u, v) not in ref_edges and (v, u) not in ref_edges
    )

    ref_skel = {frozenset(e) for e in ref_edges}
    cand_skel = {frozenset(e) for e in cand_edges}
    skel_tp = len(ref_skel & cand_skel)
    skel_prec = skel_tp / max(len(cand_skel), 1)
    skel_rec = skel_tp / max(len(ref_skel), 1)
    skel_f1 = 2 * skel_prec * skel_rec / max(skel_prec + skel_rec, 1e-9)

    shd = len(only_in_ref) + len(only_in_cand) + len(reversed_edges)

    return {
        "n_edges_ref": len(ref_edges),
        "n_edges_cand": len(cand_edges),
        "exact_match_count": len(exact_match),
        "reversed_count": len(reversed_edges),
        "missing_from_cand_count": len(only_in_ref),
        "extra_in_cand_count": len(only_in_cand),
        "shd": shd,
        "skeleton_precision": round(skel_prec, 4),
        "skeleton_recall": round(skel_rec, 4),
        "skeleton_f1": round(skel_f1, 4),
        "exact_match": exact_match,
        "reversed": reversed_edges,
        "missing_from_cand": only_in_ref,
        "extra_in_cand": only_in_cand,
    }


def run_dsep_checks(dag: DAG) -> dict[str, bool]:
    checks = [
        ("chain_wot_nip05_uncond", "author_in_wot", "author_has_nip05", None),
        ("chain_wot_nip05_given_profile", "author_in_wot", "author_has_nip05", ["author_has_profile"]),
        ("fork_tags_url_uncond", "tag_count", "has_url_or_media", None),
        ("fork_tags_url_given_burst", "tag_count", "has_url_or_media", ["author_burst_rate"]),
        ("collider_pow_wot_uncond", "has_pow_nip13", "author_in_wot", None),
        ("collider_pow_wot_given_curated", "has_pow_nip13", "author_in_wot", ["accepted_curated"]),
    ]
    out = {}
    for name, u, v, obs in checks:
        if u in dag.nodes() and v in dag.nodes():
            obs_valid = [z for z in (obs or []) if z in dag.nodes()]
            out[name] = bool(dag.is_dconnected(u, v, observed=obs_valid or None))
    return out


def estimate_pc_dag(
    df: pd.DataFrame,
    alpha: float,
    max_cond_vars: int,
    n_jobs: int,
    variant: str,
) -> DAG:
    pc_estimator = PC(df)
    sig_params = inspect.signature(pc_estimator.estimate).parameters

    kwargs = {
        "variant": variant,
        "ci_test": "chi_square",
        "significance_level": alpha,
        "max_cond_vars": max_cond_vars,
        "return_type": "dag",
        "n_jobs": n_jobs,
        "show_progress": True,
    }
    filtered_kwargs = {k: v for k, v in kwargs.items() if k in sig_params}

    try:
        pc_raw = pc_estimator.estimate(**filtered_kwargs)
    except Exception as exc:
        if filtered_kwargs.get("variant") == "parallel":
            logger.warning(
                "PC paralelo falhou (%s: %s). Alternando para variant='stable'...",
                type(exc).__name__,
                exc,
            )
            filtered_kwargs["variant"] = "stable"
            pc_raw = pc_estimator.estimate(**filtered_kwargs)
        else:
            raise

    if hasattr(pc_raw, "to_dag") and not isinstance(pc_raw, DAG):
        return pc_raw.to_dag()
    return pc_raw


def main(
    config_path: str,
    manual_dag_path: str,
    hc_max_indegree: int,
    pc_alpha: float,
    pc_max_cond_vars: int,
    pc_variant: str,
    n_jobs: int,
) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    with open(manual_dag_path, "r", encoding="utf-8") as f:
        manual_edges = [tuple(e) for e in yaml.safe_load(f)["edges"]]

    df = pd.read_csv(cfg["preprocessing"]["output_csv"], dtype=str)
    nodes = list(df.columns)
    bic = BicScorer(df)

    # 1. DAG Manual (Tarefa 2)
    dag_manual = DAG()
    dag_manual.add_nodes_from(nodes)
    dag_manual.add_edges_from(manual_edges)
    score_manual = float(bic.score(dag_manual))
    render_dag(nodes, manual_edges, "DAG Manual Elicitado (Tarefa 2)", Path("report/figures/dag_manual"))
    logger.info("DAG Manual | Arestas: %d | BIC: %.2f", len(manual_edges), score_manual)

    # 2. Hill-Climbing + BIC (Tarefa 3 - Método 1)
    logger.info("Aprendendo estrutura com Hill-Climbing + BIC (max_indegree=%d)...", hc_max_indegree)
    t0 = time.monotonic()
    hc = HillClimbSearch(df)
    dag_hc = hc.estimate(
        scoring_method="bic-d",
        max_indegree=hc_max_indegree,
        show_progress=True,
    )
    hc_edges = list(dag_hc.edges())
    dag_hc_full = DAG()
    dag_hc_full.add_nodes_from(nodes)
    dag_hc_full.add_edges_from(hc_edges)
    score_hc = float(bic.score(dag_hc_full))
    hc_elapsed = time.monotonic() - t0
    render_dag(nodes, hc_edges, "DAG Aprendido — Hill-Climbing + BIC (Tarefa 3)", Path("report/figures/dag_hc_bic"))
    logger.info("Hill-Climbing + BIC | Arestas: %d | BIC: %.2f | Tempo: %.1fs", len(hc_edges), score_hc, hc_elapsed)

    # 3. Algoritmo PC com teste Qui-Quadrado (Tarefa 3 - Método 2)
    logger.info(
        "Aprendendo estrutura com Algoritmo PC (variant=%s, alpha=%g, max_cond_vars=%d, n_jobs=%d)...",
        pc_variant,
        pc_alpha,
        pc_max_cond_vars,
        n_jobs,
    )
    t1 = time.monotonic()
    dag_pc = estimate_pc_dag(
        df=df,
        alpha=pc_alpha,
        max_cond_vars=pc_max_cond_vars,
        n_jobs=n_jobs,
        variant=pc_variant,
    )
    pc_edges = list(dag_pc.edges())
    dag_pc_full = DAG()
    dag_pc_full.add_nodes_from(nodes)
    dag_pc_full.add_edges_from(pc_edges)
    score_pc = float(bic.score(dag_pc_full))
    pc_elapsed = time.monotonic() - t1
    render_dag(nodes, pc_edges, "DAG Aprendido — Algoritmo PC (Tarefa 3)", Path("report/figures/dag_pc"))
    logger.info("Algoritmo PC | Arestas: %d | BIC: %.2f | Tempo: %.1fs", len(pc_edges), score_pc, pc_elapsed)

    # 4. Comparação estrutural e testes de d-separação
    comp_manual_hc = compare_dags(set(manual_edges), set(hc_edges))
    comp_manual_pc = compare_dags(set(manual_edges), set(pc_edges))
    comp_hc_pc = compare_dags(set(hc_edges), set(pc_edges))

    results = {
        "nodes": nodes,
        "hyperparameters": {
            "hc_max_indegree": hc_max_indegree,
            "pc_variant": pc_variant,
            "pc_alpha": pc_alpha,
            "pc_max_cond_vars": pc_max_cond_vars,
            "n_jobs": n_jobs,
            "hc_elapsed_sec": round(hc_elapsed, 2),
            "pc_elapsed_sec": round(pc_elapsed, 2),
        },
        "structures": {
            "manual": {"edges": [list(e) for e in manual_edges], "bic": round(score_manual, 2)},
            "hc_bic": {"edges": [list(e) for e in hc_edges], "bic": round(score_hc, 2)},
            "pc": {"edges": [list(e) for e in pc_edges], "bic": round(score_pc, 2)},
        },
        "comparisons": {
            "manual_vs_hc_bic": comp_manual_hc,
            "manual_vs_pc": comp_manual_pc,
            "hc_bic_vs_pc": comp_hc_pc,
        },
        "d_connected_checks": {
            "manual": run_dsep_checks(dag_manual),
            "hc_bic": run_dsep_checks(dag_hc_full),
            "pc": run_dsep_checks(dag_pc_full),
        },
    }

    out_path = Path("data/processed/learned_structures.json")
    out_path.write_text(json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("Comparação estrutural salva em: %s", out_path)
    logger.info(
        "Resumo SHD | Manual vs HC-BIC: %d (F1 esqueleto=%.3f) | Manual vs PC: %d (F1 esqueleto=%.3f) | HC vs PC: %d",
        comp_manual_hc["shd"],
        comp_manual_hc["skeleton_f1"],
        comp_manual_pc["shd"],
        comp_manual_pc["skeleton_f1"],
        comp_hc_pc["shd"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tarefas 2 e 3: DAG manual, Hill-Climbing+BIC e PC.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--manual-dag", default="config/dag_manual.yaml", help="YAML do DAG manual")
    parser.add_argument("--hc-max-indegree", type=int, default=4, help="Máximo de pais por nó no Hill-Climbing")
    parser.add_argument("--pc-alpha", type=float, default=0.001, help="Nível de significância do teste chi-square no PC")
    parser.add_argument("--pc-max-cond-vars", type=int, default=3, help="Tamanho máximo do conjunto condicionante no PC")
    parser.add_argument("--pc-variant", default="parallel", choices=["parallel", "stable", "orig"])
    parser.add_argument("--n-jobs", type=int, default=-1, help="Núcleos de CPU usados pelo PC paralelo")
    args = parser.parse_args()
    main(
        config_path=args.config,
        manual_dag_path=args.manual_dag,
        hc_max_indegree=args.hc_max_indegree,
        pc_alpha=args.pc_alpha,
        pc_max_cond_vars=args.pc_max_cond_vars,
        pc_variant=args.pc_variant,
        n_jobs=args.n_jobs,
    )