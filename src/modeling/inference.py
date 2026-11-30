import argparse
import json
import logging
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import yaml
from pgmpy.estimators import BayesianEstimator, MaximumLikelihoodEstimator
from pgmpy.inference import VariableElimination

try:
    from pgmpy.models import DiscreteBayesianNetwork as BNModel
except ImportError:
    from pgmpy.models import BayesianNetwork as BNModel


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_inference")


def build_and_fit_model(
    nodes: list[str],
    edges: list[tuple[str, str]],
    df: pd.DataFrame,
    method: str = "bdeu",
    equivalent_sample_size: float = 10.0,
) -> BNModel:
    model = BNModel()
    model.add_nodes_from(nodes)
    model.add_edges_from(edges)

    state_names = {col: sorted(df[col].unique().tolist()) for col in nodes}

    if method == "mle":
        try:
            estimator = MaximumLikelihoodEstimator(model, df, state_names=state_names)
        except TypeError:
            estimator = MaximumLikelihoodEstimator(model, df)
        cpds = estimator.get_parameters()
    else:
        try:
            estimator = BayesianEstimator(model, df, state_names=state_names)
        except TypeError:
            estimator = BayesianEstimator(model, df)
        cpds = estimator.get_parameters(
            prior_type="BDeu",
            equivalent_sample_size=equivalent_sample_size,
        )

    model.add_cpds(*cpds)
    return model


def count_cpd_anomalies(model: BNModel) -> dict:
    total_cells = 0
    zero_cells = 0
    nan_cells = 0
    for cpd in model.get_cpds():
        vals = np.asarray(cpd.values, dtype=float)
        total_cells += vals.size
        nan_cells += int(np.isnan(vals).sum())
        zero_cells += int((vals == 0.0).sum())
    return {
        "total_cpd_cells": total_cells,
        "zero_cells": zero_cells,
        "nan_cells": nan_cells,
    }


def factor_to_dict(factor) -> dict[str, float]:
    var = factor.variables[0]
    states = factor.state_names[var]
    return {str(st): round(float(val), 4) for st, val in zip(states, factor.values)}


def main(config_path: str, structures_path: str, model_key: str) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    with open(structures_path, "r", encoding="utf-8") as f:
        struct_data = json.load(f)

    df = pd.read_csv(cfg["preprocessing"]["output_csv"], dtype=str)
    nodes = struct_data["nodes"]
    edges = [tuple(e) for e in struct_data["structures"][model_key]["edges"]]

    # Comparação MLE vs. BDeu (justificativa técnica para a Tarefa 4)
    model_mle = build_and_fit_model(nodes, edges, df, method="mle")
    model_bdeu = build_and_fit_model(nodes, edges, df, method="bdeu", equivalent_sample_size=10.0)

    mle_stats = count_cpd_anomalies(model_mle)
    bdeu_stats = count_cpd_anomalies(model_bdeu)
    logger.info("Diagnóstico CPT | MLE: %s | BDeu(ESS=10): %s", mle_stats, bdeu_stats)

    infer = VariableElimination(model_bdeu)
    available_states = {col: set(df[col].unique()) for col in nodes}

    # --- Pergunta 1 (Preditiva): Impacto de WoT e PoW (NIP-13) em accepted_curated e relay_reach ---
    q1_scenarios = [
        ("Marginal (sem evidência)", {}),
        ("Fora WoT + Sem PoW", {"author_in_wot": "Fora", "has_pow_nip13": "Nao"}),
        ("Fora WoT + Com PoW", {"author_in_wot": "Fora", "has_pow_nip13": "Sim"}),
        ("2º Grau WoT + Sem PoW", {"author_in_wot": "2_grau", "has_pow_nip13": "Nao"}),
        ("1º Grau WoT + Sem PoW", {"author_in_wot": "1_grau", "has_pow_nip13": "Nao"}),
        ("1º Grau + NIP-65 + NIP-05", {"author_in_wot": "1_grau", "author_uses_nip65": "Sim", "author_has_nip05": "Sim"}),
    ]

    q1_results = {}
    for label, ev in q1_scenarios:
        if all(val in available_states[k] for k, val in ev.items()):
            p_cur = factor_to_dict(infer.query(["accepted_curated"], evidence=ev or None, show_progress=False))
            p_reach = factor_to_dict(infer.query(["relay_reach"], evidence=ev or None, show_progress=False))
            q1_results[label] = {"evidence": ev, "accepted_curated": p_cur, "relay_reach": p_reach}

    # --- Pergunta 2 (Diagnóstica): Isolado + Não Curado + Sem Engajamento -> Burst e Tags ---
    diag_ev = {
        "accepted_curated": "Nao",
        "relay_reach": "Isolado",
        "has_engagement": "Nao",
    }
    q2_results = {
        "prior_burst_rate": factor_to_dict(infer.query(["author_burst_rate"], show_progress=False)),
        "posterior_burst_rate": factor_to_dict(
            infer.query(["author_burst_rate"], evidence=diag_ev, show_progress=False)
        ),
        "prior_tag_count": factor_to_dict(infer.query(["tag_count"], show_progress=False)),
        "posterior_tag_count": factor_to_dict(
            infer.query(["tag_count"], evidence=diag_ev, show_progress=False)
        ),
        "prior_wot": factor_to_dict(infer.query(["author_in_wot"], show_progress=False)),
        "posterior_wot": factor_to_dict(
            infer.query(["author_in_wot"], evidence=diag_ev, show_progress=False)
        ),
    }

    # --- Pergunta Extra (Explaining Away): Aceito em curado dado Fora da WoT vs 1º Grau ---
    q3_explaining_away = {}
    for label, ev in [
        ("Prior has_pow_nip13", {}),
        ("Aceito em curado + 1º Grau", {"accepted_curated": "Sim", "author_in_wot": "1_grau"}),
        ("Aceito em curado + Fora WoT", {"accepted_curated": "Sim", "author_in_wot": "Fora"}),
    ]:
        if all(val in available_states[k] for k, val in ev.items()):
            q3_explaining_away[label] = factor_to_dict(
                infer.query(["has_pow_nip13"], evidence=ev or None, show_progress=False)
            )

    # Gráfico resumo para o relatório
    fig, axes = plt.subplots(1, 2, figsize=(13, 5), dpi=300)

    labels_q1 = list(q1_results.keys())
    p_sim_cur = [q1_results[k]["accepted_curated"].get("Sim", 0.0) * 100 for k in labels_q1]
    p_amplo = [q1_results[k]["relay_reach"].get("Amplo", 0.0) * 100 for k in labels_q1]

    y_pos = np.arange(len(labels_q1))
    axes[0].barh(y_pos - 0.18, p_sim_cur, height=0.35, label="P(accepted_curated = Sim)", color="#2E86C1")
    axes[0].barh(y_pos + 0.18, p_amplo, height=0.35, label="P(relay_reach = Amplo)", color="#28B463")
    axes[0].set_yticks(y_pos)
    axes[0].set_yticklabels(labels_q1, fontsize=8.5)
    axes[0].invert_yaxis()
    axes[0].set_xlabel("Probabilidade (%)")
    axes[0].set_title("Inferência Preditiva (Pergunta 1)")
    axes[0].legend(fontsize=8)
    axes[0].grid(axis="x", linestyle="--", alpha=0.4)

    burst_cats = ["Baixo", "Medio", "Alto"]
    prior_b = [q2_results["prior_burst_rate"].get(c, 0.0) * 100 for c in burst_cats]
    post_b = [q2_results["posterior_burst_rate"].get(c, 0.0) * 100 for c in burst_cats]
    x_pos = np.arange(len(burst_cats))
    axes[1].bar(x_pos - 0.18, prior_b, width=0.35, label="Prior (Geral)", color="#85929E")
    axes[1].bar(x_pos + 0.18, post_b, width=0.35, label="Posterior (Isolado + Não Curado + Sem Engaj.)", color="#CB4335")
    axes[1].set_xticks(x_pos)
    axes[1].set_xticklabels(burst_cats)
    axes[1].set_ylabel("Probabilidade (%)")
    axes[1].set_title("Inferência Diagnóstica — author_burst_rate (Pergunta 2)")
    axes[1].legend(fontsize=8)
    axes[1].grid(axis="y", linestyle="--", alpha=0.4)

    plt.tight_layout()
    fig_path = Path("report/figures/inference_queries.png")
    fig_path.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(fig_path, dpi=300)
    plt.savefig(fig_path.with_suffix(".pdf"))
    plt.close()

    output = {
        "model_used": model_key,
        "parameter_estimation_comparison": {"mle": mle_stats, "bdeu_ess10": bdeu_stats},
        "question_1_predictive": q1_results,
        "question_2_diagnostic": q2_results,
        "question_3_explaining_away": q3_explaining_away,
    }
    out_path = Path("data/processed/inference_results.json")
    out_path.write_text(json.dumps(output, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("Resultados de inferência salvos em: %s", out_path)
    logger.info("Gráfico salvo em: %s", fig_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tarefa 4: Estimação de CPTs (BDeu vs MLE) e Inferência.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--structures", default="data/processed/learned_structures.json")
    parser.add_argument("--model", default="hc_bic", choices=["hc_bic", "pc", "manual"])
    args = parser.parse_args()
    main(args.config, args.structures, args.model)