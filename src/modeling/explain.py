import argparse
import json
import logging
from pathlib import Path

import graphviz
import matplotlib.pyplot as plt
import networkx as nx
import numpy as np
import pandas as pd
import yaml
from pgmpy.factors.discrete import TabularCPD
from pgmpy.inference import VariableElimination

from src.modeling.inference import BNModel, build_and_fit_model


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_explain")


def get_markov_blanket_breakdown(model: BNModel, target: str) -> dict:
    parents = sorted(model.get_parents(target))
    children = sorted(model.get_children(target))
    co_parents = sorted(
        {p for ch in children for p in model.get_parents(ch) if p != target and p not in parents}
    )
    mb_all = sorted(set(parents) | set(children) | set(co_parents))
    outside = sorted(set(model.nodes()) - set(mb_all) - {target})
    return {
        "target": target,
        "parents": parents,
        "children": children,
        "co_parents": co_parents,
        "markov_blanket": mb_all,
        "conditionally_independent_outside_mb": outside,
    }


def render_markov_blanket(model: BNModel, mb_info: dict, out_base: Path) -> None:
    target = mb_info["target"]
    mb_set = set(mb_info["markov_blanket"])

    dot = graphviz.Digraph(comment=f"Markov Blanket de {target}")
    dot.attr(
        rankdir="TB",
        dpi="300",
        labelloc="t",
        label=f"Markov Blanket de '{target}' (Tarefa 5)",
        fontsize="14",
        fontname="Helvetica",
    )
    dot.attr("node", shape="box", style="rounded,filled", fontname="Helvetica", fontsize="10")

    for n in model.nodes():
        if n == target:
            dot.node(n, fillcolor="#F5B7B1", color="#922B21", penwidth="2.5")
        elif n in mb_info["parents"]:
            dot.node(n, fillcolor="#AED6F1", color="#1B4F72", penwidth="1.8")
        elif n in mb_info["children"]:
            dot.node(n, fillcolor="#A9DFBF", color="#196F3D", penwidth="1.8")
        elif n in mb_info["co_parents"]:
            dot.node(n, fillcolor="#F9E79F", color="#7D6608", penwidth="1.8")
        else:
            dot.node(n, fillcolor="#F2F3F4", color="#ABB2B9", fontcolor="#7F8C8D", style="rounded,filled,dashed")

    for u, v in sorted(model.edges()):
        active = (u == target or v == target) or (u in mb_set and v in mb_set)
        dot.edge(u, v, color="#2C3E50" if active else "#D5D8DC", penwidth="1.5" if active else "0.8")

    out_base.parent.mkdir(parents=True, exist_ok=True)
    dot.render(str(out_base), format="png", cleanup=True)
    dot.render(str(out_base), format="pdf", cleanup=True)


def query_do_intervention(
    model: BNModel,
    target: str,
    target_state: str,
    interventions: dict[str, str],
) -> float:
    """Calcula P(target=target_state | do(interventions)) via cirurgia de grafo (Pearl)."""
    mutilated = BNModel()
    mutilated.add_nodes_from(model.nodes())

    intervened_nodes = set(interventions.keys())
    kept_edges = [(u, v) for (u, v) in model.edges() if v not in intervened_nodes]
    mutilated.add_edges_from(kept_edges)

    new_cpds = []
    for cpd in model.get_cpds():
        var = cpd.variable
        if var in intervened_nodes:
            states = list(cpd.state_names[var])
            chosen = interventions[var]
            probs = [[1.0 if st == chosen else 0.0] for st in states]
            new_cpds.append(
                TabularCPD(
                    variable=var,
                    variable_card=len(states),
                    values=probs,
                    state_names={var: states},
                )
            )
        else:
            new_cpds.append(cpd.copy())

    mutilated.add_cpds(*new_cpds)
    infer_m = VariableElimination(mutilated)
    q = infer_m.query([target], show_progress=False)
    idx = q.state_names[target].index(target_state)
    return float(q.values[idx])


def main(config_path: str, structures_path: str, model_key: str) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    with open(structures_path, "r", encoding="utf-8") as f:
        struct_data = json.load(f)

    df = pd.read_csv(cfg["preprocessing"]["output_csv"], dtype=str)
    nodes = struct_data["nodes"]
    edges = [tuple(e) for e in struct_data["structures"][model_key]["edges"]]
    model = build_and_fit_model(nodes, edges, df, method="bdeu", equivalent_sample_size=10.0)
    infer = VariableElimination(model)

    target = "accepted_curated"
    target_state = "Sim"
    available_states = {col: sorted(df[col].unique().tolist()) for col in nodes}

    # 1. Markov Blanket
    mb_curated = get_markov_blanket_breakdown(model, "accepted_curated")
    mb_reach = get_markov_blanket_breakdown(model, "relay_reach")
    render_markov_blanket(model, mb_curated, Path("report/figures/markov_blanket_accepted"))
    logger.info("Markov Blanket de %s: %s", target, mb_curated["markov_blanket"])

    # 2. Análise de Sensibilidade (variação de P(accepted_curated=Sim) por cada variável isolada)
    base_q = infer.query([target], show_progress=False)
    base_prob = float(base_q.values[base_q.state_names[target].index(target_state)])

    sensitivity = []
    for var in nodes:
        if var == target:
            continue
        state_probs = {}
        for st in available_states[var]:
            q = infer.query([target], evidence={var: st}, show_progress=False)
            p = float(q.values[q.state_names[target].index(target_state)])
            state_probs[st] = round(p, 4)
        p_min = min(state_probs.values())
        p_max = max(state_probs.values())
        sensitivity.append(
            {
                "variable": var,
                "in_markov_blanket": var in mb_curated["markov_blanket"],
                "min_prob": p_min,
                "max_prob": p_max,
                "swing": round(p_max - p_min, 4),
                "by_state": state_probs,
            }
        )
    sensitivity.sort(key=lambda x: x["swing"], reverse=True)

    # Gráfico de sensibilidade
    fig, ax = plt.subplots(figsize=(9, 5.5), dpi=300)
    vars_plot = [s["variable"] for s in sensitivity]
    swings = [s["swing"] * 100 for s in sensitivity]
    colors = ["#2E86C1" if s["in_markov_blanket"] else "#AEB6BF" for s in sensitivity]
    y_pos = np.arange(len(vars_plot))
    ax.barh(y_pos, swings, color=colors)
    ax.set_yticks(y_pos)
    ax.set_yticklabels(vars_plot, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("Amplitude de variação em P(accepted_curated = Sim) [pontos percentuais]")
    ax.set_title("Análise de Sensibilidade — Azul: no Markov Blanket | Cinza: fora do MB")
    ax.grid(axis="x", linestyle="--", alpha=0.4)
    plt.tight_layout()
    sens_path = Path("report/figures/sensitivity_analysis.png")
    plt.savefig(sens_path, dpi=300)
    plt.savefig(sens_path.with_suffix(".pdf"))
    plt.close()

    # 3. Contrafactuais: Observacional P(Y|X) vs. Intervencionista P(Y|do(X))
    interventions_to_test = [
        ("author_in_wot", "1_grau"),
        ("author_in_wot", "2_grau"),
        ("author_in_wot", "Fora"),
        ("has_pow_nip13", "Sim"),
        ("has_pow_nip13", "Nao"),
        ("author_burst_rate", "Baixo"),
        ("author_burst_rate", "Alto"),
        ("author_has_nip05", "Sim"),
        ("author_uses_nip65", "Sim"),
        ("tag_count", "Alto"),
    ]
    counterfactuals = []
    for var, st in interventions_to_test:
        if st not in available_states.get(var, []):
            continue
        q_obs = infer.query([target], evidence={var: st}, show_progress=False)
        p_obs = float(q_obs.values[q_obs.state_names[target].index(target_state)])
        p_do = query_do_intervention(model, target, target_state, {var: st})
        counterfactuals.append(
            {
                "intervention": f"do({var} = {st})",
                "p_observational": round(p_obs, 4),
                "p_interventional_do": round(p_do, 4),
                "diff_do_minus_obs": round(p_do - p_obs, 4),
                "lift_vs_baseline": round(p_do - base_prob, 4),
            }
        )

    # 4. Explicação detalhada de uma predição específica (sequencial + caminhos + linguagem natural)
    case_evidence = {
        "author_in_wot": "Fora",
        "author_has_profile": "Nao",
        "author_burst_rate": "Alto",
        "tag_count": "Alto",
        "has_pow_nip13": "Nao",
    }
    case_evidence = {k: v for k, v in case_evidence.items() if v in available_states.get(k, [])}

    step_trace = [{"step": "Baseline (sem evidência)", "p_accepted_sim": round(base_prob, 4)}]
    running_ev = {}
    for k, v in case_evidence.items():
        running_ev[k] = v
        q_step = infer.query([target], evidence=running_ev, show_progress=False)
        p_step = float(q_step.values[q_step.state_names[target].index(target_state)])
        step_trace.append({"step": f"+ {k}={v}", "p_accepted_sim": round(p_step, 4)})

    final_prob = step_trace[-1]["p_accepted_sim"]

    # Caminhos não-direcionados entre as evidências do caso e o nó alvo
    undirected = nx.Graph(list(model.edges()))
    influence_paths = {}
    for ev_var in case_evidence:
        if ev_var in undirected and target in undirected:
            paths = list(nx.all_simple_paths(undirected, source=ev_var, target=target, cutoff=4))
            influence_paths[ev_var] = [" -- ".join(p) for p in paths[:5]]

    nl_explanation = (
        f"Para um evento publicado por um autor com perfil {case_evidence}, a rede estima "
        f"P(accepted_curated = Sim) = {final_prob * 100:.2f}%, frente à taxa base de {base_prob * 100:.2f}% "
        f"(variação de {(final_prob - base_prob) * 100:+.2f} pontos percentuais). "
        f"O Markov Blanket aprendido de 'accepted_curated' contém {len(mb_curated['markov_blanket'])} variáveis "
        f"({', '.join(mb_curated['markov_blanket'])}), isolando o desfecho de "
        f"{len(mb_curated['conditionally_independent_outside_mb'])} variáveis restantes. "
        f"Na análise de sensibilidade, os fatores com maior poder de deslocamento sobre a aceitação são "
        f"{', '.join(s['variable'] for s in sensitivity[:3])}."
    )

    out_data = {
        "model_used": model_key,
        "baseline_p_accepted_sim": round(base_prob, 4),
        "markov_blanket_accepted_curated": mb_curated,
        "markov_blanket_relay_reach": mb_reach,
        "sensitivity_analysis": sensitivity,
        "counterfactuals_do_calculus": counterfactuals,
        "specific_case_explanation": {
            "evidence": case_evidence,
            "sequential_update_trace": step_trace,
            "influence_paths_to_target": influence_paths,
            "natural_language_explanation": nl_explanation,
        },
    }

    out_path = Path("data/processed/explain_results.json")
    out_path.write_text(json.dumps(out_data, indent=2, ensure_ascii=False), encoding="utf-8")
    logger.info("Explicabilidade salva em: %s", out_path)
    logger.info("Resumo NL: %s", nl_explanation)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tarefa 5: Markov Blanket, Sensibilidade e Contrafactuais.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--structures", default="data/processed/learned_structures.json")
    parser.add_argument("--model", default="hc_bic", choices=["hc_bic", "pc", "manual"])
    args = parser.parse_args()
    main(args.config, args.structures, args.model)