import argparse
import asyncio
import json
import logging
import re
import time
import uuid
from collections import defaultdict

import websockets
import yaml

from src.collect.db import init_db


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_wot")

HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def is_hex64(value: object) -> bool:
    return isinstance(value, str) and bool(HEX64_RE.match(value))


def chunked(items: list[str], size: int) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def is_newer_replaceable(candidate: dict, current: dict | None) -> bool:
    if current is None:
        return True
    if candidate["created_at"] != current["created_at"]:
        return candidate["created_at"] > current["created_at"]
    return candidate["id"] < current["id"]


async def fetch_kind3_from_relay(
    relay_url: str,
    author_batches: list[list[str]],
    timeout_per_batch: float = 8.0,
) -> dict[str, dict]:
    latest_by_pubkey: dict[str, dict] = {}
    batch_idx = 0

    while batch_idx < len(author_batches):
        try:
            async with websockets.connect(
                relay_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=8 * 1024 * 1024,
            ) as ws:
                while batch_idx < len(author_batches):
                    batch = author_batches[batch_idx]
                    sub_id = f"wot-{uuid.uuid4().hex[:8]}"
                    await ws.send(json.dumps(["REQ", sub_id, {"kinds": [3], "authors": batch}]))

                    deadline = time.monotonic() + timeout_per_batch
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                        except asyncio.TimeoutError:
                            break

                        try:
                            msg = json.loads(raw)
                        except json.JSONDecodeError:
                            continue

                        if not isinstance(msg, list) or len(msg) < 2:
                            continue

                        msg_type = msg[0]
                        if msg_type == "EVENT" and len(msg) >= 3 and msg[1] == sub_id:
                            ev = msg[2]
                            if (
                                isinstance(ev, dict)
                                and ev.get("kind") == 3
                                and is_hex64(ev.get("pubkey"))
                                and is_hex64(ev.get("id"))
                                and isinstance(ev.get("created_at"), int)
                                and isinstance(ev.get("tags"), list)
                            ):
                                pk = ev["pubkey"].lower()
                                if is_newer_replaceable(ev, latest_by_pubkey.get(pk)):
                                    latest_by_pubkey[pk] = ev
                        elif msg_type == "EOSE" and msg[1] == sub_id:
                            break
                        elif msg_type == "CLOSED" and msg[1] == sub_id:
                            break

                    try:
                        await ws.send(json.dumps(["CLOSE", sub_id]))
                    except Exception:
                        pass

                    batch_idx += 1
                    await asyncio.sleep(0.10)
        except Exception as exc:
            logger.warning(
                "Relay %s interrompido no lote %d/%d (%s: %s).",
                relay_url,
                batch_idx + 1,
                len(author_batches),
                type(exc).__name__,
                exc,
            )
            break

    return latest_by_pubkey


async def fetch_contact_lists(
    relay_urls: list[str],
    pubkeys: list[str],
    batch_size: int = 150,
    timeout_per_batch: float = 8.0,
) -> dict[str, dict]:
    if not pubkeys:
        return {}

    batches = chunked(pubkeys, batch_size)
    results = await asyncio.gather(
        *[fetch_kind3_from_relay(url, batches, timeout_per_batch=timeout_per_batch) for url in relay_urls]
    )

    merged: dict[str, dict] = {}
    for relay_map in results:
        for pk, ev in relay_map.items():
            if is_newer_replaceable(ev, merged.get(pk)):
                merged[pk] = ev
    return merged


def extract_followed_pubkeys(ev: dict) -> set[str]:
    followed: set[str] = set()
    for tag in ev.get("tags", []):
        if isinstance(tag, list) and len(tag) >= 2 and tag[0] == "p" and is_hex64(tag[1]):
            followed.add(tag[1].lower())
    return followed


def save_wot_nodes(conn, distances: dict[str, int], replace: bool = False) -> None:
    if replace:
        conn.execute("DELETE FROM wot_nodes")
    now = time.time()
    rows = [(pk, hop, now) for pk, hop in distances.items()]
    conn.executemany(
        """
        INSERT INTO wot_nodes (pubkey, hop_distance, discovered_at)
        VALUES (?, ?, ?)
        ON CONFLICT(pubkey) DO UPDATE SET
            hop_distance = MIN(wot_nodes.hop_distance, excluded.hop_distance),
            discovered_at = excluded.discovered_at
        """,
        rows,
    )
    conn.commit()


async def main(config_path: str, batch_size: int, timeout: float, replace: bool) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    db_path = cfg["collection"]["sqlite_path"]
    max_hops = int(cfg["wot"].get("max_hops", 2))
    raw_seeds = cfg["wot"].get("seed_pubkeys_hex", [])
    seeds = sorted({s.lower() for s in raw_seeds if is_hex64(s)})

    if not seeds:
        raise ValueError("Nenhuma pubkey hex válida encontrada em wot.seed_pubkeys_hex.")

    relay_urls = list(
        dict.fromkeys(entry["url"] for entries in cfg["relays"].values() for entry in entries)
    )

    conn = init_db(db_path)
    distances: dict[str, int] = {pk: 0 for pk in seeds}
    frontier = list(seeds)

    logger.info(
        "Construindo WoT | Sementes: %d | Max hops: %d | Relays: %d",
        len(seeds),
        max_hops,
        len(relay_urls),
    )

    for hop in range(1, max_hops + 1):
        logger.info("Hop %d: consultando kind:3 para %d pubkeys...", hop, len(frontier))
        t0 = time.monotonic()
        contact_events = await fetch_contact_lists(
            relay_urls=relay_urls,
            pubkeys=frontier,
            batch_size=batch_size,
            timeout_per_batch=timeout,
        )

        next_frontier: list[str] = []
        for ev in contact_events.values():
            for followed_pk in extract_followed_pubkeys(ev):
                if followed_pk not in distances:
                    distances[followed_pk] = hop
                    next_frontier.append(followed_pk)

        logger.info(
            "Hop %d concluído em %.1fs | Listas kind:3 obtidas: %d/%d | Novos nós: %d",
            hop,
            time.monotonic() - t0,
            len(contact_events),
            len(frontier),
            len(next_frontier),
        )
        frontier = next_frontier
        if not frontier:
            break

    save_wot_nodes(conn, distances, replace=replace)

    counts = defaultdict(int)
    for hop in distances.values():
        counts[hop] += 1

    logger.info("WoT gravada no SQLite (%d pubkeys totais):", len(distances))
    for hop in sorted(counts):
        logger.info("  Hop %d: %d pubkeys", hop, counts[hop])

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Constrói grafo Web of Trust (kind:3) no SQLite.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--batch-size", type=int, default=150, help="Autores por filtro REQ")
    parser.add_argument("--timeout", type=float, default=8.0, help="Timeout por lote em segundos")
    parser.add_argument("--replace", action="store_true", help="Limpa wot_nodes antes de gravar")
    args = parser.parse_args()
    asyncio.run(main(args.config, args.batch_size, args.timeout, args.replace))