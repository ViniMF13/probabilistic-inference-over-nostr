import argparse
import asyncio
import json
import logging
import time
import uuid

import websockets
import yaml

from src.collect.db import init_db


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_verify")


def chunked(items: list[str], size: int) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


async def verify_single_relay(
    relay_url: str,
    relay_group: str,
    missing_ids: list[str],
    batch_size: int = 100,
    timeout_per_batch: float = 8.0,
) -> list[tuple[str, str, str, float]]:
    if not missing_ids:
        return []

    batches = chunked(missing_ids, batch_size)
    found_rows: list[tuple[str, str, str, float]] = []
    seen_local: set[str] = set()
    batch_idx = 0

    while batch_idx < len(batches):
        try:
            async with websockets.connect(
                relay_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=8 * 1024 * 1024,
            ) as ws:
                while batch_idx < len(batches):
                    batch = batches[batch_idx]
                    batch_set = set(batch)
                    sub_id = f"ver-{uuid.uuid4().hex[:8]}"
                    await ws.send(json.dumps(["REQ", sub_id, {"ids": batch}]))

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
                            if isinstance(ev, dict):
                                ev_id = ev.get("id")
                                if (
                                    isinstance(ev_id, str)
                                    and ev_id in batch_set
                                    and ev_id not in seen_local
                                ):
                                    seen_local.add(ev_id)
                                    found_rows.append((ev_id, relay_url, relay_group, time.time()))
                        elif msg_type == "EOSE" and msg[1] == sub_id:
                            break
                        elif msg_type == "CLOSED" and msg[1] == sub_id:
                            logger.debug("CLOSED em %s: %s", relay_url, msg[2] if len(msg) > 2 else "")
                            break

                    try:
                        await ws.send(json.dumps(["CLOSE", sub_id]))
                    except Exception:
                        pass

                    batch_idx += 1
                    if batch_idx % 25 == 0 or batch_idx == len(batches):
                        logger.info(
                            "%-28s | lote %3d/%3d | novos avistamentos: %d",
                            relay_url,
                            batch_idx,
                            len(batches),
                            len(found_rows),
                        )
                    await asyncio.sleep(0.10)
        except Exception as exc:
            logger.warning(
                "Relay %s interrompido no lote %d/%d (%s: %s). Encerrando este relay.",
                relay_url,
                batch_idx + 1,
                len(batches),
                type(exc).__name__,
                exc,
            )
            break

    return found_rows


async def main(config_path: str, only_curated: bool, batch_size: int, timeout: float) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    conn = init_db(cfg["collection"]["sqlite_path"])
    all_ids = [row[0] for row in conn.execute("SELECT event_id FROM events")]
    if not all_ids:
        logger.warning("Nenhum evento na tabela events.")
        conn.close()
        return

    relay_list = [
        (entry["url"], group_name)
        for group_name, entries in cfg["relays"].items()
        if not (only_curated and group_name != "curated_or_paid")
        for entry in entries
    ]

    logger.info(
        "Iniciando checagem retrospectiva de %d eventos em %d relays (only_curated=%s)...",
        len(all_ids),
        len(relay_list),
        only_curated,
    )

    tasks = []
    for relay_url, relay_group in relay_list:
        already_seen = {
            row[0]
            for row in conn.execute(
                "SELECT event_id FROM event_sightings WHERE relay_url = ?",
                (relay_url,),
            )
        }
        missing = [ev_id for ev_id in all_ids if ev_id not in already_seen]
        tasks.append(
            verify_single_relay(
                relay_url=relay_url,
                relay_group=relay_group,
                missing_ids=missing,
                batch_size=batch_size,
                timeout_per_batch=timeout,
            )
        )

    results = await asyncio.gather(*tasks)

    total_inserted = 0
    for rows in results:
        if rows:
            conn.executemany(
                """
                INSERT OR IGNORE INTO event_sightings (
                    event_id, relay_url, relay_group, seen_at
                ) VALUES (?, ?, ?, ?)
                """,
                rows,
            )
            total_inserted += len(rows)
    conn.commit()
    conn.close()

    logger.info("Checagem concluída | Total de novos avistamentos recuperados: %d", total_inserted)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verifica retrospectivamente event_ids nos relays configurados.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--only-curated", action="store_true", help="Consulta apenas relays curated_or_paid")
    parser.add_argument("--batch-size", type=int, default=100, help="IDs por filtro REQ")
    parser.add_argument("--timeout", type=float, default=8.0, help="Timeout por lote em segundos")
    args = parser.parse_args()
    asyncio.run(main(args.config, args.only_curated, args.batch_size, args.timeout))