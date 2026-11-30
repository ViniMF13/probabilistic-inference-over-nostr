import argparse
import asyncio
import json
import logging
import signal
import time
import uuid
from collections import Counter
from pathlib import Path

import websockets
import yaml

from src.collect.db import init_db


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("nostr_stream")


def is_valid_nip01_event(ev: object) -> bool:
    if not isinstance(ev, dict):
        return False
    for field in ("id", "pubkey", "content"):
        if not isinstance(ev.get(field), str):
            return False
    if len(ev["id"]) != 64 or len(ev["pubkey"]) != 64:
        return False
    if not isinstance(ev.get("created_at"), int):
        return False
    if not isinstance(ev.get("kind"), int):
        return False
    if not isinstance(ev.get("tags"), list):
        return False
    return True


async def relay_worker(
    relay_url: str,
    relay_group: str,
    target_kinds: list[int],
    start_ts: int,
    queue: asyncio.Queue,
    stop_event: asyncio.Event,
    relay_stats: Counter,
    active_relays: set[str],
) -> None:
    backoff = 2.0
    last_event_ts = start_ts

    while not stop_event.is_set():
        connected_at = 0.0
        sub_id = f"tp3-{uuid.uuid4().hex[:8]}"
        req_payload = json.dumps(
            ["REQ", sub_id, {"kinds": target_kinds, "since": max(start_ts, last_event_ts - 5)}]
        )
        try:
            async with websockets.connect(
                relay_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=2 * 1024 * 1024,
            ) as ws:
                connected_at = time.monotonic()
                active_relays.add(relay_url)
                logger.info("Conectado: %s (%s)", relay_url, relay_group)
                await ws.send(req_payload)

                while not stop_event.is_set():
                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except asyncio.TimeoutError:
                        continue

                    try:
                        msg = json.loads(raw_msg)
                    except json.JSONDecodeError:
                        continue

                    if not isinstance(msg, list) or len(msg) < 2:
                        continue

                    msg_type = msg[0]
                    if msg_type == "EVENT" and len(msg) >= 3:
                        ev = msg[2]
                        if is_valid_nip01_event(ev):
                            seen_at = time.time()
                            if ev["created_at"] > int(seen_at) + 300:
                                continue
                            if ev["created_at"] > last_event_ts:
                                last_event_ts = ev["created_at"]
                            relay_stats[relay_url] += 1
                            await queue.put((relay_url, relay_group, seen_at, ev))
                    elif msg_type == "CLOSED":
                        reason = msg[2] if len(msg) >= 3 else ""
                        logger.warning("CLOSED em %s: %s", relay_url, reason)
                        break
                    elif msg_type == "NOTICE":
                        logger.debug("NOTICE de %s: %s", relay_url, msg[1])

                try:
                    await ws.send(json.dumps(["CLOSE", sub_id]))
                except Exception:
                    pass
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning(
                "Desconectado de %s (%s: %s). Reconectando em %.0fs...",
                relay_url,
                type(exc).__name__,
                exc,
                backoff,
            )
        finally:
            active_relays.discard(relay_url)
            if connected_at and (time.monotonic() - connected_at) >= 30.0:
                backoff = 2.0

        if not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2.0, 60.0)


async def writer_worker(
    db_path: str,
    jsonl_path: str,
    target_unique: int,
    max_duration_sec: float,
    start_wall: float,
    queue: asyncio.Queue,
    stop_event: asyncio.Event,
    relay_stats: Counter,
    active_relays: set[str],
) -> None:
    conn = init_db(db_path)

    existing_ids = {row[0] for row in conn.execute("SELECT event_id FROM events")}
    initial_count = len(existing_ids)
    logger.info("Eventos únicos já presentes no SQLite: %d", initial_count)

    jsonl_file_path = Path(jsonl_path)
    jsonl_file_path.parent.mkdir(parents=True, exist_ok=True)
    jsonl_fp = open(jsonl_file_path, "a", encoding="utf-8")

    batch_events = []
    batch_sightings = []
    total_sightings = 0
    last_flush = time.time()
    last_report = time.time()

    def flush() -> None:
        nonlocal batch_events, batch_sightings
        if batch_events:
            conn.executemany(
                """
                INSERT OR IGNORE INTO events (
                    event_id, pubkey, created_at, kind, content, tags_json, sig, first_seen_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                batch_events,
            )
            batch_events = []
        if batch_sightings:
            conn.executemany(
                """
                INSERT OR IGNORE INTO event_sightings (
                    event_id, relay_url, relay_group, seen_at
                ) VALUES (?, ?, ?, ?)
                """,
                batch_sightings,
            )
            batch_sightings = []
        conn.commit()
        jsonl_fp.flush()

    try:
        while True:
            elapsed = time.time() - start_wall
            if len(existing_ids) >= target_unique:
                logger.info("Meta atingida: %d eventos únicos coletados.", len(existing_ids))
                stop_event.set()
            elif elapsed >= max_duration_sec:
                logger.info("Tempo máximo atingido (%.2f h).", elapsed / 3600.0)
                stop_event.set()

            if stop_event.is_set() and queue.empty():
                break

            try:
                relay_url, relay_group, seen_at, ev = await asyncio.wait_for(queue.get(), timeout=1.0)
                ev_id = ev["id"]

                jsonl_fp.write(
                    json.dumps(
                        {
                            "relay_url": relay_url,
                            "relay_group": relay_group,
                            "seen_at": seen_at,
                            "event": ev,
                        },
                        ensure_ascii=False,
                    )
                    + "\n"
                )

                if ev_id not in existing_ids:
                    existing_ids.add(ev_id)
                    batch_events.append(
                        (
                            ev_id,
                            ev["pubkey"],
                            ev["created_at"],
                            ev["kind"],
                            ev["content"],
                            json.dumps(ev["tags"], ensure_ascii=False),
                            ev.get("sig"),
                            seen_at,
                        )
                    )

                batch_sightings.append((ev_id, relay_url, relay_group, seen_at))
                total_sightings += 1
                queue.task_done()
            except asyncio.TimeoutError:
                pass

            now = time.time()
            if len(batch_sightings) >= 100 or (now - last_flush) >= 3.0:
                flush()
                last_flush = now

            if (now - last_report) >= 15.0:
                mins = max((now - start_wall) / 60.0, 0.01)
                new_unique = len(existing_ids) - initial_count
                rate = new_unique / mins
                logger.info(
                    "Progresso | Únicos: %d/%d (+%d) | Avistamentos: %d | Relays ativos: %d | Taxa: %.1f ev/min",
                    len(existing_ids),
                    target_unique,
                    new_unique,
                    total_sightings,
                    len(active_relays),
                    rate,
                )
                last_report = now
    finally:
        flush()
        jsonl_fp.close()
        conn.close()
        logger.info("Resumo de mensagens EVENT recebidas por relay:")
        for url, count in relay_stats.most_common():
            logger.info("  %-32s %d", url, count)


async def main(config_path: str) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    col = cfg["collection"]
    db_path = col["sqlite_path"]
    jsonl_path = col["jsonl_path"]
    target_unique = int(col["target_unique_events"])
    max_duration_sec = float(col["max_duration_hours"]) * 3600.0
    target_kinds = [int(k) for k in col["target_kinds"]]

    relay_list = [
        (entry["url"], group_name)
        for group_name, entries in cfg["relays"].items()
        for entry in entries
    ]

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    queue: asyncio.Queue = asyncio.Queue(maxsize=5000)
    relay_stats: Counter = Counter()
    active_relays: set[str] = set()
    start_wall = time.time()
    start_ts = int(start_wall)

    logger.info(
        "Iniciando coleta passiva em %d relays | kinds=%s | meta=%d eventos únicos",
        len(relay_list),
        target_kinds,
        target_unique,
    )

    writer_task = asyncio.create_task(
        writer_worker(
            db_path=db_path,
            jsonl_path=jsonl_path,
            target_unique=target_unique,
            max_duration_sec=max_duration_sec,
            start_wall=start_wall,
            queue=queue,
            stop_event=stop_event,
            relay_stats=relay_stats,
            active_relays=active_relays,
        )
    )

    worker_tasks = [
        asyncio.create_task(
            relay_worker(
                relay_url=url,
                relay_group=group,
                target_kinds=target_kinds,
                start_ts=start_ts,
                queue=queue,
                stop_event=stop_event,
                relay_stats=relay_stats,
                active_relays=active_relays,
            )
        )
        for url, group in relay_list
    ]

    def _log_worker_crash(task: asyncio.Task) -> None:
        if not task.cancelled() and task.exception() is not None:
            logger.error("Worker encerrado com erro inesperado:", exc_info=task.exception())

    for t in worker_tasks:
        t.add_done_callback(_log_worker_crash)

    await stop_event.wait()
    logger.info("Encerrando conexões e finalizando gravação...")
    await asyncio.gather(*worker_tasks, return_exceptions=True)
    await writer_task
    logger.info("Coleta finalizada com sucesso.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coletor assíncrono passivo multi-relay Nostr.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    args = parser.parse_args()
    asyncio.run(main(args.config))