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
logger = logging.getLogger("nostr_backfill")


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


async def backfill_single_relay(
    relay_url: str,
    relay_group: str,
    target_kinds: list[int],
    target_per_relay: int,
    max_lookback_hours: float,
    page_limit: int = 500,
    timeout_per_page: float = 15.0,
) -> tuple[list[tuple], list[tuple]]:
    now_ts = int(time.time())
    min_created_at = int(now_ts - max_lookback_hours * 3600)
    cursor_until = now_ts

    events_by_id: dict[str, dict] = {}
    sightings: list[tuple] = []
    page_num = 0
    empty_pages = 0

    try:
        async with websockets.connect(
            relay_url,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=5,
            max_size=8 * 1024 * 1024,
        ) as ws:
            while len(events_by_id) < target_per_relay and cursor_until > min_created_at:
                page_num += 1
                sub_id = f"bf-{uuid.uuid4().hex[:8]}"
                req_filter = {
                    "kinds": target_kinds,
                    "since": min_created_at,
                    "until": cursor_until,
                    "limit": page_limit,
                }
                await ws.send(json.dumps(["REQ", sub_id, req_filter]))

                page_events: list[dict] = []
                deadline = time.monotonic() + timeout_per_page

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
                        if is_valid_nip01_event(ev) and ev["created_at"] <= now_ts + 300:
                            page_events.append(ev)
                    elif msg_type == "EOSE" and msg[1] == sub_id:
                        break
                    elif msg_type == "CLOSED" and msg[1] == sub_id:
                        logger.warning("CLOSED em %s: %s", relay_url, msg[2] if len(msg) > 2 else "")
                        empty_pages = 99
                        break

                try:
                    await ws.send(json.dumps(["CLOSE", sub_id]))
                except Exception:
                    pass

                if not page_events:
                    empty_pages += 1
                    if empty_pages >= 2:
                        break
                    continue

                empty_pages = 0
                new_in_page = 0
                oldest_ts = cursor_until
                seen_at = time.time()

                for ev in page_events:
                    ev_id = ev["id"]
                    ts = ev["created_at"]
                    if ts < oldest_ts:
                        oldest_ts = ts
                    if ev_id not in events_by_id:
                        events_by_id[ev_id] = ev
                        sightings.append((ev_id, relay_url, relay_group, seen_at))
                        new_in_page += 1

                logger.info(
                    "%-28s | pág %2d | recebidos: %3d | novos: %3d | acumulado: %4d/%d",
                    relay_url,
                    page_num,
                    len(page_events),
                    new_in_page,
                    len(events_by_id),
                    target_per_relay,
                )

                if new_in_page == 0 or oldest_ts >= cursor_until:
                    break

                cursor_until = oldest_ts - 1
                await asyncio.sleep(0.25)
    except Exception as exc:
        logger.warning(
            "Relay %s encerrado antecipadamente (%s: %s). Coletados: %d",
            relay_url,
            type(exc).__name__,
            exc,
            len(events_by_id),
        )

    event_rows = [
        (
            ev["id"],
            ev["pubkey"],
            ev["created_at"],
            ev["kind"],
            ev["content"],
            json.dumps(ev["tags"], ensure_ascii=False),
            ev.get("sig"),
            float(ev["created_at"]),
        )
        for ev in events_by_id.values()
    ]
    return event_rows, sightings


async def main(
    config_path: str,
    per_relay: int,
    lookback_hours: float,
    page_limit: int,
    timeout: float,
) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    db_path = cfg["collection"]["sqlite_path"]
    target_kinds = [int(k) for k in cfg["collection"]["target_kinds"]]
    curated_entries = cfg["relays"].get("curated_or_paid", [])

    if not curated_entries:
        raise ValueError("Nenhum relay listado em relays.curated_or_paid no config/relays.yaml.")

    relay_urls = [entry["url"] for entry in curated_entries]
    logger.info(
        "Iniciando backfill estratificado em %d relays curados | meta=%d/relay | horizonte=%.0fh",
        len(relay_urls),
        per_relay,
        lookback_hours,
    )

    results = await asyncio.gather(
        *[
            backfill_single_relay(
                relay_url=url,
                relay_group="curated_or_paid",
                target_kinds=target_kinds,
                target_per_relay=per_relay,
                max_lookback_hours=lookback_hours,
                page_limit=page_limit,
                timeout_per_page=timeout,
            )
            for url in relay_urls
        ]
    )

    conn = init_db(db_path)
    total_events_submitted = 0
    total_sightings_submitted = 0

    for event_rows, sighting_rows in results:
        if event_rows:
            conn.executemany(
                """
                INSERT OR IGNORE INTO events (
                    event_id, pubkey, created_at, kind, content, tags_json, sig, first_seen_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                event_rows,
            )
            total_events_submitted += len(event_rows)
        if sighting_rows:
            conn.executemany(
                """
                INSERT OR IGNORE INTO event_sightings (
                    event_id, relay_url, relay_group, seen_at
                ) VALUES (?, ?, ?, ?)
                """,
                sighting_rows,
            )
            total_sightings_submitted += len(sighting_rows)

    conn.commit()
    curated_unique = conn.execute(
        "SELECT COUNT(DISTINCT event_id) FROM event_sightings WHERE relay_group = 'curated_or_paid'"
    ).fetchone()[0]
    total_unique = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    conn.close()

    logger.info(
        "Backfill concluído | Submetidos: %d eventos, %d avistamentos | Banco agora: %d curados / %d totais (%.1f%%)",
        total_events_submitted,
        total_sightings_submitted,
        curated_unique,
        total_unique,
        (100.0 * curated_unique / max(total_unique, 1)),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coleta histórica estratificada nos relays curated_or_paid.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--per-relay", type=int, default=1200, help="Meta máxima de eventos por relay")
    parser.add_argument("--lookback-hours", type=float, default=168.0, help="Horizonte máximo em horas")
    parser.add_argument("--page-limit", type=int, default=500, help="Limite por página REQ")
    parser.add_argument("--timeout", type=float, default=15.0, help="Timeout por página em segundos")
    args = parser.parse_args()
    asyncio.run(
        main(
            config_path=args.config,
            per_relay=args.per_relay,
            lookback_hours=args.lookback_hours,
            page_limit=args.page_limit,
            timeout=args.timeout,
        )
    )