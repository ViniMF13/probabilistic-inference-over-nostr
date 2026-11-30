import argparse
import asyncio
import json
import logging
import re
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
logger = logging.getLogger("nostr_enrich")

HEX64_RE = re.compile(r"^[0-9a-fA-F]{64}$")


def is_hex64(value: object) -> bool:
    return isinstance(value, str) and bool(HEX64_RE.match(value))


def chunked(items: list[str], size: int) -> list[list[str]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def normalize_relay_url(url: str) -> str:
    return url.strip().rstrip("/").lower()


def is_newer_replaceable(candidate: dict, current: dict | None) -> bool:
    if current is None:
        return True
    if candidate["created_at"] != current["created_at"]:
        return candidate["created_at"] > current["created_at"]
    return candidate["id"] < current["id"]


async def query_relay_filters(
    relay_url: str,
    filters: list[dict],
    timeout_per_filter: float = 5.0,
) -> list[dict]:
    collected: list[dict] = []
    idx = 0

    while idx < len(filters):
        try:
            async with websockets.connect(
                relay_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=8 * 1024 * 1024,
            ) as ws:
                while idx < len(filters):
                    sub_id = f"enr-{uuid.uuid4().hex[:8]}"
                    await ws.send(json.dumps(["REQ", sub_id, filters[idx]]))

                    deadline = time.monotonic() + timeout_per_filter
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
                            if isinstance(ev, dict) and is_hex64(ev.get("id")):
                                collected.append(ev)
                        elif msg_type == "EOSE" and msg[1] == sub_id:
                            break
                        elif msg_type == "CLOSED" and msg[1] == sub_id:
                            break

                    try:
                        await ws.send(json.dumps(["CLOSE", sub_id]))
                    except Exception:
                        pass

                    idx += 1
                    await asyncio.sleep(0.08)
        except Exception as exc:
            logger.debug(
                "Relay %s desconectou no filtro %d/%d (%s: %s).",
                relay_url,
                idx + 1,
                len(filters),
                type(exc).__name__,
                exc,
            )
            break

    return collected


async def enrich_authors(
    conn,
    relay_urls: list[str],
    sub_batch_size: int = 120,
    checkpoint_size: int = 600,
    timeout: float = 5.0,
) -> None:
    pending = [
        row[0]
        for row in conn.execute(
            """
            SELECT DISTINCT e.pubkey
            FROM events e
            LEFT JOIN author_metadata a ON e.pubkey = a.pubkey
            WHERE a.pubkey IS NULL
            """
        )
    ]

    if not pending:
        logger.info("Metadados de autores: nada pendente.")
        return

    logger.info("Enriquecendo metadados (kind:0 e kind:10002) de %d autores...", len(pending))
    super_batches = chunked(pending, checkpoint_size)
    done = 0

    for sb_idx, super_batch in enumerate(super_batches, start=1):
        filters = [
            {"kinds": [0, 10002], "authors": sub}
            for sub in chunked(super_batch, sub_batch_size)
        ]

        relay_results = await asyncio.gather(
            *[query_relay_filters(url, filters, timeout_per_filter=timeout) for url in relay_urls]
        )

        latest_k0: dict[str, dict] = {}
        latest_k10002: dict[str, dict] = {}

        for events in relay_results:
            for ev in events:
                pk = ev.get("pubkey", "").lower()
                kind = ev.get("kind")
                if not is_hex64(pk) or not isinstance(ev.get("created_at"), int):
                    continue
                if kind == 0 and is_newer_replaceable(ev, latest_k0.get(pk)):
                    latest_k0[pk] = ev
                elif kind == 10002 and is_newer_replaceable(ev, latest_k10002.get(pk)):
                    latest_k10002[pk] = ev

        now = time.time()
        meta_rows = []
        nip65_rows = []

        for pk in super_batch:
            has_profile = 0
            has_nip05 = 0
            nip05_value = None
            uses_nip65 = 0
            nip65_relay_count = 0

            ev0 = latest_k0.get(pk)
            if ev0 and isinstance(ev0.get("content"), str):
                try:
                    profile = json.loads(ev0["content"])
                    if isinstance(profile, dict):
                        has_profile = 1
                        raw_nip05 = profile.get("nip05")
                        if isinstance(raw_nip05, str) and "@" in raw_nip05.strip():
                            has_nip05 = 1
                            nip05_value = raw_nip05.strip()
                except json.JSONDecodeError:
                    pass

            ev10002 = latest_k10002.get(pk)
            if ev10002 and isinstance(ev10002.get("tags"), list):
                relays_seen: dict[str, str] = {}
                for t in ev10002["tags"]:
                    if (
                        isinstance(t, list)
                        and len(t) >= 2
                        and t[0] == "r"
                        and isinstance(t[1], str)
                        and t[1].strip().startswith(("wss://", "ws://"))
                    ):
                        norm_url = normalize_relay_url(t[1])
                        marker = t[2].strip().lower() if len(t) >= 3 and isinstance(t[2], str) else ""
                        relays_seen[norm_url] = marker

                if relays_seen:
                    uses_nip65 = 1
                    nip65_relay_count = len(relays_seen)
                    for r_url, marker in relays_seen.items():
                        nip65_rows.append((pk, r_url, marker))

            meta_rows.append((pk, has_profile, has_nip05, nip05_value, uses_nip65, nip65_relay_count, now))

        conn.executemany(
            """
            INSERT OR REPLACE INTO author_metadata (
                pubkey, has_profile, has_nip05, nip05_value,
                uses_nip65, nip65_relay_count, checked_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            meta_rows,
        )
        if nip65_rows:
            conn.executemany(
                """
                INSERT OR REPLACE INTO author_nip65_relays (pubkey, relay_url, marker)
                VALUES (?, ?, ?)
                """,
                nip65_rows,
            )
        conn.commit()
        done += len(super_batch)
        logger.info("Autores checkpoint %d/%d | Processados: %d/%d", sb_idx, len(super_batches), done, len(pending))


async def enrich_engagement(
    conn,
    relay_urls: list[str],
    wait_hours: float,
    ignore_wait: bool = False,
    sub_batch_size: int = 100,
    checkpoint_size: int = 500,
    timeout: float = 5.0,
) -> None:
    window_sec = int(wait_hours * 3600)
    cutoff_ts = int(time.time()) if ignore_wait else int(time.time() - window_sec)

    pending_rows = conn.execute(
        """
        SELECT e.event_id, e.created_at
        FROM events e
        LEFT JOIN event_engagement g ON e.event_id = g.event_id
        WHERE g.event_id IS NULL
          AND e.created_at <= ?
        ORDER BY e.created_at ASC
        """,
        (cutoff_ts,),
    ).fetchall()

    if not pending_rows:
        logger.info(
            "Engajamento: nenhum evento elegível (created_at <= agora - %.1fh, ignore_wait=%s).",
            wait_hours,
            ignore_wait,
        )
        return

    created_at_map = {row[0]: int(row[1]) for row in pending_rows}
    pending = list(created_at_map.keys())

    logger.info(
        "Consultando engajamento (janela fixa de %.1fh pós-publicação) para %d eventos elegíveis...",
        wait_hours,
        len(pending),
    )
    super_batches = chunked(pending, checkpoint_size)
    done = 0

    for sb_idx, super_batch in enumerate(super_batches, start=1):
        target_set = set(super_batch)
        filters = [
            {"kinds": [1, 7, 9735], "#e": sub}
            for sub in chunked(super_batch, sub_batch_size)
        ]

        relay_results = await asyncio.gather(
            *[query_relay_filters(url, filters, timeout_per_filter=timeout) for url in relay_urls]
        )

        unique_interactions: dict[str, dict] = {}
        for events in relay_results:
            for ev in events:
                ev_id = ev["id"].lower()
                if ev_id not in unique_interactions:
                    unique_interactions[ev_id] = ev

        counts = {ev_id: [0, 0, 0] for ev_id in super_batch}  # [reply, reaction, zap]

        for inter_id, inter_ev in unique_interactions.items():
            kind = inter_ev.get("kind")
            inter_ts = inter_ev.get("created_at")
            tags = inter_ev.get("tags")
            if kind not in (1, 7, 9735) or not isinstance(inter_ts, int) or not isinstance(tags, list):
                continue

            referenced_targets = {
                t[1].lower()
                for t in tags
                if isinstance(t, list)
                and len(t) >= 2
                and t[0] == "e"
                and is_hex64(t[1])
                and t[1].lower() in target_set
                and t[1].lower() != inter_id
            }

            for target_id in referenced_targets:
                t0 = created_at_map[target_id]
                # Janela fixa pós-publicação nivela eventos do stream e do backfill
                if t0 <= inter_ts <= t0 + window_sec:
                    if kind == 1:
                        counts[target_id][0] += 1
                    elif kind == 7:
                        counts[target_id][1] += 1
                    elif kind == 9735:
                        counts[target_id][2] += 1

        now = time.time()
        rows = [
            (ev_id, vals[0], vals[1], vals[2], now)
            for ev_id, vals in counts.items()
        ]
        conn.executemany(
            """
            INSERT OR REPLACE INTO event_engagement (
                event_id, reply_count, reaction_count, zap_count, checked_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            rows,
        )
        conn.commit()
        done += len(super_batch)
        logger.info("Engajamento checkpoint %d/%d | Processados: %d/%d", sb_idx, len(super_batches), done, len(pending))


async def main(
    config_path: str,
    only_authors: bool,
    only_engagement: bool,
    ignore_wait: bool,
    timeout: float,
) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    db_path = cfg["collection"]["sqlite_path"]
    wait_hours = float(cfg["collection"].get("engagement_wait_hours", 6.0))
    relay_urls = list(
        dict.fromkeys(entry["url"] for entries in cfg["relays"].values() for entry in entries)
    )

    conn = init_db(db_path)
    try:
        if not only_engagement:
            await enrich_authors(conn, relay_urls, timeout=timeout)
        if not only_authors:
            await enrich_engagement(
                conn,
                relay_urls,
                wait_hours=wait_hours,
                ignore_wait=ignore_wait,
                timeout=timeout,
            )
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Enriquece eventos com metadados de autor e engajamento.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    parser.add_argument("--only-authors", action="store_true", help="Executa apenas kind:0 e kind:10002")
    parser.add_argument("--only-engagement", action="store_true", help="Executa apenas engajamento")
    parser.add_argument("--ignore-wait", action="store_true", help="Ignora recorte de engagement_wait_hours")
    parser.add_argument("--timeout", type=float, default=5.0, help="Timeout por filtro em segundos")
    args = parser.parse_args()
    asyncio.run(
        main(
            config_path=args.config,
            only_authors=args.only_authors,
            only_engagement=args.only_engagement,
            ignore_wait=args.ignore_wait,
            timeout=args.timeout,
        )
    )