import argparse
import asyncio
import json
import re
import time
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import yaml

from src.collect.db import init_db


def ws_to_http(url: str) -> str:
    if url.startswith("wss://"):
        return "https://" + url[len("wss://") :]
    if url.startswith("ws://"):
        return "http://" + url[len("ws://") :]
    return url


def sanitize_filename(url: str) -> str:
    parsed = urlparse(url)
    raw = f"{parsed.netloc}{parsed.path}".strip("/")
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", raw)


def _to_int_bool(val):
    if val is None:
        return None
    return 1 if bool(val) else 0


def _fmt_flag(val) -> str:
    if val is None:
        return "-"
    return "Sim" if val == 1 else "Nao"


async def fetch_single_nip11(
    session: aiohttp.ClientSession, relay_url: str, group_hint: str, out_dir: Path
) -> dict:
    http_url = ws_to_http(relay_url)
    headers = {
        "Accept": "application/nostr+json",
        "User-Agent": "nostr-bn-tp3-collector/1.0",
    }
    now = time.time()
    result = {
        "relay_url": relay_url,
        "group_hint": group_hint,
        "fetched_at": now,
        "http_status": None,
        "ok": 0,
        "name": None,
        "software": None,
        "version": None,
        "payment_required": None,
        "auth_required": None,
        "restricted_writes": None,
        "min_pow_difficulty": None,
        "max_event_tags": None,
        "max_content_length": None,
        "error_msg": None,
        "raw_json": None,
    }

    try:
        async with session.get(
            http_url, headers=headers, timeout=aiohttp.ClientTimeout(total=12)
        ) as resp:
            result["http_status"] = resp.status
            text = await resp.text()
            if resp.status != 200:
                result["error_msg"] = f"HTTP {resp.status}"
                return result

            data = json.loads(text)
            limitation = data.get("limitation") or {}

            result["ok"] = 1
            result["name"] = data.get("name")
            result["software"] = data.get("software")
            result["version"] = data.get("version")
            result["payment_required"] = _to_int_bool(limitation.get("payment_required"))
            result["auth_required"] = _to_int_bool(limitation.get("auth_required"))
            result["restricted_writes"] = _to_int_bool(limitation.get("restricted_writes"))
            result["min_pow_difficulty"] = limitation.get("min_pow_difficulty")
            result["max_event_tags"] = limitation.get("max_event_tags")
            result["max_content_length"] = limitation.get("max_content_length")
            result["raw_json"] = json.dumps(data, ensure_ascii=False)

            snapshot_path = out_dir / f"{sanitize_filename(relay_url)}.json"
            snapshot_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    except Exception as exc:
        result["error_msg"] = f"{type(exc).__name__}: {exc}"

    return result


def save_results(conn, rows: list[dict]) -> None:
    sql = """
    INSERT INTO relays_nip11 (
        relay_url, group_hint, fetched_at, http_status, ok, name, software, version,
        payment_required, auth_required, restricted_writes, min_pow_difficulty,
        max_event_tags, max_content_length, error_msg, raw_json
    ) VALUES (
        :relay_url, :group_hint, :fetched_at, :http_status, :ok, :name, :software, :version,
        :payment_required, :auth_required, :restricted_writes, :min_pow_difficulty,
        :max_event_tags, :max_content_length, :error_msg, :raw_json
    )
    ON CONFLICT(relay_url) DO UPDATE SET
        group_hint=excluded.group_hint,
        fetched_at=excluded.fetched_at,
        http_status=excluded.http_status,
        ok=excluded.ok,
        name=excluded.name,
        software=excluded.software,
        version=excluded.version,
        payment_required=excluded.payment_required,
        auth_required=excluded.auth_required,
        restricted_writes=excluded.restricted_writes,
        min_pow_difficulty=excluded.min_pow_difficulty,
        max_event_tags=excluded.max_event_tags,
        max_content_length=excluded.max_content_length,
        error_msg=excluded.error_msg,
        raw_json=excluded.raw_json
    """
    conn.executemany(sql, rows)
    conn.commit()


def print_summary(rows: list[dict]) -> None:
    header = (
        f"{'RELAY':<30} {'GRUPO':<16} {'STATUS':<7} "
        f"{'PAID':<5} {'RESTR':<6} {'AUTH':<5} {'POW':<5} {'OBS'}"
    )
    print("\n" + header)
    print("-" * len(header))
    for r in rows:
        status = str(r["http_status"]) if r["http_status"] else "ERR"
        paid = _fmt_flag(r["payment_required"])
        restr = _fmt_flag(r["restricted_writes"])
        auth = _fmt_flag(r["auth_required"])
        pow_d = str(r["min_pow_difficulty"]) if r["min_pow_difficulty"] is not None else "-"
        obs = r["error_msg"] or (r["name"] or "")[:28]
        print(
            f"{r['relay_url']:<30} {r['group_hint']:<16} {status:<7} "
            f"{paid:<5} {restr:<6} {auth:<5} {pow_d:<5} {obs}"
        )
    print()


async def main(config_path: str) -> None:
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    conn = init_db(cfg["collection"]["sqlite_path"])
    out_dir = Path("data/raw/nip11")
    out_dir.mkdir(parents=True, exist_ok=True)

    relay_entries = [
        (entry["url"], group_name)
        for group_name, entries in cfg["relays"].items()
        for entry in entries
    ]

    async with aiohttp.ClientSession() as session:
        results = await asyncio.gather(
            *[fetch_single_nip11(session, url, group, out_dir) for url, group in relay_entries]
        )

    save_results(conn, results)
    conn.close()
    print_summary(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Coleta metadados NIP-11 dos relays configurados.")
    parser.add_argument("--config", required=True, help="Caminho para config/relays.yaml")
    args = parser.parse_args()
    asyncio.run(main(args.config))