import sqlite3
from pathlib import Path


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS relays_nip11 (
    relay_url TEXT PRIMARY KEY,
    group_hint TEXT NOT NULL,
    fetched_at REAL NOT NULL,
    http_status INTEGER,
    ok INTEGER NOT NULL,
    name TEXT,
    software TEXT,
    version TEXT,
    payment_required INTEGER,
    auth_required INTEGER,
    restricted_writes INTEGER,
    min_pow_difficulty INTEGER,
    max_event_tags INTEGER,
    max_content_length INTEGER,
    error_msg TEXT,
    raw_json TEXT
);

CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    pubkey TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    kind INTEGER NOT NULL,
    content TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    sig TEXT,
    first_seen_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS event_sightings (
    event_id TEXT NOT NULL,
    relay_url TEXT NOT NULL,
    relay_group TEXT NOT NULL,
    seen_at REAL NOT NULL,
    PRIMARY KEY (event_id, relay_url),
    FOREIGN KEY (event_id) REFERENCES events(event_id)
);

CREATE TABLE IF NOT EXISTS wot_nodes (
    pubkey TEXT PRIMARY KEY,
    hop_distance INTEGER NOT NULL,
    discovered_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS author_metadata (
    pubkey TEXT PRIMARY KEY,
    has_profile INTEGER NOT NULL DEFAULT 0,
    has_nip05 INTEGER NOT NULL DEFAULT 0,
    nip05_value TEXT,
    uses_nip65 INTEGER NOT NULL DEFAULT 0,
    nip65_relay_count INTEGER NOT NULL DEFAULT 0,
    checked_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS author_nip65_relays (
    pubkey TEXT NOT NULL,
    relay_url TEXT NOT NULL,
    marker TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (pubkey, relay_url)
);

CREATE TABLE IF NOT EXISTS event_engagement (
    event_id TEXT PRIMARY KEY,
    reply_count INTEGER NOT NULL DEFAULT 0,
    reaction_count INTEGER NOT NULL DEFAULT 0,
    zap_count INTEGER NOT NULL DEFAULT 0,
    checked_at REAL NOT NULL,
    FOREIGN KEY (event_id) REFERENCES events(event_id)
);

CREATE INDEX IF NOT EXISTS idx_events_pubkey ON events(pubkey);
CREATE INDEX IF NOT EXISTS idx_events_created_at ON events(created_at);
CREATE INDEX IF NOT EXISTS idx_sightings_relay ON event_sightings(relay_url);
CREATE INDEX IF NOT EXISTS idx_sightings_group ON event_sightings(relay_group);
CREATE INDEX IF NOT EXISTS idx_nip65_relay ON author_nip65_relays(relay_url);
"""


def get_connection(db_path: str) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30.0)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: str) -> sqlite3.Connection:
    conn = get_connection(db_path)
    conn.executescript(SCHEMA_SQL)
    conn.commit()
    return conn