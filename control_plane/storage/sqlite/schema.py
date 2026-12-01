"""Current SQLite lifecycle schema and structural checks."""

import re
import sqlite3

from control_plane.storage.base import LifecycleSchemaError, LifecycleStoreError

SCHEMA_VERSION = 9
LIFECYCLE_COLUMNS = "sandbox_id, transaction_id, created_at_us, expires_at_us, version, management_state, workspace_id, claimed_at_us"

SCHEMA_DEFINITIONS = (
    ("table", "lifecycle_records", """
        CREATE TABLE lifecycle_records (
            sandbox_id TEXT PRIMARY KEY NOT NULL,
            transaction_id TEXT NOT NULL,
            created_at_us INTEGER NOT NULL,
            expires_at_us INTEGER NOT NULL CHECK (expires_at_us >= created_at_us),
            version INTEGER NOT NULL CHECK (version >= 0),
            management_state TEXT NOT NULL
                CHECK (management_state IN ('pending', 'active', 'deleting')),
            workspace_id TEXT REFERENCES workspaces(workspace_id),
            claimed_at_us INTEGER CHECK (claimed_at_us BETWEEN created_at_us AND expires_at_us),
            UNIQUE (workspace_id)
        ) STRICT
    """),
    ("index", "lifecycle_expiration_idx", """
        CREATE INDEX lifecycle_expiration_idx
        ON lifecycle_records (expires_at_us, sandbox_id)
    """),
    ("table", "workspaces", """
        CREATE TABLE workspaces (
            workspace_id TEXT PRIMARY KEY NOT NULL,
            creation_token TEXT NOT NULL UNIQUE,
            volume_name TEXT NOT NULL UNIQUE,
            image_id TEXT NOT NULL,
            created_at_us INTEGER NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 0),
            management_state TEXT NOT NULL
                CHECK (management_state IN ('pending', 'available', 'deleting'))
        ) STRICT
    """),
    ("table", "endpoint_credentials", """
        CREATE TABLE endpoint_credentials (
            sandbox_id TEXT PRIMARY KEY NOT NULL
                REFERENCES lifecycle_records(sandbox_id) ON DELETE CASCADE,
            transaction_id TEXT NOT NULL,
            access_token TEXT NOT NULL CHECK (length(access_token) = 43)
        ) STRICT
    """),
    ("trigger", "workspace_update_guard", """
        CREATE TRIGGER workspace_update_guard
        BEFORE UPDATE ON workspaces
        WHEN OLD.workspace_id IS NOT NEW.workspace_id
          OR OLD.creation_token IS NOT NEW.creation_token
          OR OLD.volume_name IS NOT NEW.volume_name
          OR OLD.image_id IS NOT NEW.image_id
          OR OLD.created_at_us IS NOT NEW.created_at_us
          OR EXISTS (SELECT 1 FROM lifecycle_records WHERE workspace_id = OLD.workspace_id)
        BEGIN
            SELECT RAISE(ABORT, 'workspace identity or occupied record cannot change');
        END
    """),
    ("trigger", "lifecycle_workspace_guard", """
        CREATE TRIGGER lifecycle_workspace_guard
        BEFORE UPDATE OF sandbox_id, transaction_id, workspace_id ON lifecycle_records
        WHEN OLD.workspace_id IS NOT NEW.workspace_id
          OR (OLD.workspace_id IS NOT NULL AND (
              OLD.sandbox_id IS NOT NEW.sandbox_id OR OLD.transaction_id IS NOT NEW.transaction_id
          ))
        BEGIN
            SELECT RAISE(ABORT, 'workspace holder cannot change');
        END
    """),
    # Deliberately independent of lifecycle_records: deletion can finish before a
    # still-running Docker create, so cascading a reservation would lose its owner.
    ("table", "resource_reservations", """
        CREATE TABLE resource_reservations (
            sandbox_id TEXT NOT NULL,
            transaction_id TEXT NOT NULL,
            cpu_millis INTEGER,
            memory_mib INTEGER,
            pids INTEGER,
            containers INTEGER,
            creating INTEGER NOT NULL CHECK (creating IN (0, 1)),
            cleanup_confirmed INTEGER NOT NULL DEFAULT 0 CHECK (cleanup_confirmed IN (0, 1)),
            CHECK (creating + cleanup_confirmed <= 1),
            PRIMARY KEY (sandbox_id, transaction_id),
            CHECK (
                (cpu_millis IS NULL AND memory_mib IS NULL AND pids IS NULL AND containers IS NULL)
                OR (cpu_millis IS NOT NULL AND cpu_millis > 0 AND memory_mib IS NOT NULL AND memory_mib > 0
                    AND pids IS NOT NULL AND pids > 0 AND containers IS NOT NULL AND containers > 0)
            )
        ) STRICT
    """),
    ("table", "warm_pool_entries", """
        CREATE TABLE warm_pool_entries (
            sandbox_id TEXT PRIMARY KEY NOT NULL,
            transaction_id TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('preparing', 'ready', 'cleaning')),
            ready_at_us INTEGER CHECK ((state = 'ready') = (ready_at_us IS NOT NULL)),
            FOREIGN KEY (sandbox_id, transaction_id)
                REFERENCES resource_reservations(sandbox_id, transaction_id) ON DELETE CASCADE
        ) STRICT
    """),
)


def check_reservations(connection: sqlite3.Connection) -> None:
    """Validate stored costs, creator flags and coverage before trusting the ledger."""
    # Reuse the table's exact STRICT and CHECK rules for rows written by an
    # external connection with constraint enforcement disabled.
    if connection.execute("PRAGMA quick_check(resource_reservations)").fetchone()[0] != "ok":
        raise LifecycleStoreError()
    if connection.execute(
        "SELECT 1 FROM lifecycle_records l WHERE NOT EXISTS ("
        "SELECT 1 FROM resource_reservations r WHERE r.sandbox_id = l.sandbox_id "
        "AND r.transaction_id = l.transaction_id) LIMIT 1"
    ).fetchone() is not None:
        raise LifecycleStoreError()


_SQL_TOKENS = re.compile(
    r"""'(?:''|[^'])*'|"(?:""|[^"])*"|[A-Za-z_][A-Za-z_0-9]*|[0-9]+|>=|<=|<>|!=|==|[^\s]""",
    flags=re.ASCII,
)


def _ddl_tokens(sql: str) -> tuple[str, ...]:
    """Allow SQL formatter whitespace and keyword case while preserving literal values."""
    return tuple(
        token.lower() if token.isascii() and token[0] not in ("'", '"') else token
        for token in _SQL_TOKENS.findall(sql)
    )


def check_schema(connection: sqlite3.Connection) -> None:
    """Verify the current schema version, exact owned DDL and foreign keys."""
    version, = connection.execute("PRAGMA user_version").fetchone()
    if version != SCHEMA_VERSION:
        raise LifecycleSchemaError()
    expected = {(kind, name): _ddl_tokens(sql) for kind, name, sql in SCHEMA_DEFINITIONS}
    actual = {
        (kind, name): _ddl_tokens(sql or "")
        for kind, name, sql in connection.execute(
            "SELECT type, name, sql FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*'"
        )
    }
    if actual != expected:
        raise LifecycleSchemaError()
    if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise LifecycleStoreError()


def initialize_schema(connection: sqlite3.Connection) -> None:
    """Create an empty database or validate the existing schema in the caller's transaction."""
    connection.execute("BEGIN IMMEDIATE")
    version = connection.execute("PRAGMA user_version").fetchone()[0]
    if version == 0:
        # Do not adopt or overwrite an unrelated database with unversioned tables.
        if connection.execute(
            "SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' LIMIT 1"
        ).fetchone() is not None:
            raise LifecycleSchemaError()
        for _kind, _name, sql in SCHEMA_DEFINITIONS:
            connection.execute(sql)
        connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
    check_schema(connection)
    check_reservations(connection)
