-- Schema 8 used to verify that unsupported databases are preserved.
PRAGMA user_version = 8;
CREATE TABLE lifecycle_records (
            sandbox_id TEXT PRIMARY KEY NOT NULL,
            transaction_id TEXT NOT NULL,
            created_at_us INTEGER NOT NULL,
            expires_at_us INTEGER NOT NULL CHECK (expires_at_us >= created_at_us),
            version INTEGER NOT NULL CHECK (version >= 0),
            management_state TEXT NOT NULL
                CHECK (management_state IN ('pending', 'active', 'deleting')),
            workspace_id TEXT REFERENCES workspaces(workspace_id),
            UNIQUE (workspace_id)
        ) STRICT;
CREATE INDEX lifecycle_expiration_idx
        ON lifecycle_records (expires_at_us, sandbox_id);
CREATE TABLE workspaces (
            workspace_id TEXT PRIMARY KEY NOT NULL,
            creation_token TEXT NOT NULL UNIQUE,
            volume_name TEXT NOT NULL UNIQUE,
            image_id TEXT NOT NULL,
            created_at_us INTEGER NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 0),
            management_state TEXT NOT NULL
                CHECK (management_state IN ('pending', 'available', 'deleting'))
        ) STRICT;
CREATE TABLE endpoint_credentials (
            sandbox_id TEXT PRIMARY KEY NOT NULL
                REFERENCES lifecycle_records(sandbox_id) ON DELETE CASCADE,
            transaction_id TEXT NOT NULL,
            access_token TEXT NOT NULL CHECK (length(access_token) = 43)
        ) STRICT;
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
        END;
CREATE TRIGGER lifecycle_workspace_guard
        BEFORE UPDATE OF sandbox_id, transaction_id, workspace_id ON lifecycle_records
        WHEN OLD.workspace_id IS NOT NEW.workspace_id
          OR (OLD.workspace_id IS NOT NULL AND (
              OLD.sandbox_id IS NOT NEW.sandbox_id OR OLD.transaction_id IS NOT NEW.transaction_id
          ))
        BEGIN
            SELECT RAISE(ABORT, 'workspace holder cannot change');
        END;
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
        ) STRICT;
