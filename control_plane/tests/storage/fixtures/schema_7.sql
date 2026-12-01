-- Historical schema 7 for testing rejection of unsupported databases.
PRAGMA user_version = 7;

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
