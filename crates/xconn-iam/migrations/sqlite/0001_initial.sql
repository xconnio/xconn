-- Times are Unix milliseconds.
CREATE TABLE accounts (
    id TEXT PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    password_hash TEXT,
    password_salt TEXT,
    password_iterations INTEGER,
    password_key_length INTEGER,
    verified_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    version INTEGER NOT NULL,
    CHECK ((password_hash IS NULL) = (password_salt IS NULL)
        AND (password_hash IS NULL) = (password_iterations IS NULL)
        AND (password_hash IS NULL) = (password_key_length IS NULL))
);

CREATE TABLE otp_state (
    account_id TEXT NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    purpose TEXT NOT NULL CHECK (purpose IN ('verify', 'login', 'password_reset')),
    code_hash TEXT,
    expires_at INTEGER,
    last_sent_at INTEGER,
    send_count INTEGER NOT NULL,
    window_started_at INTEGER,
    verify_attempts INTEGER NOT NULL,
    version INTEGER NOT NULL,
    PRIMARY KEY (account_id, purpose)
);

CREATE TABLE principals (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    public_key TEXT NOT NULL UNIQUE,
    device_id TEXT,
    name TEXT,
    created_at INTEGER NOT NULL,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER,
    -- A key granted for one purpose signs in with this role instead of the account's.
    role TEXT,
    UNIQUE (account_id, device_id)
);

CREATE TABLE resources (
    id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    authid TEXT NOT NULL UNIQUE,
    public_key TEXT NOT NULL UNIQUE,
    realm TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    version INTEGER NOT NULL,
    UNIQUE (owner_id, name)
);

CREATE TABLE access (
    resource_id TEXT NOT NULL REFERENCES resources (id) ON DELETE CASCADE,
    account_id TEXT NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK (role IN ('owner', 'admin', 'member')),
    created_at INTEGER NOT NULL,
    PRIMARY KEY (resource_id, account_id)
);

CREATE INDEX access_account ON access (account_id);

CREATE TABLE invites (
    id TEXT PRIMARY KEY,
    resource_id TEXT NOT NULL REFERENCES resources (id) ON DELETE CASCADE,
    inviter_id TEXT NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    email TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('admin', 'member')),
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    UNIQUE (resource_id, email)
);

CREATE INDEX invites_email ON invites (email);
CREATE INDEX invites_inviter ON invites (inviter_id);
