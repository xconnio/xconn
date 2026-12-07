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
    UNIQUE (account_id, device_id)
);
