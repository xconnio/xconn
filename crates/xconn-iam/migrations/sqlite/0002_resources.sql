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
