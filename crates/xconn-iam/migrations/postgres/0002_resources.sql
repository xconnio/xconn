CREATE TABLE resources (
    id uuid PRIMARY KEY,
    owner_id uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    name text NOT NULL,
    authid text NOT NULL UNIQUE,
    public_key text NOT NULL UNIQUE,
    realm text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    version bigint NOT NULL,
    UNIQUE (owner_id, name)
);

CREATE TABLE access (
    resource_id uuid NOT NULL REFERENCES resources (id) ON DELETE CASCADE,
    account_id uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    role text NOT NULL CHECK (role IN ('owner', 'admin', 'member')),
    created_at timestamptz NOT NULL,
    PRIMARY KEY (resource_id, account_id)
);

CREATE INDEX access_account ON access (account_id);
