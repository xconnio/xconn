CREATE TABLE accounts (
    id uuid PRIMARY KEY,
    email text NOT NULL UNIQUE,
    name text NOT NULL,
    password_hash text,
    password_salt text,
    password_iterations integer,
    password_key_length integer,
    verified_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    version bigint NOT NULL,
    CHECK ((password_hash IS NULL) = (password_salt IS NULL)
        AND (password_hash IS NULL) = (password_iterations IS NULL)
        AND (password_hash IS NULL) = (password_key_length IS NULL))
);

CREATE TABLE otp_state (
    account_id uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    purpose text NOT NULL CHECK (purpose IN ('verify', 'login', 'password_reset')),
    code_hash text,
    expires_at timestamptz,
    last_sent_at timestamptz,
    send_count integer NOT NULL,
    window_started_at timestamptz,
    verify_attempts integer NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (account_id, purpose)
);

CREATE TABLE principals (
    id uuid PRIMARY KEY,
    account_id uuid NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    public_key text NOT NULL UNIQUE,
    device_id text,
    name text,
    created_at timestamptz NOT NULL,
    issued_at timestamptz NOT NULL,
    expires_at timestamptz,
    UNIQUE (account_id, device_id)
);
