//! Keeps the usage of transfer quotas in a SQLite file or a PostgreSQL schema.
use super::config::{self, StoreConfig};
use sqlx::{
    Connection, PgConnection, SqlitePool,
    postgres::PgConnectOptions,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteLockingMode, SqlitePoolOptions},
};
use std::{path::Path, str::FromStr, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use xconn::{
    Error,
    router::{QuotaRecord, QuotaStore, QuotaSubject, QuotaUsage, TrafficUser},
};

/// Returns None if usage is kept in memory.
pub async fn open(config: &StoreConfig) -> config::Result<Option<Arc<dyn QuotaStore>>> {
    Ok(match config {
        StoreConfig::Memory => None,
        StoreConfig::Sqlite(path) => {
            let opened = SqliteQuotas::open(path).await;
            Some(Arc::new(opened.map_err(|error| {
                format!("Could not open the quota file {}: {error}", path.display())
            })?))
        }
        StoreConfig::Postgres { url, schema } => {
            let schema = schema.as_deref().unwrap_or("quotas");
            let opened = PostgresQuotas::open(url, schema).await;
            Some(Arc::new(opened.map_err(|error| {
                format!("Could not open the quota schema {schema}: {error}")
            })?))
        }
    })
}

/// The subject, then `used`, `resets_at`, `extension` and `override_limit` of each period.
type Row = (
    String,
    String,
    String,
    i64,
    i64,
    i64,
    Option<i64>,
    i64,
    i64,
    i64,
    Option<i64>,
);

fn record(row: Row) -> Result<QuotaRecord, Error> {
    let (kind, realm, name, used, resets_at, extension, limit, m_used, m_resets_at, m_extension, m_limit) = row;
    Ok(QuotaRecord {
        subject: subject(&kind, realm, name)?,
        daily: usage(used, resets_at, extension, limit)?,
        monthly: usage(m_used, m_resets_at, m_extension, m_limit)?,
    })
}

fn usage(used: i64, resets_at: i64, extension: i64, override_limit: Option<i64>) -> Result<QuotaUsage, Error> {
    let bytes = |value: i64| u64::try_from(value).map_err(|_| Error::new("the quota store has a negative number"));
    Ok(QuotaUsage {
        used: bytes(used)?,
        resets_at: bytes(resets_at)?,
        extension: bytes(extension)?,
        override_limit: override_limit.map(bytes).transpose()?,
    })
}

/// Neither database has unsigned integers.
fn signed(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

fn key(subject: &QuotaSubject) -> Result<(&str, &str, &str), Error> {
    Ok(match subject {
        QuotaSubject::User(TrafficUser::Account(account)) => ("account", "", account),
        QuotaSubject::User(TrafficUser::Authid { realm, authid }) => ("authid", realm, authid),
        QuotaSubject::User(TrafficUser::Anonymous { realm }) => ("anonymous", realm, ""),
        QuotaSubject::Realm(realm) => ("realm", realm, ""),
        QuotaSubject::OtherUsers => ("other_users", "", ""),
        QuotaSubject::OtherRealms => ("other_realms", "", ""),
        _ => return Err(Error::new("unknown kind of quota")),
    })
}

fn subject(kind: &str, realm: String, name: String) -> Result<QuotaSubject, Error> {
    Ok(match kind {
        "account" => QuotaSubject::User(TrafficUser::Account(name)),
        "authid" => QuotaSubject::User(TrafficUser::Authid { realm, authid: name }),
        "anonymous" => QuotaSubject::User(TrafficUser::Anonymous { realm }),
        "realm" => QuotaSubject::Realm(realm),
        "other_users" => QuotaSubject::OtherUsers,
        "other_realms" => QuotaSubject::OtherRealms,
        _ => return Err(Error::new(format!("the quota store has an unknown kind {kind}"))),
    })
}

fn failed(error: sqlx::Error) -> Error {
    Error::new(error.to_string())
}

struct SqliteQuotas(SqlitePool);

impl SqliteQuotas {
    async fn open(path: &Path) -> Result<Self, sqlx::Error> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .open(path)?;
        }
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            // Two routers would overwrite each other's usage.
            .locking_mode(SqliteLockingMode::Exclusive);
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(options)
            .await?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS quotas(
                 kind TEXT NOT NULL, realm TEXT NOT NULL, name TEXT NOT NULL,
                 daily_used INTEGER NOT NULL, daily_resets_at INTEGER NOT NULL,
                 daily_extension INTEGER NOT NULL, daily_override INTEGER,
                 monthly_used INTEGER NOT NULL, monthly_resets_at INTEGER NOT NULL,
                 monthly_extension INTEGER NOT NULL, monthly_override INTEGER,
                 PRIMARY KEY(kind,realm,name)) WITHOUT ROWID;
             DELETE FROM quotas WHERE monthly_resets_at <= unixepoch()
                 AND daily_override IS NULL AND monthly_override IS NULL;",
        )
        .execute(&db)
        .await?;
        Ok(Self(db))
    }
}

#[async_trait::async_trait]
impl QuotaStore for SqliteQuotas {
    async fn load(&self) -> Result<Vec<QuotaRecord>, Error> {
        let rows = sqlx::query_as("SELECT * FROM quotas").fetch_all(&self.0).await;
        rows.map_err(failed)?.into_iter().map(record).collect()
    }

    async fn save(&self, records: &[QuotaRecord]) -> Result<(), Error> {
        let mut tx = self.0.begin().await.map_err(failed)?;
        for record in records {
            let (kind, realm, name) = key(&record.subject)?;
            let mut query = sqlx::query("INSERT OR REPLACE INTO quotas VALUES(?,?,?,?,?,?,?,?,?,?,?)")
                .bind(kind)
                .bind(realm)
                .bind(name);
            for usage in [&record.daily, &record.monthly] {
                query = query
                    .bind(signed(usage.used))
                    .bind(signed(usage.resets_at))
                    .bind(signed(usage.extension))
                    .bind(usage.override_limit.map(signed));
            }
            query.execute(&mut *tx).await.map_err(failed)?;
        }
        tx.commit().await.map_err(failed)
    }
}

/// Only one router may use a schema. It holds this lock while it is connected.
const LOCK: &str = "SELECT pg_try_advisory_lock('quotas'::regclass::oid::bigint)";

struct PostgresQuotas {
    options: PgConnectOptions,
    /// Rises with each router that starts with this schema. One that lost its connection, and so its
    /// lock, must not overwrite what a later one saved.
    generation: i64,
    /// None after an error. The next save connects again.
    connection: Mutex<Option<PgConnection>>,
}

impl PostgresQuotas {
    async fn open(url: &str, schema: &str) -> config::Result<Self> {
        let allowed = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
        if !schema.chars().all(allowed) {
            return Err("the name must be a lowercase identifier".into());
        }
        let options = PgConnectOptions::from_str(url)?.options([
            ("search_path", schema),
            // Release the lock soon after the machine of a router has failed.
            ("tcp_keepalives_idle", "10"),
            ("tcp_keepalives_interval", "5"),
            ("tcp_keepalives_count", "3"),
        ]);
        let mut connection = PgConnection::connect_with(&options).await?;
        // Created only if missing, because the user may not be allowed to create schemas.
        let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = $1)")
            .bind(schema)
            .fetch_one(&mut connection)
            .await?;
        if !exists {
            // `schema` was checked above.
            let create = sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\""));
            sqlx::raw_sql(create).execute(&mut connection).await?;
        }
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS quotas(
                 kind TEXT NOT NULL, realm TEXT NOT NULL, name TEXT NOT NULL,
                 daily_used BIGINT NOT NULL, daily_resets_at BIGINT NOT NULL,
                 daily_extension BIGINT NOT NULL, daily_override BIGINT,
                 monthly_used BIGINT NOT NULL, monthly_resets_at BIGINT NOT NULL,
                 monthly_extension BIGINT NOT NULL, monthly_override BIGINT,
                 PRIMARY KEY(kind,realm,name));
             CREATE TABLE IF NOT EXISTS router(id INTEGER PRIMARY KEY, generation BIGINT NOT NULL);",
        )
        .execute(&mut connection)
        .await?;
        // The lock of a router that has just stopped may take a moment to go away.
        let locked = async {
            while !sqlx::query_scalar(LOCK).fetch_one(&mut connection).await? {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Ok::<_, sqlx::Error>(())
        };
        let locked = tokio::time::timeout(Duration::from_secs(5), locked).await;
        locked.map_err(|_| "another router uses it")??;
        sqlx::raw_sql(
            "DELETE FROM quotas WHERE monthly_resets_at <= extract(epoch FROM now())
                 AND daily_override IS NULL AND monthly_override IS NULL",
        )
        .execute(&mut connection)
        .await?;
        let generation = sqlx::query_scalar(
            "INSERT INTO router VALUES(1,1)
             ON CONFLICT(id) DO UPDATE SET generation = router.generation + 1 RETURNING generation",
        )
        .fetch_one(&mut connection)
        .await?;
        Ok(Self {
            options,
            generation,
            connection: Mutex::new(Some(connection)),
        })
    }

    async fn reconnect(&self) -> Result<PgConnection, Error> {
        let mut connection = PgConnection::connect_with(&self.options).await.map_err(failed)?;
        let locked = sqlx::query_scalar(LOCK).fetch_one(&mut connection).await;
        if !locked.map_err(failed)? {
            return Err(Error::new("another router uses the quota schema"));
        }
        let generation: Result<i64, _> = sqlx::query_scalar("SELECT generation FROM router")
            .fetch_one(&mut connection)
            .await;
        if generation.map_err(failed)? != self.generation {
            return Err(Error::new("another router has used the quota schema meanwhile"));
        }
        Ok(connection)
    }
}

#[async_trait::async_trait]
impl QuotaStore for PostgresQuotas {
    async fn load(&self) -> Result<Vec<QuotaRecord>, Error> {
        let mut connection = self.connection.lock().await;
        let connection = connection.as_mut().ok_or_else(|| Error::new("not connected"))?;
        let rows = sqlx::query_as("SELECT * FROM quotas").fetch_all(connection).await;
        rows.map_err(failed)?.into_iter().map(record).collect()
    }

    async fn save(&self, records: &[QuotaRecord]) -> Result<(), Error> {
        let keys = records.iter().map(|record| key(&record.subject));
        let keys = keys.collect::<Result<Vec<_>, _>>()?;
        let mut query = sqlx::query(
            "INSERT INTO quotas SELECT * FROM unnest($1::text[], $2::text[], $3::text[],
                 $4::bigint[], $5::bigint[], $6::bigint[], $7::bigint[],
                 $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[])
             ON CONFLICT(kind, realm, name) DO UPDATE SET
                 daily_used = excluded.daily_used, daily_resets_at = excluded.daily_resets_at,
                 daily_extension = excluded.daily_extension, daily_override = excluded.daily_override,
                 monthly_used = excluded.monthly_used, monthly_resets_at = excluded.monthly_resets_at,
                 monthly_extension = excluded.monthly_extension, monthly_override = excluded.monthly_override",
        )
        .bind(keys.iter().map(|key| key.0).collect::<Vec<_>>())
        .bind(keys.iter().map(|key| key.1).collect::<Vec<_>>())
        .bind(keys.iter().map(|key| key.2).collect::<Vec<_>>());
        for period in [
            |record: &QuotaRecord| record.daily,
            |record: &QuotaRecord| record.monthly,
        ] {
            let usages: Vec<_> = records.iter().map(period).collect();
            query = query
                .bind(usages.iter().map(|usage| signed(usage.used)).collect::<Vec<_>>())
                .bind(usages.iter().map(|usage| signed(usage.resets_at)).collect::<Vec<_>>())
                .bind(usages.iter().map(|usage| signed(usage.extension)).collect::<Vec<_>>())
                .bind(
                    usages
                        .iter()
                        .map(|usage| usage.override_limit.map(signed))
                        .collect::<Vec<_>>(),
                );
        }

        let mut current = self.connection.lock().await;
        // A save that fails or is given up drops the connection, and with it an unfinished write.
        let mut connection = match current.take() {
            Some(connection) => connection,
            None => self.reconnect().await?,
        };
        query.execute(&mut connection).await.map_err(failed)?;
        *current = Some(connection);
        Ok(())
    }
}
