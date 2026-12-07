use crate::model::Timestamp;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteRow};
use std::str::FromStr;

type Db = sqlx::Sqlite;
type SqlStore = SqliteStore;

/// Stores in SQLite: IDs as text, times as Unix milliseconds.
pub struct SqliteStore {
    pool: SqlitePool,
}

impl SqliteStore {
    /// Opens `url` (`sqlite:///var/lib/xconn/iam.db`, `sqlite::memory:`), creating the
    /// database if needed, and brings its tables up to date.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let options = SqliteConnectOptions::from_str(url)
            .map_err(backend)?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal);
        let pool = if url.contains(":memory:") || url.contains("mode=memory") {
            // An in-memory database lives only while a connection to it is open, and shared
            // connections lock whole tables, so it gets one connection that is never closed.
            SqlitePoolOptions::new()
                .max_connections(1)
                .min_connections(1)
                .idle_timeout(None)
                .max_lifetime(None)
        } else {
            SqlitePoolOptions::new().max_connections(8)
        };
        let pool = pool.connect_with(options).await.map_err(backend)?;
        sqlx::migrate!("migrations/sqlite").run(&pool).await.map_err(backend)?;
        Ok(Self { pool })
    }
}

fn id(id: Uuid) -> String {
    id.to_string()
}

fn get_id(row: &SqliteRow, column: &str) -> Result<Uuid, StoreError> {
    let text: String = row.try_get(column).map_err(backend)?;
    Uuid::parse_str(&text).map_err(backend)
}

fn ts(time: Timestamp) -> i64 {
    time
}

fn opt_ts(time: Option<Timestamp>) -> Option<i64> {
    time
}

fn get_ts(row: &SqliteRow, column: &str) -> Result<Timestamp, StoreError> {
    row.try_get(column).map_err(backend)
}

fn get_opt_ts(row: &SqliteRow, column: &str) -> Result<Option<Timestamp>, StoreError> {
    row.try_get(column).map_err(backend)
}

include!("sql.rs");
