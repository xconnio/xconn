use crate::model::{MAX_TIME, Timestamp};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use std::str::FromStr;
use time::OffsetDateTime;

type Db = sqlx::Postgres;
type SqlStore = PgStore;

pub const DEFAULT_SCHEMA: &str = "iam";

pub struct PgStore {
    pool: PgPool,
}

impl PgStore {
    /// Connects to `url` and keeps the tables in `schema` ([`DEFAULT_SCHEMA`] if None),
    /// creating it and bringing its tables up to date.
    pub async fn connect(url: &str, schema: Option<&str>) -> Result<Self, StoreError> {
        let schema = schema.unwrap_or(DEFAULT_SCHEMA);
        let valid = schema
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
            && schema.len() <= 63
            && !schema.starts_with("pg_")
            && schema
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
        if !valid {
            return Err(backend(format!("schema '{schema}' must be a lowercase identifier")));
        }
        let options = PgConnectOptions::from_str(url)
            .map_err(backend)?
            .options([("search_path", schema)]);
        let pool = PgPoolOptions::new().connect_with(options).await.map_err(backend)?;
        // Created only if missing: an app role may use a schema it is not allowed to create.
        let exists = sqlx::query("SELECT 1 FROM pg_namespace WHERE nspname = $1")
            .bind(schema)
            .fetch_optional(&pool)
            .await
            .map_err(backend)?
            .is_some();
        if !exists {
            // `schema` was checked above to be a lowercase identifier.
            match sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA \"{schema}\"")))
                .execute(&pool)
                .await
                .map_err(classify)
            {
                // Another replica created it first.
                Ok(_) | Err(StoreError::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        sqlx::migrate!("migrations/postgres")
            .run(&pool)
            .await
            .map_err(backend)?;
        Ok(Self { pool })
    }
}

/// Year 1, the earliest time `time` represents by default.
const MIN_TIME: Timestamp = -62_135_596_800_000;

fn id(id: Uuid) -> Uuid {
    id
}

fn get_id(row: &PgRow, column: &str) -> Result<Uuid, StoreError> {
    row.try_get(column).map_err(backend)
}

fn ts(time: Timestamp) -> OffsetDateTime {
    let nanos = i128::from(time.clamp(MIN_TIME, MAX_TIME)) * 1_000_000;
    OffsetDateTime::from_unix_timestamp_nanos(nanos).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn opt_ts(time: Option<Timestamp>) -> Option<OffsetDateTime> {
    time.map(ts)
}

fn millis(time: OffsetDateTime) -> Timestamp {
    (time.unix_timestamp_nanos() / 1_000_000) as Timestamp
}

fn get_ts(row: &PgRow, column: &str) -> Result<Timestamp, StoreError> {
    row.try_get(column).map(millis).map_err(backend)
}

fn get_opt_ts(row: &PgRow, column: &str) -> Result<Option<Timestamp>, StoreError> {
    row.try_get::<Option<OffsetDateTime>, _>(column)
        .map(|time| time.map(millis))
        .map_err(backend)
}

include!("sql.rs");
