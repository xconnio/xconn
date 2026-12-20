//! A single controller writes append-only cluster revisions. Every mutation
//! names its predecessor, so two administrators cannot overwrite each other.
use super::{
    agent,
    cluster::{Clusters, Tokens},
    config::{self, Result},
    controller::Record,
};
use sha2::{Digest, Sha256};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions},
};
use std::{collections::HashMap, path::Path, sync::Arc};
use xconn::{Invocation, Result as RpcResult, Session, Value};

pub const PREFIX: &str = "io.xconn.controller.cluster.";
pub const ADMIN: &str = "xconn.cluster.admin";
const REJECTED: &str = "io.xconn.error.cluster_rejected";
const CONFLICT: &str = "io.xconn.error.revision_conflict";
const STALE: &str = "the expected revision is not the current revision";

pub struct Store {
    db: SqlitePool,
    tokens: Tokens,
}

impl Store {
    pub async fn open(path: &Path, tokens: Tokens) -> Result<Self> {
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
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal);
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS clusters(name TEXT PRIMARY KEY, token BLOB NOT NULL UNIQUE);
             CREATE TABLE IF NOT EXISTS revisions(
                 cluster_name TEXT NOT NULL REFERENCES clusters(name), revision INTEGER NOT NULL,
                 config TEXT NOT NULL, author TEXT NOT NULL, created INTEGER NOT NULL DEFAULT(unixepoch()),
                 restored_from INTEGER, PRIMARY KEY(cluster_name,revision));",
        )
        .execute(&db)
        .await?;
        let rows = sqlx::query_as::<_, (String, Vec<u8>)>("SELECT name,token FROM clusters")
            .fetch_all(&db)
            .await?;
        for (name, hash) in rows {
            tokens
                .write()
                .unwrap()
                .insert(name, hash.try_into().map_err(|_| "invalid token digest")?);
        }
        Ok(Self { db, tokens })
    }

    pub async fn desired(&self, name: &str) -> Result<Record> {
        let (revision, config) = sqlx::query_as::<_, (i64, String)>(
            "SELECT revision,config FROM revisions WHERE cluster_name=? ORDER BY revision DESC LIMIT 1",
        )
        .bind(name)
        .fetch_optional(&self.db)
        .await?
        .ok_or("no such cluster")?;
        Ok(Record {
            revision: revision.try_into()?,
            config,
        })
    }

    async fn change(&self, name: &str, author: &str, args: &[Value], operation: &str) -> Result<Value> {
        let (expected, config, token, restored) = match (operation, args) {
            ("create", [Value::Str(token), Value::Str(text)]) if token.trim().len() >= 32 => (
                0,
                text.clone(),
                Some(<[u8; 32]>::from(Sha256::digest(token.trim()))),
                None,
            ),
            ("apply", [version, Value::Str(text)]) => (number(version)?, text.clone(), None, None),
            ("rollback", [version, source]) => {
                let source = number(source)?;
                let text =
                    sqlx::query_scalar::<_, String>("SELECT config FROM revisions WHERE cluster_name=? AND revision=?")
                        .bind(name)
                        .bind(source)
                        .fetch_optional(&self.db)
                        .await?
                        .ok_or("no such revision")?;
                (number(version)?, text, None, Some(source))
            }
            _ => return Err("invalid arguments".into()),
        };
        config::check_cluster(name, &config)?;
        let mut tx = self.db.begin().await?;
        if let Some(hash) = token {
            sqlx::query("INSERT INTO clusters(name,token) VALUES(?,?)")
                .bind(name)
                .bind(hash.as_slice())
                .execute(&mut *tx)
                .await
                .map_err(|_| "the cluster name or enrollment token is already in use")?;
        }
        let revision = expected + 1;
        let result = sqlx::query(
            "INSERT INTO revisions(cluster_name,revision,config,author,restored_from)
             SELECT ?,?,?,?,? WHERE COALESCE((SELECT MAX(revision) FROM revisions WHERE cluster_name=?),0)=?",
        )
        .bind(name)
        .bind(revision)
        .bind(config)
        .bind(author)
        .bind(restored)
        .bind(name)
        .bind(expected)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(STALE.into());
        }
        tx.commit().await?;
        if let Some(hash) = token {
            self.tokens.write().unwrap().insert(name.into(), hash);
        }
        Ok(Value::UInt(revision as u64))
    }

    async fn manage(&self, clusters: &Clusters, operation: &str, inv: Invocation) -> Result<Value> {
        let Some(Value::Str(author)) = inv.details.get("caller_authid") else {
            return Err("missing caller".into());
        };
        if !matches!(inv.details.get("caller_authrole"),Some(Value::Str(role)) if role==ADMIN) {
            return Err("permission denied".into());
        }
        if operation == "list" && inv.args.is_empty() {
            let names = sqlx::query_scalar::<_, String>("SELECT name FROM clusters ORDER BY name")
                .fetch_all(&self.db)
                .await?;
            return Ok(Value::List(names.into_iter().map(Value::Str).collect()));
        }
        let [Value::Str(name), args @ ..] = inv.args.as_slice() else {
            return Err("missing name".into());
        };
        if !agent::valid_id(name) {
            return Err("invalid name".into());
        }
        match operation {
            "get" | "status" if args.is_empty() => {
                let record = self.desired(name).await?;
                let mut data = HashMap::from([("revision".into(), Value::UInt(record.revision))]);
                if operation == "get" {
                    data.insert("config".into(), Value::Str(record.config));
                } else {
                    data.insert("members".into(), clusters.status(name));
                }
                Ok(Value::Dict(data))
            }
            "history" if args.is_empty() => {
                let rows = sqlx::query_as::<_, (i64, String, i64, Option<i64>)>(
                    "SELECT revision,author,created,restored_from FROM revisions WHERE cluster_name=? ORDER BY revision DESC",
                )
                .bind(name)
                .fetch_all(&self.db)
                .await?;
                Ok(Value::List(
                    rows.into_iter()
                        .map(|(rev, user, time, source)| {
                            Value::Dict(HashMap::from([
                                ("revision".into(), Value::UInt(rev as u64)),
                                ("author".into(), Value::Str(user)),
                                ("created".into(), Value::Int(time)),
                                (
                                    "restored_from".into(),
                                    source.map_or(Value::Null, |rev| Value::UInt(rev as u64)),
                                ),
                            ]))
                        })
                        .collect(),
                ))
            }
            _ => self.change(name, author, args, operation).await,
        }
    }

    pub async fn register(clusters: &Arc<Clusters>, session: &Session) -> Result<()> {
        for operation in ["list", "get", "status", "create", "apply", "history", "rollback"] {
            let state = clusters.clone();
            let reply = session
                .register(&format!("{PREFIX}{operation}"), move |inv| {
                    let state = state.clone();
                    async move {
                        let Some(store) = &state.store else {
                            return RpcResult::error("wamp.error.unavailable");
                        };
                        match store.manage(&state, operation, inv).await {
                            Ok(value) => RpcResult::arg(value),
                            Err(error) if error.to_string() == STALE => config::reject(CONFLICT, error),
                            Err(error) => config::reject(REJECTED, error),
                        }
                    }
                })
                .send()
                .await?;
            if let Some(err) = reply.error {
                return Err(err.uri.into());
            }
        }
        Ok(())
    }
}

fn number(value: &Value) -> Result<i64> {
    match value {
        Value::Int(n) if (1..1 << 53).contains(n) => Ok(*n),
        Value::UInt(n) if (1..1 << 53).contains(n) => Ok(*n as i64),
        _ => Err("invalid revision".into()),
    }
}
