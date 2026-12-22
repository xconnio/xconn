// Shared by the SQLite and Postgres stores through `include!`. The including module
// defines `Db`, `SqlStore` and the `id`, `get_id`, `ts`, `opt_ts`, `get_ts` and
// `get_opt_ts` conversions for its column types.

use crate::error::StoreError;
use crate::model::{Access, Account, Invite, OtpPurpose, OtpState, Password, Principal, Resource, Role};
use crate::store::{AccountStore, InviteStore, PrincipalStore, ResourceStore};
use async_trait::async_trait;
use sqlx::Row;
use uuid::Uuid;

type DbRow = <Db as sqlx::Database>::Row;

fn backend(error: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(error.to_string())
}

fn classify(error: sqlx::Error) -> StoreError {
    if let sqlx::Error::Database(database) = &error {
        match database.kind() {
            sqlx::error::ErrorKind::UniqueViolation => return StoreError::Conflict,
            sqlx::error::ErrorKind::ForeignKeyViolation => return StoreError::NotFound,
            _ => {}
        }
    }
    backend(error)
}

fn account_from(row: &DbRow) -> Result<Account, StoreError> {
    let password = match row.try_get::<Option<String>, _>("password_hash").map_err(backend)? {
        Some(hash) => Some(Password {
            hash,
            salt: row.try_get("password_salt").map_err(backend)?,
            iterations: row.try_get::<i32, _>("password_iterations").map_err(backend)? as u32,
            key_length: row.try_get::<i32, _>("password_key_length").map_err(backend)? as u32,
        }),
        None => None,
    };
    Ok(Account {
        id: get_id(row, "id")?,
        email: row.try_get("email").map_err(backend)?,
        name: row.try_get("name").map_err(backend)?,
        password,
        verified_at: get_opt_ts(row, "verified_at")?,
        created_at: get_ts(row, "created_at")?,
        updated_at: get_ts(row, "updated_at")?,
        version: row.try_get("version").map_err(backend)?,
    })
}

fn otp_from(row: &DbRow) -> Result<OtpState, StoreError> {
    let purpose: String = row.try_get("purpose").map_err(backend)?;
    Ok(OtpState {
        account_id: get_id(row, "account_id")?,
        purpose: OtpPurpose::parse(&purpose).ok_or_else(|| backend(format!("unknown purpose '{purpose}'")))?,
        code_hash: row.try_get("code_hash").map_err(backend)?,
        expires_at: get_opt_ts(row, "expires_at")?,
        last_sent_at: get_opt_ts(row, "last_sent_at")?,
        send_count: row.try_get::<i32, _>("send_count").map_err(backend)? as u32,
        window_started_at: get_opt_ts(row, "window_started_at")?,
        verify_attempts: row.try_get::<i32, _>("verify_attempts").map_err(backend)? as u32,
        version: row.try_get("version").map_err(backend)?,
    })
}

fn principal_from(row: &DbRow) -> Result<Principal, StoreError> {
    Ok(Principal {
        id: get_id(row, "id")?,
        account_id: get_id(row, "account_id")?,
        public_key: row.try_get("public_key").map_err(backend)?,
        device_id: row.try_get("device_id").map_err(backend)?,
        name: row.try_get("name").map_err(backend)?,
        created_at: get_ts(row, "created_at")?,
        issued_at: get_ts(row, "issued_at")?,
        expires_at: get_opt_ts(row, "expires_at")?,
        role: row.try_get("role").map_err(backend)?,
    })
}

fn resource_from(row: &DbRow) -> Result<Resource, StoreError> {
    Ok(Resource {
        id: get_id(row, "id")?,
        owner_id: get_id(row, "owner_id")?,
        name: row.try_get("name").map_err(backend)?,
        authid: row.try_get("authid").map_err(backend)?,
        public_key: row.try_get("public_key").map_err(backend)?,
        realm: row.try_get("realm").map_err(backend)?,
        created_at: get_ts(row, "created_at")?,
        updated_at: get_ts(row, "updated_at")?,
        version: row.try_get("version").map_err(backend)?,
    })
}

fn role_from(row: &DbRow) -> Result<Role, StoreError> {
    let role: String = row.try_get("role").map_err(backend)?;
    Role::parse(&role).ok_or_else(|| backend(format!("unknown role '{role}'")))
}

fn access_from(row: &DbRow) -> Result<Access, StoreError> {
    Ok(Access {
        resource_id: get_id(row, "resource_id")?,
        account_id: get_id(row, "account_id")?,
        role: role_from(row)?,
        created_at: get_ts(row, "created_at")?,
    })
}

fn invite_from(row: &DbRow) -> Result<Invite, StoreError> {
    Ok(Invite {
        id: get_id(row, "id")?,
        resource_id: get_id(row, "resource_id")?,
        inviter_id: get_id(row, "inviter_id")?,
        email: row.try_get("email").map_err(backend)?,
        role: role_from(row)?,
        created_at: get_ts(row, "created_at")?,
        expires_at: get_ts(row, "expires_at")?,
    })
}

impl SqlStore {
    async fn exists(&self, query: &'static str, key: Uuid) -> Result<bool, StoreError> {
        let row = sqlx::query(query)
            .bind(id(key))
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
        Ok(row.is_some())
    }
}

#[async_trait]
impl AccountStore for SqlStore {
    async fn insert_account(&self, account: &Account) -> Result<(), StoreError> {
        let password = account.password.as_ref();
        sqlx::query(
            "INSERT INTO accounts (id, email, name, password_hash, password_salt, password_iterations, \
             password_key_length, verified_at, created_at, updated_at, version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(id(account.id))
        .bind(&account.email)
        .bind(&account.name)
        .bind(password.map(|password| password.hash.clone()))
        .bind(password.map(|password| password.salt.clone()))
        .bind(password.map(|password| password.iterations as i32))
        .bind(password.map(|password| password.key_length as i32))
        .bind(opt_ts(account.verified_at))
        .bind(ts(account.created_at))
        .bind(ts(account.updated_at))
        .bind(account.version)
        .execute(&self.pool)
        .await
        .map_err(classify)?;
        Ok(())
    }

    async fn account_by_id(&self, account_id: Uuid) -> Result<Option<Account>, StoreError> {
        sqlx::query("SELECT * FROM accounts WHERE id = $1")
            .bind(id(account_id))
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(account_from)
            .transpose()
    }

    async fn account_by_email(&self, email: &str) -> Result<Option<Account>, StoreError> {
        sqlx::query("SELECT * FROM accounts WHERE email = $1")
            .bind(email)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(account_from)
            .transpose()
    }

    async fn update_account(&self, account: &Account) -> Result<(), StoreError> {
        let password = account.password.as_ref();
        let updated = sqlx::query(
            "UPDATE accounts SET email = $1, name = $2, password_hash = $3, password_salt = $4, \
             password_iterations = $5, password_key_length = $6, verified_at = $7, updated_at = $8, \
             version = version + 1 WHERE id = $9 AND version = $10",
        )
        .bind(&account.email)
        .bind(&account.name)
        .bind(password.map(|password| password.hash.clone()))
        .bind(password.map(|password| password.salt.clone()))
        .bind(password.map(|password| password.iterations as i32))
        .bind(password.map(|password| password.key_length as i32))
        .bind(opt_ts(account.verified_at))
        .bind(ts(account.updated_at))
        .bind(id(account.id))
        .bind(account.version)
        .execute(&self.pool)
        .await
        .map_err(classify)?;
        if updated.rows_affected() == 1 {
            Ok(())
        } else if self.exists("SELECT 1 FROM accounts WHERE id = $1", account.id).await? {
            Err(StoreError::Conflict)
        } else {
            Err(StoreError::NotFound)
        }
    }

    async fn delete_account(&self, account_id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM accounts WHERE id = $1")
            .bind(id(account_id))
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    async fn otp_state(&self, account_id: Uuid, purpose: OtpPurpose) -> Result<Option<OtpState>, StoreError> {
        sqlx::query("SELECT * FROM otp_state WHERE account_id = $1 AND purpose = $2")
            .bind(id(account_id))
            .bind(purpose.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(otp_from)
            .transpose()
    }

    async fn update_otp_state(&self, state: &OtpState) -> Result<(), StoreError> {
        if state.version == 0 {
            sqlx::query(
                "INSERT INTO otp_state (code_hash, expires_at, last_sent_at, send_count, window_started_at, \
                 verify_attempts, account_id, purpose, version) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1)",
            )
            .bind(&state.code_hash)
            .bind(opt_ts(state.expires_at))
            .bind(opt_ts(state.last_sent_at))
            .bind(state.send_count as i32)
            .bind(opt_ts(state.window_started_at))
            .bind(state.verify_attempts as i32)
            .bind(id(state.account_id))
            .bind(state.purpose.as_str())
            .execute(&self.pool)
            .await
            .map_err(classify)?;
            return Ok(());
        }
        let updated = sqlx::query(
            "UPDATE otp_state SET code_hash = $1, expires_at = $2, last_sent_at = $3, send_count = $4, \
             window_started_at = $5, verify_attempts = $6, version = version + 1 \
             WHERE account_id = $7 AND purpose = $8 AND version = $9",
        )
        .bind(&state.code_hash)
        .bind(opt_ts(state.expires_at))
        .bind(opt_ts(state.last_sent_at))
        .bind(state.send_count as i32)
        .bind(opt_ts(state.window_started_at))
        .bind(state.verify_attempts as i32)
        .bind(id(state.account_id))
        .bind(state.purpose.as_str())
        .bind(state.version)
        .execute(&self.pool)
        .await
        .map_err(classify)?;
        if updated.rows_affected() == 1 {
            return Ok(());
        }
        let stored = self.otp_state(state.account_id, state.purpose).await?;
        Err(if stored.is_some() {
            StoreError::Conflict
        } else {
            StoreError::NotFound
        })
    }
}

#[async_trait]
impl PrincipalStore for SqlStore {
    async fn insert_principal(&self, principal: &Principal) -> Result<(), StoreError> {
        insert_principal(&self.pool, principal).await
    }

    async fn principal_by_key(&self, public_key: &str) -> Result<Option<Principal>, StoreError> {
        sqlx::query("SELECT * FROM principals WHERE public_key = $1")
            .bind(public_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(principal_from)
            .transpose()
    }

    async fn principals(&self, account_id: Uuid) -> Result<Vec<Principal>, StoreError> {
        sqlx::query("SELECT * FROM principals WHERE account_id = $1 ORDER BY created_at, id")
            .bind(id(account_id))
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .iter()
            .map(principal_from)
            .collect()
    }

    async fn replace_principal(&self, old_id: Uuid, new: &Principal) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM principals WHERE id = $1")
            .bind(id(old_id))
            .execute(&mut *transaction)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        insert_principal(&mut *transaction, new).await?;
        transaction.commit().await.map_err(backend)
    }

    async fn delete_principal(&self, principal_id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM principals WHERE id = $1")
            .bind(id(principal_id))
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }
}

async fn insert_principal<'c>(
    executor: impl sqlx::Executor<'c, Database = Db>,
    principal: &Principal,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO principals (id, account_id, public_key, device_id, name, created_at, issued_at, expires_at, role) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(id(principal.id))
    .bind(id(principal.account_id))
    .bind(&principal.public_key)
    .bind(&principal.device_id)
    .bind(&principal.name)
    .bind(ts(principal.created_at))
    .bind(ts(principal.issued_at))
    .bind(opt_ts(principal.expires_at))
    .bind(&principal.role)
    .execute(executor)
    .await
    .map_err(classify)?;
    Ok(())
}

#[async_trait]
impl ResourceStore for SqlStore {
    async fn insert_resource(&self, resource: &Resource, owner: &Access) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO resources (id, owner_id, name, authid, public_key, realm, created_at, updated_at, version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(id(resource.id))
        .bind(id(resource.owner_id))
        .bind(&resource.name)
        .bind(&resource.authid)
        .bind(&resource.public_key)
        .bind(&resource.realm)
        .bind(ts(resource.created_at))
        .bind(ts(resource.updated_at))
        .bind(resource.version)
        .execute(&mut *transaction)
        .await
        .map_err(classify)?;
        put_access(&mut *transaction, owner).await?;
        transaction.commit().await.map_err(backend)
    }

    async fn resource_by_id(&self, resource_id: Uuid) -> Result<Option<Resource>, StoreError> {
        sqlx::query("SELECT * FROM resources WHERE id = $1")
            .bind(id(resource_id))
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(resource_from)
            .transpose()
    }

    async fn resource_by_realm(&self, realm: &str) -> Result<Option<Resource>, StoreError> {
        sqlx::query("SELECT * FROM resources WHERE realm = $1")
            .bind(realm)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(resource_from)
            .transpose()
    }

    async fn resource_by_authid(&self, authid: &str) -> Result<Option<Resource>, StoreError> {
        sqlx::query("SELECT * FROM resources WHERE authid = $1")
            .bind(authid)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(resource_from)
            .transpose()
    }

    async fn resources_for(&self, account_id: Uuid) -> Result<Vec<(Resource, Role)>, StoreError> {
        sqlx::query(
            "SELECT resources.*, access.role FROM resources JOIN access ON access.resource_id = resources.id \
             WHERE access.account_id = $1 ORDER BY resources.created_at, resources.id",
        )
        .bind(id(account_id))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .iter()
        .map(|row| Ok((resource_from(row)?, role_from(row)?)))
        .collect()
    }

    async fn update_resource(&self, resource: &Resource) -> Result<(), StoreError> {
        let updated = sqlx::query(
            "UPDATE resources SET name = $1, authid = $2, public_key = $3, realm = $4, updated_at = $5, \
             version = version + 1 WHERE id = $6 AND version = $7",
        )
        .bind(&resource.name)
        .bind(&resource.authid)
        .bind(&resource.public_key)
        .bind(&resource.realm)
        .bind(ts(resource.updated_at))
        .bind(id(resource.id))
        .bind(resource.version)
        .execute(&self.pool)
        .await
        .map_err(classify)?;
        if updated.rows_affected() == 1 {
            Ok(())
        } else if self.exists("SELECT 1 FROM resources WHERE id = $1", resource.id).await? {
            Err(StoreError::Conflict)
        } else {
            Err(StoreError::NotFound)
        }
    }

    async fn delete_resource(&self, resource_id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM resources WHERE id = $1")
            .bind(id(resource_id))
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    async fn access(&self, resource_id: Uuid, account_id: Uuid) -> Result<Option<Access>, StoreError> {
        sqlx::query("SELECT * FROM access WHERE resource_id = $1 AND account_id = $2")
            .bind(id(resource_id))
            .bind(id(account_id))
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(access_from)
            .transpose()
    }

    async fn accesses(&self, resource_id: Uuid) -> Result<Vec<Access>, StoreError> {
        sqlx::query("SELECT * FROM access WHERE resource_id = $1 ORDER BY created_at, account_id")
            .bind(id(resource_id))
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .iter()
            .map(access_from)
            .collect()
    }

    async fn put_access(&self, access: &Access) -> Result<(), StoreError> {
        put_access(&self.pool, access).await
    }

    async fn delete_access(&self, resource_id: Uuid, account_id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM access WHERE resource_id = $1 AND account_id = $2")
            .bind(id(resource_id))
            .bind(id(account_id))
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }
}

async fn put_access<'c>(executor: impl sqlx::Executor<'c, Database = Db>, access: &Access) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO access (resource_id, account_id, role, created_at) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (resource_id, account_id) DO UPDATE SET role = excluded.role",
    )
    .bind(id(access.resource_id))
    .bind(id(access.account_id))
    .bind(access.role.as_str())
    .bind(ts(access.created_at))
    .execute(executor)
    .await
    .map_err(classify)?;
    Ok(())
}

#[async_trait]
impl InviteStore for SqlStore {
    async fn insert_invite(&self, invite: &Invite) -> Result<(), StoreError> {
        sqlx::query(
            "INSERT INTO invites (id, resource_id, inviter_id, email, role, created_at, expires_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(id(invite.id))
        .bind(id(invite.resource_id))
        .bind(id(invite.inviter_id))
        .bind(&invite.email)
        .bind(invite.role.as_str())
        .bind(ts(invite.created_at))
        .bind(ts(invite.expires_at))
        .execute(&self.pool)
        .await
        .map_err(classify)?;
        Ok(())
    }

    async fn invite(&self, invite_id: Uuid) -> Result<Option<Invite>, StoreError> {
        sqlx::query("SELECT * FROM invites WHERE id = $1")
            .bind(id(invite_id))
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?
            .as_ref()
            .map(invite_from)
            .transpose()
    }

    async fn invites_to(&self, email: &str) -> Result<Vec<Invite>, StoreError> {
        sqlx::query("SELECT * FROM invites WHERE email = $1 ORDER BY created_at, id")
            .bind(email)
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .iter()
            .map(invite_from)
            .collect()
    }

    async fn invites_from(&self, inviter_id: Uuid) -> Result<Vec<Invite>, StoreError> {
        sqlx::query("SELECT * FROM invites WHERE inviter_id = $1 ORDER BY created_at, id")
            .bind(id(inviter_id))
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .iter()
            .map(invite_from)
            .collect()
    }

    async fn delete_invite(&self, invite_id: Uuid) -> Result<(), StoreError> {
        let deleted = sqlx::query("DELETE FROM invites WHERE id = $1")
            .bind(id(invite_id))
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    async fn accept_invite(&self, invite_id: Uuid, access: &Access) -> Result<(), StoreError> {
        let mut transaction = self.pool.begin().await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM invites WHERE id = $1")
            .bind(id(invite_id))
            .execute(&mut *transaction)
            .await
            .map_err(backend)?;
        if deleted.rows_affected() == 0 {
            return Err(StoreError::NotFound);
        }
        put_access(&mut *transaction, access).await?;
        transaction.commit().await.map_err(backend)
    }
}
