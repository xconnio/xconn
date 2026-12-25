//! Keep only fingerprints of applied settings. Never return credentials in a diff.
use super::{
    config::{self, Config, Result},
    listener,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

pub(super) struct Desired {
    pub config: Config,
    pub snapshot: Snapshot,
}

#[derive(Clone)]
pub(super) struct Snapshot {
    pub revision: u64,
    digest: [u8; 32],
    fixed: [u8; 32],
    pub listeners: [u8; 32],
    pub peers: [u8; 32],
    realms: HashMap<String, [u8; 32]>,
}

pub(super) struct Change {
    pub install: HashSet<String>,
    pub remove: HashSet<String>,
}

impl Desired {
    #[cfg(unix)]
    pub fn load(path: &Path, revision: u64) -> Result<Self> {
        Self::parse(
            &std::fs::read_to_string(path)?,
            path.parent().unwrap_or(Path::new(".")),
            revision,
        )
    }

    pub fn parse(text: &str, base: &Path, revision: u64) -> Result<Self> {
        let config = Config::parse(text, base)?;
        let mut document: serde_json::Value = config::yaml(text)?;
        let listeners = Sha256::digest(serde_json::to_vec(&document["listen"])?).into();
        let peers = Sha256::digest(serde_json::to_vec(&document["cluster"]["peers"])?).into();
        let mut digest = Sha256::new();
        digest.update(serde_json::to_vec(&document)?);
        let mut fixed = Sha256::new();
        for transport in &config.transports {
            if let Some(tls) = &transport.tls {
                listener::tls_config(tls)?;
            }
        }
        if let Some(cluster) = &config.cluster {
            let secret = Sha256::digest(&cluster.secret);
            digest.update(secret);
            fixed.update(secret);
            if let Some(cluster) = document["cluster"].as_object_mut() {
                cluster.remove("peers");
            }
        }
        let map = document.as_object_mut().ok_or("expected a router configuration")?;
        map.remove("listen");
        let mut realms = HashMap::new();
        if let Some(serde_json::Value::Object(entries)) = map.remove("realms") {
            for (name, value) in entries {
                let hash = Sha256::digest(serde_json::to_vec(&value)?);
                if config.iam.as_ref().is_some_and(|iam| iam.realm == name) {
                    fixed.update(hash);
                }
                realms.insert(name, hash.into());
            }
        }
        fixed.update(serde_json::to_vec(map)?);
        Ok(Self {
            config,
            snapshot: Snapshot {
                revision,
                listeners,
                peers,
                digest: digest.finalize().into(),
                fixed: fixed.finalize().into(),
                realms,
            },
        })
    }
}

impl Snapshot {
    pub fn diff(&self, next: &Self) -> Result<Change> {
        if next.revision < self.revision {
            return Err("stale router revision".into());
        }
        if next.revision == self.revision && next.digest != self.digest {
            return Err("revision already has different settings".into());
        }
        if next.fixed != self.fixed {
            return Err("change to startup-only settings requires a restart".into());
        }
        let changed = |a: &Self, b: &Self| {
            a.realms
                .iter()
                .filter_map(|(name, hash)| (b.realms.get(name) != Some(hash)).then_some(name.clone()))
                .collect()
        };
        Ok(Change {
            remove: changed(self, next),
            install: changed(next, self),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn revisions_cannot_go_back_or_change_contents() {
        let sample = "version: '1'\nlisten:\n  rawsocket: 127.0.0.1:0\nrealms:\n  realm1:\n    anonymous_role: anonymous\n    roles:\n      anonymous: []\n";
        let parse = |text: &str, n| Desired::parse(text, Path::new("."), n).unwrap().snapshot;
        let current = parse(sample, 7);
        let other = sample.replace("realm1", "other");
        assert!(current.diff(&parse(sample, 6)).is_err());
        assert!(current.diff(&parse(&other, 7)).is_err());
        let unchanged = current.diff(&parse(sample, 7)).unwrap();
        assert!(unchanged.remove.is_empty() && unchanged.install.is_empty());
        let diff = current.diff(&parse(&other, 8)).unwrap();
        assert!(diff.remove.contains("realm1") && diff.install.contains("other"));
    }
}
