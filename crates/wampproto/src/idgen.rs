use crate::messages::types::Error;
#[cfg(target_has_atomic = "64")]
use core::sync::atomic::{AtomicI64, Ordering};
#[cfg(all(not(target_has_atomic = "64"), not(feature = "std")))]
use spin::Mutex;
#[cfg(all(not(target_has_atomic = "64"), feature = "std"))]
use std::sync::Mutex;

pub const ID_MIN: i64 = 1;
pub const ID_MAX: i64 = 1 << 53;

#[cfg(feature = "router")]
pub fn generate_session_id() -> Result<i64, Error> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|e| Error::new(format!("failed to generate session ID: {e}")))?;
    // The domain has exactly 2^53 elements, so masking gives an unbiased sample.
    Ok((u64::from_le_bytes(bytes) & (ID_MAX as u64 - 1)) as i64 + 1)
}

#[derive(Debug, Default)]
pub struct SessionScopeIDGenerator {
    #[cfg(target_has_atomic = "64")]
    id: AtomicI64,
    #[cfg(not(target_has_atomic = "64"))]
    id: Mutex<i64>,
}

impl SessionScopeIDGenerator {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(not(target_has_atomic = "64"))]
    fn lock(&self) -> impl core::ops::DerefMut<Target = i64> + '_ {
        #[cfg(feature = "std")]
        return self.id.lock().unwrap();
        #[cfg(not(feature = "std"))]
        return self.id.lock();
    }

    pub fn next_id(&self) -> i64 {
        let next = |id| if id == ID_MAX { 1 } else { id + 1 };
        #[cfg(target_has_atomic = "64")]
        {
            let previous = self.id.update(Ordering::Relaxed, Ordering::Relaxed, next);
            next(previous)
        }
        #[cfg(not(target_has_atomic = "64"))]
        {
            let mut id = self.lock();
            *id = next(*id);
            *id
        }
    }

    pub fn current_id(&self) -> i64 {
        #[cfg(target_has_atomic = "64")]
        {
            self.id.load(Ordering::Relaxed)
        }
        #[cfg(not(target_has_atomic = "64"))]
        {
            *self.lock()
        }
    }

    /// Restore the counter without changing the next/wrap semantics.
    pub fn set_current_id(&self, id: i64) -> Result<(), Error> {
        if !(0..=ID_MAX).contains(&id) {
            return Err(Error::new("counter must be between 0 and ID_MAX"));
        }

        #[cfg(target_has_atomic = "64")]
        self.id.store(id, Ordering::Relaxed);
        #[cfg(not(target_has_atomic = "64"))]
        {
            *self.lock() = id;
        }
        Ok(())
    }
}
