//! Shared-state primitives that also build without `std`.
#[cfg(target_has_atomic = "ptr")]
pub(crate) use alloc::sync::Arc;
#[cfg(not(target_has_atomic = "ptr"))]
pub(crate) use portable_atomic_util::Arc;
#[cfg(feature = "std")]
pub(crate) use std::sync::OnceLock;

/// `std::sync::OnceLock` for builds without `std`.
#[cfg(not(feature = "std"))]
#[derive(Debug, Default)]
pub(crate) struct OnceLock<T>(spin::Once<T>);

#[cfg(not(feature = "std"))]
impl<T> OnceLock<T> {
    pub(crate) const fn new() -> Self {
        Self(spin::Once::new())
    }

    pub(crate) fn get(&self) -> Option<&T> {
        self.0.get()
    }

    pub(crate) fn get_or_init(&self, f: impl FnOnce() -> T) -> &T {
        self.0.call_once(f)
    }

    pub(crate) fn set(&self, value: T) -> Result<(), T> {
        let mut value = Some(value);
        self.0.call_once(|| value.take().expect("the value is taken once"));
        value.map_or(Ok(()), Err)
    }

    pub(crate) fn take(&mut self) -> Option<T> {
        core::mem::take(&mut self.0).try_into_inner()
    }
}
