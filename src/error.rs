//! A string error with context, in place of `anyhow`: the server only ever
//! formats its errors, never matches on them.

use std::fmt;

/// An error message, with any context prepended (`outer: inner`).
pub struct Error(String);

/// `Result` defaulting to [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// An error from a message.
    pub fn msg(m: impl fmt::Display) -> Self {
        Self(m.to_string())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// `main` returning `Err` prints Debug: keep it the plain message.
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// Not `std::error::Error` itself, so this blanket impl cannot overlap
// `From<Error> for Error` (the same trick as anyhow).
impl<E: std::error::Error> From<E> for Error {
    fn from(e: E) -> Self {
        Self(e.to_string())
    }
}

/// Attach context to a failure.
pub trait Context<T> {
    /// Prefix the error with `c`.
    fn context(self, c: impl fmt::Display) -> Result<T>;
    /// Prefix the error with a lazily built message.
    fn with_context<D: fmt::Display>(self, f: impl FnOnce() -> D) -> Result<T>;
}

impl<T, E: fmt::Display> Context<T> for Result<T, E> {
    fn context(self, c: impl fmt::Display) -> Result<T> {
        self.map_err(|e| Error(format!("{c}: {e}")))
    }
    fn with_context<D: fmt::Display>(self, f: impl FnOnce() -> D) -> Result<T> {
        self.map_err(|e| Error(format!("{}: {e}", f())))
    }
}

impl<T> Context<T> for Option<T> {
    fn context(self, c: impl fmt::Display) -> Result<T> {
        self.ok_or_else(|| Error(c.to_string()))
    }
    fn with_context<D: fmt::Display>(self, f: impl FnOnce() -> D) -> Result<T> {
        self.ok_or_else(|| Error(f().to_string()))
    }
}

/// Return early with a formatted [`Error`].
#[macro_export]
macro_rules! bail {
    ($($t:tt)*) => { return Err($crate::error::Error::msg(format!($($t)*))) };
}

/// [`bail!`] unless the condition holds.
#[macro_export]
macro_rules! ensure {
    ($c:expr, $($t:tt)*) => { if !$c { $crate::bail!($($t)*) } };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_nests_outer_first() {
        let r: Result<()> = Err(std::io::Error::other("disk on fire")).context("write blob");
        let r = r.with_context(|| "upload abc");
        assert_eq!(
            r.unwrap_err().to_string(),
            "upload abc: write blob: disk on fire"
        );
    }
}
