//! Why work that may fail gave a caller nothing.

use core::{
    convert::Infallible,
    fmt,
};

use crate::pool::Error;

/// Why work that may fail gave a caller nothing: the pool's reasons, as [`Error`] has them, or
/// the work's own. What [`Pool::try_share`] and [`Pool::try_batch`] resolve to in place of a
/// response.
///
/// More reasons may be added without a breaking release, so a `match` on this needs a wildcard
/// arm.
///
/// [`Pool::try_batch`]: crate::Pool::try_batch
/// [`Pool::try_share`]: crate::Pool::try_share
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkError<E> {
    /// The pool had no room for another request in flight: [`Error::Full`].
    Full,
    /// The pool rejected the request: [`Error::Rejected`].
    Rejected,
    /// The pool is closed: [`Error::Closed`].
    Closed,
    /// The work failed, with this. Only the caller that ran it is told: whoever else it ran
    /// for reads no response, asks again, and one of them runs it.
    Work(E),
}

impl<E> WorkError<E> {
    /// The work's own error, or the pool's reason if the work never failed: for a caller that
    /// handles the two apart.
    ///
    /// ```
    /// use gateline::{
    ///     Error,
    ///     WorkError,
    /// };
    ///
    /// assert_eq!(
    ///     WorkError::Work("no such row").into_work(),
    ///     Ok("no such row")
    /// );
    /// assert_eq!(WorkError::<&str>::Full.into_work(), Err(Error::Full));
    /// ```
    pub fn into_work(self) -> Result<E, Error> {
        match self {
            WorkError::Full => Err(Error::Full),
            WorkError::Rejected => Err(Error::Rejected),
            WorkError::Closed => Err(Error::Closed),
            WorkError::Work(error) => Ok(error),
        }
    }

    /// The same, with the work's error passed through `map`.
    pub fn map_work<F>(self, map: impl FnOnce(E) -> F) -> WorkError<F> {
        match self {
            WorkError::Full => WorkError::Full,
            WorkError::Rejected => WorkError::Rejected,
            WorkError::Closed => WorkError::Closed,
            WorkError::Work(error) => WorkError::Work(map(error)),
        }
    }
}

impl<E> From<Error> for WorkError<E> {
    /// What the pool said of a request it gave no response.
    fn from(error: Error) -> WorkError<E> {
        match error {
            Error::Full => WorkError::Full,
            Error::Rejected => WorkError::Rejected,
            Error::Closed => WorkError::Closed,
        }
    }
}

impl<E: fmt::Display> fmt::Display for WorkError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WorkError::Full => fmt::Display::fmt(&Error::Full, f),
            WorkError::Rejected => fmt::Display::fmt(&Error::Rejected, f),
            WorkError::Closed => fmt::Display::fmt(&Error::Closed, f),
            WorkError::Work(error) => error.fmt(f),
        }
    }
}

impl<E: core::error::Error + 'static> core::error::Error for WorkError<E> {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            WorkError::Full | WorkError::Rejected | WorkError::Closed => None,
            WorkError::Work(error) => Some(error),
        }
    }
}

/// Why work that cannot fail got no response: the pool's reason.
pub(super) fn pool_error(error: WorkError<Infallible>) -> Error {
    match error {
        WorkError::Full => Error::Full,
        WorkError::Rejected => Error::Rejected,
        WorkError::Closed => Error::Closed,
        WorkError::Work(never) => match never {},
    }
}
