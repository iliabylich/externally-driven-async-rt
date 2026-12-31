use core::ops::Deref;

/// A family of shared pointers (like `Rc` or `Arc`), chosen by the user of the crate.
///
/// Implemented for a marker type and passed to
/// [`TcpStream::into_split`](super::TcpStream::into_split) or
/// [`UnixStream::into_split`](super::UnixStream::into_split).
///
/// ```
/// use std::rc::Rc;
///
/// use externally_driven_async_rt::net::Shared;
///
/// struct RcShared;
///
/// impl Shared for RcShared {
///     type Ptr<T> = Rc<T>;
///
///     fn new<T>(value: T) -> Rc<T> {
///         Rc::new(value)
///     }
/// }
/// ```
pub trait Shared {
    /// The pointer, all its clones must point to the same value.
    type Ptr<T>: Deref<Target = T> + Clone;

    /// Moves a given value behind a pointer.
    fn new<T>(value: T) -> Self::Ptr<T>;
}
