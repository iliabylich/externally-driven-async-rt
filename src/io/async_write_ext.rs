use core::future::Future;

use super::AsyncWrite;

/// Helper methods on top of [`AsyncWrite`], implemented for every [`AsyncWrite`].
pub trait AsyncWriteExt: AsyncWrite {
    /// Writes the whole given buffer, calling [`AsyncWrite::write`] until it's done.
    ///
    /// # Errors
    ///
    /// Returns an error if writing fails or if the stream accepts zero bytes.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe: an unknown number of bytes from `buf` may already be written.
    fn write_all<'a>(
        &'a mut self,
        mut buf: &'a [u8],
    ) -> impl Future<Output = Result<(), WriteAllError<Self::Error>>> {
        async move {
            while !buf.is_empty() {
                let len = match self.write(buf).await {
                    Ok(0) => return Err(WriteAllError::WriteZero),
                    Ok(len) => len,
                    Err(err) => return Err(WriteAllError::Io(err)),
                };
                let Some(rest) = buf.get(len..) else {
                    unreachable!("write() reported {len} written bytes out of {}", buf.len());
                };
                buf = rest;
            }
            Ok(())
        }
    }
}

impl<T: AsyncWrite + ?Sized> AsyncWriteExt for T {}

/// An error returned from [`AsyncWriteExt::write_all`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteAllError<E> {
    /// Writing failed.
    Io(E),
    /// The stream accepted zero bytes.
    WriteZero,
}

impl<E: core::fmt::Display> core::fmt::Display for WriteAllError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "write failed: {err}"),
            Self::WriteZero => f.write_str("stream accepted zero bytes"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for WriteAllError<E> {}
