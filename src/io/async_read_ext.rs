use core::future::Future;

use super::AsyncRead;

/// Helper methods on top of [`AsyncRead`], implemented for every [`AsyncRead`].
pub trait AsyncReadExt: AsyncRead {
    /// Fills the whole given buffer, calling [`AsyncRead::read`] until it's done.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. reading fails
    /// 2. or if the stream is closed before the buffer is filled.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe: an unknown number of bytes may already be read into `buf`.
    fn read_exact<'a>(
        &'a mut self,
        mut buf: &'a mut [u8],
    ) -> impl Future<Output = Result<(), ReadExactError<Self::Error>>> {
        async move {
            while !buf.is_empty() {
                let len = match self.read(buf).await {
                    Ok(0) => return Err(ReadExactError::UnexpectedEof),
                    Ok(len) => len,
                    Err(err) => return Err(ReadExactError::Io(err)),
                };
                let Some(rest) = core::mem::take(&mut buf).get_mut(len..) else {
                    unreachable!("read() reported more read bytes than the buffer has");
                };
                buf = rest;
            }
            Ok(())
        }
    }
}

impl<T: AsyncRead + ?Sized> AsyncReadExt for T {}

/// An error returned from [`AsyncReadExt::read_exact`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadExactError<E> {
    /// Reading failed.
    Io(E),
    /// The stream was closed before the buffer was filled.
    UnexpectedEof,
}

impl<E: core::fmt::Display> core::fmt::Display for ReadExactError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "read failed: {err}"),
            Self::UnexpectedEof => f.write_str("stream closed before the buffer was filled"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for ReadExactError<E> {}
