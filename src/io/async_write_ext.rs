use core::future::Future;

use super::AsyncWrite;
use crate::errors::WriteError;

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
    ) -> impl Future<Output = Result<(), WriteError<Self::Error>>> {
        async move {
            while !buf.is_empty() {
                let len = match self.write(buf).await {
                    Ok(0) => return Err(WriteError::WriteZero),
                    Ok(len) => len,
                    Err(err) => return Err(WriteError::Io(err)),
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
