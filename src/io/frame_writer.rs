use super::AsyncWrite;
use crate::errors::WriteError;

/// Writes frames of exactly `N` bytes to an [`AsyncWrite`].
///
/// A frame is accepted as a whole and a partially written frame is kept inside, so unlike
/// [`AsyncWriteExt::write_all`](crate::io::AsyncWriteExt::write_all) writing a frame can be
/// cancelled and resumed.
///
/// A frame that is not fully written yet is lost when this value is dropped, call
/// [`flush`](Self::flush) to avoid it.
#[must_use]
pub struct FrameWriter<W, const N: usize> {
    inner: W,
    buf: [u8; N],
    written: usize,
}

impl<W: AsyncWrite, const N: usize> FrameWriter<W, N> {
    /// Wraps a given writer.
    pub const fn new(inner: W) -> Self {
        Self {
            inner,
            buf: [0; N],
            written: N,
        }
    }

    /// Finishes writing the previous frame and accepts `frame` as the next one.
    ///
    /// `frame` is written by the next call to [`write_frame`](Self::write_frame) or
    /// [`flush`](Self::flush).
    ///
    /// # Errors
    ///
    /// Returns an error if writing fails or if the stream accepts zero bytes.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn write_frame(&mut self, frame: &[u8; N]) -> Result<(), WriteError<W::Error>> {
        self.flush().await?;
        self.buf = *frame;
        self.written = 0;
        Ok(())
    }

    /// Finishes writing the last accepted frame and flushes the wrapped writer.
    ///
    /// # Errors
    ///
    /// Returns an error if writing fails or if the stream accepts zero bytes.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn flush(&mut self) -> Result<(), WriteError<W::Error>> {
        while self.written < N {
            let Some(rest) = self.buf.get(self.written..) else {
                unreachable!("written is below N");
            };
            let len = match self.inner.write(rest).await {
                Ok(0) => return Err(WriteError::WriteZero),
                Ok(len) => len,
                Err(err) => return Err(WriteError::Io(err)),
            };
            let Some(written) = self
                .written
                .checked_add(len)
                .filter(|&written| written <= N)
            else {
                unreachable!("write() reported more written bytes than the buffer has");
            };
            self.written = written;
        }
        self.inner.flush().await.map_err(WriteError::Io)
    }
}
