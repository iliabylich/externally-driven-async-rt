use super::AsyncRead;

/// Reads frames of exactly `N` bytes from an [`AsyncRead`].
///
/// A partially read frame is kept inside, so unlike [`AsyncReadExt::read_exact`](crate::io::AsyncReadExt::read_exact)
/// reading a frame can be cancelled and resumed.
#[must_use]
pub struct FrameReader<R, const N: usize> {
    inner: R,
    buf: [u8; N],
    filled: usize,
}

impl<R: AsyncRead, const N: usize> FrameReader<R, N> {
    /// Wraps a given reader.
    pub const fn new(inner: R) -> Self {
        Self {
            inner,
            buf: [0; N],
            filled: 0,
        }
    }

    /// Reads the next frame.
    ///
    /// Returns `None` if the stream is closed before the first byte of the frame.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    ///
    /// 1. reading fails
    /// 2. or if the stream is closed in the middle of the frame.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn read_frame(&mut self) -> Result<Option<[u8; N]>, FrameReaderError<R::Error>> {
        while self.filled < N {
            let Some(rest) = self.buf.get_mut(self.filled..) else {
                unreachable!("filled is below N");
            };
            let len = match self.inner.read(rest).await {
                Ok(0) if self.filled == 0 => return Ok(None),
                Ok(0) => return Err(FrameReaderError::UnexpectedEof),
                Ok(len) => len,
                Err(err) => return Err(FrameReaderError::Io(err)),
            };
            let Some(filled) = self.filled.checked_add(len).filter(|&filled| filled <= N) else {
                unreachable!("read() reported more read bytes than the buffer has");
            };
            self.filled = filled;
        }
        self.filled = 0;
        Ok(Some(self.buf))
    }
}

impl<R, const N: usize> FrameReader<R, N> {
    /// Returns a mutable reference to the wrapped reader.
    pub const fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }
}

/// An error returned from [`FrameReader::read_frame`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameReaderError<E> {
    /// Reading failed.
    Io(E),
    /// The stream was closed in the middle of the frame.
    UnexpectedEof,
}

impl<E: core::fmt::Display> core::fmt::Display for FrameReaderError<E> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "read failed: {err}"),
            Self::UnexpectedEof => f.write_str("stream closed in the middle of the frame"),
        }
    }
}

impl<E: core::error::Error> core::error::Error for FrameReaderError<E> {}
