use crate::BlobTooSmallError;
use core::mem::MaybeUninit;

pub(crate) struct Blob<'b>(&'b mut [MaybeUninit<u8>]);

impl<'b> Blob<'b> {
    pub(crate) const fn required_size<T>(n: usize) -> usize {
        size_of::<T>()
            .saturating_mul(n)
            .saturating_add(align_of::<T>().wrapping_sub(1))
    }

    pub(crate) const fn new(bytes: &'b mut [MaybeUninit<u8>]) -> Self {
        Self(bytes)
    }

    pub(crate) fn alloc<T: Default>(&mut self, n: usize) -> Result<&'b mut [T], BlobTooSmallError> {
        let slots = self.cut::<T>(n)?;
        for slot in slots.iter_mut() {
            slot.write(T::default());
        }
        // SAFETY: the loop above initialized every element.
        Ok(unsafe { slots.assume_init_mut() })
    }

    fn cut<T>(&mut self, n: usize) -> Result<&'b mut [MaybeUninit<T>], BlobTooSmallError> {
        let left = self.0.len();
        let padding = self.0.as_ptr().align_offset(align_of::<T>());
        let Some(len) = size_of::<T>().checked_mul(n) else {
            return Err(BlobTooSmallError::new(usize::MAX, left));
        };
        let needed = padding.saturating_add(len);
        if needed > left {
            return Err(BlobTooSmallError::new(needed, left));
        }
        let (bytes, rest) = core::mem::take(&mut self.0)[padding..].split_at_mut(len);
        self.0 = rest;
        // SAFETY: `bytes` starts `padding` bytes after an address aligned for `T`, holds exactly
        // `n * size_of::<T>()` bytes, is borrowed exclusively for `'b`, and `MaybeUninit<T>` has
        // no validity requirements.
        Ok(unsafe { core::slice::from_raw_parts_mut(bytes.as_mut_ptr().cast(), n) })
    }
}

#[cfg(test)]
mod tests {
    use super::Blob;
    use crate::BlobTooSmallError;
    use core::mem::MaybeUninit;

    #[repr(align(8))]
    struct Aligned([MaybeUninit<u8>; 64]);

    #[derive(Debug, PartialEq)]
    struct Seven(u64);

    impl Default for Seven {
        fn default() -> Self {
            Self(7)
        }
    }

    #[test]
    fn alloc_aligns_and_fills_with_defaults() {
        let mut bytes = Aligned([MaybeUninit::uninit(); 64]);
        let mut blob = Blob::new(&mut bytes.0[1..]);
        let values = blob.alloc::<Seven>(3).unwrap();
        assert!(values.as_ptr().is_aligned());
        assert_eq!(values, [Seven(7), Seven(7), Seven(7)]);
        assert_eq!(blob.alloc::<u8>(32).unwrap(), [0; 32]);
        assert_eq!(blob.alloc::<u8>(1), Err(BlobTooSmallError::new(1, 0)));
    }

    #[test]
    fn required_size_fits_any_start() {
        let size = Blob::required_size::<Seven>(3);
        let mut bytes = Aligned([MaybeUninit::uninit(); 64]);
        for start in 0..8 {
            let mut blob = Blob::new(&mut bytes.0[start..start + size]);
            assert!(blob.alloc::<Seven>(3).is_ok());
        }
    }

    #[test]
    fn alloc_rejects_too_small_blob_and_keeps_it() {
        let mut bytes = Aligned([MaybeUninit::uninit(); 64]);
        let mut blob = Blob::new(&mut bytes.0[1..24]);
        assert_eq!(blob.alloc::<Seven>(3), Err(BlobTooSmallError::new(31, 23)));
        assert_eq!(blob.alloc::<Seven>(2).unwrap(), [Seven(7), Seven(7)]);
    }
}
