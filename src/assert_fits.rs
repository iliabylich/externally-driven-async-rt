use core::marker::PhantomData;

struct ConstBuffer<T, const SIZE: usize> {
    buf: [u8; 128],
    len: usize,
    _marker: PhantomData<T>,
}

impl<T, const SIZE: usize> ConstBuffer<T, SIZE> {
    const fn new(what: &str) -> Self {
        let mut this = Self {
            buf: [0; _],
            len: 0,
            _marker: PhantomData,
        };
        this.append_bytes(what.as_bytes());

        this
    }

    const fn append_bytes(&mut self, mut bytes: &[u8]) {
        while let [byte, rest @ ..] = bytes {
            self.buf[self.len] = *byte;
            self.len = self.len.wrapping_add(1);
            bytes = rest;
        }
    }

    const fn append_usize(&mut self, mut n: usize) {
        let mut digits = [0; 20];
        let mut start = digits.len();
        loop {
            start = start.wrapping_sub(1);
            digits[start] = b"0123456789"[n % 10];
            n /= 10;
            if n == 0 {
                break;
            }
        }
        let (_, digits) = digits.split_at(start);
        self.append_bytes(digits);
    }

    const fn write(&mut self) {
        self.append_bytes(b" of ");
        self.append_usize(size_of::<T>());
        self.append_bytes(b" bytes doesn't fit ");
        self.append_usize(SIZE);
        self.append_bytes(b" bytes");
    }

    const fn as_str(&self) -> &str {
        let (message, _) = self.buf.split_at(self.len);
        let Ok(message) = core::str::from_utf8(message) else {
            unreachable!()
        };
        message
    }
}

pub(crate) const fn assert_fits<T, const SIZE: usize>(what: &str) {
    let mut buf = ConstBuffer::<T, SIZE>::new(what);
    buf.write();
    assert!(size_of::<T>() <= SIZE, "{}", buf.as_str());
}
