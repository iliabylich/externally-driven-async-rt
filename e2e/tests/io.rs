use core::{
    cell::{Cell, RefCell},
    future::{Future, poll_fn, ready},
    pin::pin,
    task::{Context, Poll, Waker},
};

use externally_driven_async_rt::io::{
    AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, FrameReader, FrameReaderError, FrameWriter,
    FrameWriterError, ReadExactError, WriteAllError,
};
use rustix::io::Errno;

struct ScriptedReader {
    data: &'static [u8],
    max_per_call: usize,
    error: Option<Errno>,
    yielding: bool,
    calls: usize,
}

impl ScriptedReader {
    const fn new(data: &'static [u8], max_per_call: usize, error: Option<Errno>) -> Self {
        Self {
            data,
            max_per_call,
            error,
            yielding: false,
            calls: 0,
        }
    }

    const fn yielding(mut self) -> Self {
        self.yielding = true;
        self
    }

    fn read_now(&mut self, buf: &mut [u8]) -> rustix::io::Result<usize> {
        if let Some(errno) = self.error {
            return Err(errno);
        }
        let len = buf.len().min(self.max_per_call).min(self.data.len());
        buf[..len].copy_from_slice(&self.data[..len]);
        self.data = &self.data[len..];
        Ok(len)
    }
}

impl AsyncRead for ScriptedReader {
    type Error = Errno;

    fn read<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = rustix::io::Result<usize>> {
        self.calls += 1;
        let mut pending = self.yielding;
        poll_fn(move |cx| {
            if pending {
                pending = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(self.read_now(buf))
        })
    }
}

struct ScriptedWriter {
    max_per_call: usize,
    error: Option<Errno>,
    written: Vec<u8>,
    yielding: bool,
    calls: usize,
}

impl ScriptedWriter {
    const fn new(max_per_call: usize, error: Option<Errno>) -> Self {
        Self {
            max_per_call,
            error,
            written: Vec::new(),
            yielding: false,
            calls: 0,
        }
    }

    const fn yielding(mut self) -> Self {
        self.yielding = true;
        self
    }

    fn written(&self) -> &[u8] {
        &self.written
    }

    fn write_now(&mut self, buf: &[u8]) -> rustix::io::Result<usize> {
        if let Some(errno) = self.error {
            return Err(errno);
        }
        let len = buf.len().min(self.max_per_call);
        self.written.extend_from_slice(&buf[..len]);
        Ok(len)
    }
}

impl AsyncWrite for ScriptedWriter {
    type Error = Errno;

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = rustix::io::Result<usize>> {
        self.calls += 1;
        let mut pending = self.yielding;
        poll_fn(move |cx| {
            if pending {
                pending = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(self.write_now(buf))
        })
    }

    fn flush(&mut self) -> impl Future<Output = rustix::io::Result<()>> {
        ready(Ok(()))
    }
}

struct Chunks {
    chunks: &'static [&'static [u8]],
    end: Option<rustix::io::Result<usize>>,
}

impl AsyncRead for Chunks {
    type Error = Errno;

    fn read<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = rustix::io::Result<usize>> {
        poll_fn(move |_| {
            let Some((chunk, rest)) = self.chunks.split_first() else {
                return self.end.map_or(Poll::Pending, Poll::Ready);
            };
            let len = buf.len().min(chunk.len());
            buf[..len].copy_from_slice(&chunk[..len]);
            self.chunks = rest;
            Poll::Ready(Ok(len))
        })
    }
}

struct Sink {
    max_per_call: usize,
    room: Cell<usize>,
    error: Option<Errno>,
    written: RefCell<Vec<u8>>,
    flushed: Cell<usize>,
}

impl Sink {
    const fn new(max_per_call: usize, room: usize, error: Option<Errno>) -> Self {
        Self {
            max_per_call,
            room: Cell::new(room),
            error,
            written: RefCell::new(Vec::new()),
            flushed: Cell::new(0),
        }
    }

    fn written(&self) -> Vec<u8> {
        self.written.borrow().clone()
    }
}

impl AsyncWrite for &Sink {
    type Error = Errno;

    fn write<'a>(&'a mut self, buf: &'a [u8]) -> impl Future<Output = rustix::io::Result<usize>> {
        poll_fn(move |_| {
            if let Some(errno) = self.error {
                return Poll::Ready(Err(errno));
            }
            if self.room.get() == 0 {
                return Poll::Pending;
            }
            let len = buf.len().min(self.max_per_call).min(self.room.get());
            self.written.borrow_mut().extend_from_slice(&buf[..len]);
            self.room.set(self.room.get() - len);
            Poll::Ready(Ok(len))
        })
    }

    fn flush(&mut self) -> impl Future<Output = rustix::io::Result<()>> {
        self.flushed.set(self.written.borrow().len());
        ready(Ok(()))
    }
}

fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn read_exact(
    reader: &mut ScriptedReader,
    buf: &mut [u8],
) -> Poll<Result<(), ReadExactError<Errno>>> {
    poll_once(reader.read_exact(buf))
}

fn write_all(writer: &mut ScriptedWriter, buf: &[u8]) -> Poll<Result<(), WriteAllError<Errno>>> {
    poll_once(writer.write_all(buf))
}

#[test]
fn read_exact_retries_partial_reads() {
    let mut reader = ScriptedReader::new(b"hello world!", 3, None);
    let mut buf = [0; 11];
    assert_eq!(read_exact(&mut reader, &mut buf), Poll::Ready(Ok(())));
    assert_eq!(&buf, b"hello world");
    assert_eq!(reader.calls, 4);
    assert_eq!(reader.data, b"!");
}

#[test]
fn read_exact_into_nothing_never_reads() {
    let mut reader = ScriptedReader::new(b"hello", 3, None);
    assert_eq!(read_exact(&mut reader, &mut []), Poll::Ready(Ok(())));
    assert_eq!(reader.calls, 0);
}

#[test]
fn read_exact_fails_when_the_stream_ends_early() {
    let mut reader = ScriptedReader::new(b"hel", 2, None);
    let mut buf = [0; 5];
    assert_eq!(
        read_exact(&mut reader, &mut buf),
        Poll::Ready(Err(ReadExactError::UnexpectedEof))
    );
    assert_eq!(&buf[..3], b"hel");
    assert_eq!(reader.calls, 3);
}

#[test]
fn read_exact_returns_syscall_errors() {
    let mut reader = ScriptedReader::new(b"hello", 3, Some(Errno::CONNRESET));
    let mut buf = [0; 5];
    assert_eq!(
        read_exact(&mut reader, &mut buf),
        Poll::Ready(Err(ReadExactError::Io(Errno::CONNRESET)))
    );
    assert_eq!(reader.calls, 1);
}

#[test]
fn read_exact_resumes_after_a_pending_read() {
    let mut reader = ScriptedReader::new(b"hello world", 6, None).yielding();
    let mut buf = [0; 11];
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut read = pin!(reader.read_exact(&mut buf));
        assert_eq!(read.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(read.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(read.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert_eq!(&buf, b"hello world");
    assert_eq!(reader.calls, 2);
}

#[test]
fn write_all_retries_partial_writes() {
    let mut writer = ScriptedWriter::new(3, None);
    assert_eq!(write_all(&mut writer, b"hello world"), Poll::Ready(Ok(())));
    assert_eq!(writer.written(), b"hello world");
    assert_eq!(writer.calls, 4);
}

#[test]
fn write_all_of_nothing_never_writes() {
    let mut writer = ScriptedWriter::new(3, None);
    assert_eq!(write_all(&mut writer, b""), Poll::Ready(Ok(())));
    assert_eq!(writer.calls, 0);
}

#[test]
fn write_all_fails_when_zero_bytes_are_accepted() {
    let mut writer = ScriptedWriter::new(0, None);
    assert_eq!(
        write_all(&mut writer, b"hello"),
        Poll::Ready(Err(WriteAllError::WriteZero))
    );
    assert_eq!(writer.calls, 1);
}

#[test]
fn write_all_returns_syscall_errors() {
    let mut writer = ScriptedWriter::new(3, Some(Errno::PIPE));
    assert_eq!(
        write_all(&mut writer, b"hello"),
        Poll::Ready(Err(WriteAllError::Io(Errno::PIPE)))
    );
    assert_eq!(writer.calls, 1);
}

#[test]
fn write_all_resumes_after_a_pending_write() {
    let mut writer = ScriptedWriter::new(6, None).yielding();
    let mut cx = Context::from_waker(Waker::noop());
    {
        let mut write = pin!(writer.write_all(b"hello world"));
        assert_eq!(write.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(write.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(write.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
    }
    assert_eq!(writer.written(), b"hello world");
    assert_eq!(writer.calls, 2);
}

#[test]
fn frame_reader_reads_consecutive_frames_from_partial_reads() {
    let mut reader = FrameReader::<_, 5>::new(Chunks {
        chunks: &[b"hel", b"lo", b"wor", b"ld"],
        end: None,
    });

    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Ok(Some(*b"hello")))
    );
    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Ok(Some(*b"world")))
    );
}

#[test]
fn frame_reader_resumes_a_cancelled_read() {
    let mut reader = FrameReader::<_, 5>::new(Chunks {
        chunks: &[b"he", b"l"],
        end: None,
    });

    assert_eq!(poll_once(reader.read_frame()), Poll::Pending);

    reader.get_mut().chunks = &[b"lo"];
    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Ok(Some(*b"hello")))
    );
}

#[test]
fn frame_reader_returns_none_when_the_stream_ends_between_frames() {
    let mut reader = FrameReader::<_, 5>::new(Chunks {
        chunks: &[b"hello"],
        end: Some(Ok(0)),
    });

    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Ok(Some(*b"hello")))
    );
    assert_eq!(poll_once(reader.read_frame()), Poll::Ready(Ok(None)));
}

#[test]
fn frame_reader_fails_when_the_stream_ends_in_the_middle_of_a_frame() {
    let mut reader = FrameReader::<_, 5>::new(Chunks {
        chunks: &[b"hel"],
        end: Some(Ok(0)),
    });

    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Err(FrameReaderError::UnexpectedEof))
    );
}

#[test]
fn frame_reader_returns_syscall_errors() {
    let mut reader = FrameReader::<_, 5>::new(Chunks {
        chunks: &[],
        end: Some(Err(Errno::CONNRESET)),
    });

    assert_eq!(
        poll_once(reader.read_frame()),
        Poll::Ready(Err(FrameReaderError::Io(Errno::CONNRESET)))
    );
}

#[test]
fn frame_writer_writes_frames_on_the_next_write_and_flush() {
    let sink = Sink::new(2, 16, None);
    let mut writer = FrameWriter::<_, 5>::new(&sink);

    assert_eq!(poll_once(writer.write_frame(b"hello")), Poll::Ready(Ok(())));
    assert_eq!(sink.written(), b"");
    assert_eq!(poll_once(writer.write_frame(b"world")), Poll::Ready(Ok(())));
    assert_eq!(sink.written(), b"hello");
    assert_eq!(sink.flushed.get(), 5);
    assert_eq!(poll_once(writer.flush()), Poll::Ready(Ok(())));
    assert_eq!(sink.written(), b"helloworld");
    assert_eq!(sink.flushed.get(), 10);
}

#[test]
fn frame_writer_resumes_a_cancelled_write() {
    let sink = Sink::new(2, 3, None);
    let mut writer = FrameWriter::<_, 5>::new(&sink);

    assert_eq!(poll_once(writer.write_frame(b"hello")), Poll::Ready(Ok(())));
    assert_eq!(poll_once(writer.write_frame(b"world")), Poll::Pending);
    assert_eq!(sink.written(), b"hel");

    sink.room.set(16);
    assert_eq!(poll_once(writer.flush()), Poll::Ready(Ok(())));
    assert_eq!(sink.written(), b"hello");
    assert_eq!(poll_once(writer.write_frame(b"world")), Poll::Ready(Ok(())));
    assert_eq!(poll_once(writer.flush()), Poll::Ready(Ok(())));
    assert_eq!(sink.written(), b"helloworld");
}

#[test]
fn frame_writer_fails_when_zero_bytes_are_accepted() {
    let sink = Sink::new(0, 16, None);
    let mut writer = FrameWriter::<_, 5>::new(&sink);

    assert_eq!(poll_once(writer.write_frame(b"hello")), Poll::Ready(Ok(())));
    assert_eq!(
        poll_once(writer.flush()),
        Poll::Ready(Err(FrameWriterError::WriteZero))
    );
}

#[test]
fn frame_writer_returns_syscall_errors() {
    let sink = Sink::new(2, 16, Some(Errno::PIPE));
    let mut writer = FrameWriter::<_, 5>::new(&sink);

    assert_eq!(poll_once(writer.write_frame(b"hello")), Poll::Ready(Ok(())));
    assert_eq!(
        poll_once(writer.flush()),
        Poll::Ready(Err(FrameWriterError::Io(Errno::PIPE)))
    );
}
