use rustix::net::SocketAddrUnix;

pub struct TempPath(pub String);

impl TempPath {
    #[must_use]
    pub fn new(name: &str) -> Self {
        let path = format!("/tmp/edar-{}-{name}", std::process::id());
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    /// # Errors
    ///
    /// Returns an error if the path doesn't fit into a Unix socket address.
    pub fn addr(&self) -> rustix::io::Result<SocketAddrUnix> {
        SocketAddrUnix::new(self.0.as_str())
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
