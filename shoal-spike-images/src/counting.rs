//! A writer that counts what passes through it

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// A writer that counts the bytes written to the one it wraps
pub struct Counting<W: Write> {
    /// The writer the bytes go on to
    inner: W,
    /// How many bytes have been written
    count: Arc<AtomicU64>,
}

impl<W: Write> Counting<W> {
    /// Wrap a writer
    ///
    /// # Arguments
    ///
    /// * `inner` - The writer to pass the bytes to
    pub fn new(inner: W) -> (Self, Arc<AtomicU64>) {
        // the count is shared, since a terminal's backend owns its writer
        let count = Arc::new(AtomicU64::new(0));
        let writer = Counting {
            inner,
            count: count.clone(),
        };
        (writer, count)
    }
}

impl<W: Write> Write for Counting<W> {
    /// Write some bytes, counting those the wrapped writer took
    ///
    /// # Arguments
    ///
    /// * `buf` - The bytes to write
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // only what was taken counts
        let wrote = self.inner.write(buf)?;
        self.count.fetch_add(wrote as u64, Ordering::Relaxed);
        Ok(wrote)
    }

    /// Flush the wrapped writer
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}
