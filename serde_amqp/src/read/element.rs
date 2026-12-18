//! Present an array constructor followed by the ordinary payload stream.
//! Only the underlying reader advances the enclosing compound's wire position.
use super::{private, read_described_bytes, read_primitive_bytes_or_else, Read};
use crate::Error;
use std::{io, sync::Arc};

#[derive(Debug)]
pub(crate) struct ElementReader<R> {
    inner: R,
    prefix: Arc<[u8]>,
    offset: usize,
}
impl<R> ElementReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            prefix: Arc::default(),
            offset: 0,
        }
    }
    pub fn replay(&mut self, prefix: Arc<[u8]>) {
        self.prefix = prefix;
        self.offset = 0;
    }
    pub fn pending(&self) -> bool {
        self.offset < self.prefix.len()
    }
}
impl<R> private::Sealed for ElementReader<R> {}
impl<'de, R: Read<'de>> Read<'de> for ElementReader<R> {
    fn bytes_consumed(&self) -> usize {
        self.inner.bytes_consumed()
    }
    fn peek(&mut self) -> Option<u8> {
        self.prefix
            .get(self.offset)
            .copied()
            .or_else(|| self.inner.peek())
    }
    fn peek_bytes(&mut self, n: usize) -> io::Result<Option<&[u8]>> {
        // Descriptor lookahead is wholly within the constructor.
        if self.pending() {
            Ok(self.prefix[self.offset..].get(..n))
        } else {
            self.inner.peek_bytes(n)
        }
    }
    fn next(&mut self) -> io::Result<Option<u8>> {
        if let Some(b) = self.prefix.get(self.offset) {
            self.offset += 1;
            Ok(Some(*b))
        } else {
            self.inner.next()
        }
    }
    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        let n = buf.len().min(self.prefix.len() - self.offset);
        buf[..n].copy_from_slice(&self.prefix[self.offset..self.offset + n]);
        self.offset += n;
        if n < buf.len() {
            self.inner.read_exact(&mut buf[n..])?;
        }
        Ok(())
    }
    fn read_bytes(&mut self, n: usize) -> io::Result<Vec<u8>> {
        if !self.pending() {
            return self.inner.read_bytes(n);
        }
        let len = n.min(self.prefix.len() - self.offset);
        let mut bytes = self.prefix[self.offset..self.offset + len].to_vec();
        self.offset += len;
        if len < n {
            bytes.extend(self.inner.read_bytes(n - len)?);
        }
        Ok(bytes)
    }
    fn forward_read_bytes_with_hint<V: serde::de::Visitor<'de>>(
        &mut self,
        len: usize,
        v: V,
    ) -> Result<V::Value, Error> {
        if self.pending() {
            v.visit_byte_buf(self.read_bytes(len)?)
        } else {
            self.inner.forward_read_bytes_with_hint(len, v)
        }
    }
    fn forward_read_byte_buf<V: serde::de::Visitor<'de>>(
        &mut self,
        v: V,
    ) -> Result<V::Value, Error> {
        if self.pending() {
            v.visit_byte_buf(read_primitive_bytes_or_else(self, read_described_bytes)?)
        } else {
            self.inner.forward_read_byte_buf(v)
        }
    }
    fn forward_read_str<V: serde::de::Visitor<'de>>(
        &mut self,
        len: usize,
        v: V,
    ) -> Result<V::Value, Error> {
        if self.pending() {
            v.visit_str(std::str::from_utf8(&self.read_bytes(len)?)?)
        } else {
            self.inner.forward_read_str(len, v)
        }
    }
}
