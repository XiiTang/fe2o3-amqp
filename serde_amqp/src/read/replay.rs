//! A reader that replays the shared constructor of an array element

use std::io;

use crate::error::Error;

use super::{private, read_described_bytes, read_primitive_bytes_or_else, Read};

/// All elements of an array share the constructor written once before the
/// first element. Before each element, the deserializer stores that
/// constructor here, and reads return its bytes followed by the element's own
/// bytes from the inner reader. The element and any value nested in it are
/// then decoded like any other value, and a nested value reads its own
/// constructor from the wire.
#[derive(Debug)]
pub(crate) struct ConstructorReplay<R> {
    inner: R,
    constructor: Vec<u8>,
    offset: usize,
    /// Holds a peek that spans the rest of the constructor and the inner reader
    peeked: Vec<u8>,
}

impl<R> ConstructorReplay<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self {
            inner,
            constructor: Vec::new(),
            offset: 0,
            peeked: Vec::new(),
        }
    }

    /// Read `constructor` before the next bytes of the inner reader
    pub(crate) fn replay(&mut self, constructor: &[u8]) {
        self.constructor.clear();
        self.constructor.extend_from_slice(constructor);
        self.offset = 0;
    }

    /// Bytes of the replayed constructor that have not been read yet
    fn pending(&self) -> &[u8] {
        &self.constructor[self.offset..]
    }
}

impl<R> private::Sealed for ConstructorReplay<R> {}

impl<'de, R: Read<'de>> Read<'de> for ConstructorReplay<R> {
    fn peek(&mut self) -> Option<u8> {
        match self.pending().first() {
            Some(b) => Some(*b),
            None => self.inner.peek(),
        }
    }

    /// Only bytes of the inner reader count. The replayed constructor is not
    /// on the wire again.
    fn bytes_consumed(&self) -> usize {
        self.inner.bytes_consumed()
    }

    fn next(&mut self) -> Result<Option<u8>, io::Error> {
        match self.pending().first() {
            Some(b) => {
                let b = *b;
                self.offset += 1;
                Ok(Some(b))
            }
            None => self.inner.next(),
        }
    }

    fn peek_bytes(&mut self, n: usize) -> Result<Option<&[u8]>, io::Error> {
        let pending = self.constructor.len() - self.offset;
        if pending == 0 {
            return self.inner.peek_bytes(n);
        }
        if n <= pending {
            return Ok(Some(&self.constructor[self.offset..self.offset + n]));
        }
        let rest = match self.inner.peek_bytes(n - pending)? {
            Some(rest) => rest,
            None => return Ok(None),
        };
        self.peeked.clear();
        self.peeked
            .extend_from_slice(&self.constructor[self.offset..]);
        self.peeked.extend_from_slice(rest);
        Ok(Some(&self.peeked))
    }

    fn read_bytes(&mut self, n: usize) -> Result<Vec<u8>, io::Error> {
        let pending = n.min(self.constructor.len() - self.offset);
        if pending == 0 {
            return self.inner.read_bytes(n);
        }
        let mut buf = self.constructor[self.offset..self.offset + pending].to_vec();
        self.offset += pending;
        buf.extend(self.inner.read_bytes(n - pending)?);
        Ok(buf)
    }

    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), io::Error> {
        let n = buf.len().min(self.constructor.len() - self.offset);
        buf[..n].copy_from_slice(&self.constructor[self.offset..self.offset + n]);
        self.offset += n;
        self.inner.read_exact(&mut buf[n..])
    }

    fn forward_read_bytes_with_hint<V>(&mut self, len: usize, visitor: V) -> Result<V::Value, Error>
    where
        V: serde::de::Visitor<'de>,
    {
        match self.pending().is_empty() {
            true => self.inner.forward_read_bytes_with_hint(len, visitor),
            false => visitor.visit_byte_buf(self.read_bytes(len)?),
        }
    }

    fn forward_read_byte_buf<V>(&mut self, visitor: V) -> Result<V::Value, Error>
    where
        V: serde::de::Visitor<'de>,
    {
        match self.pending().is_empty() {
            true => self.inner.forward_read_byte_buf(visitor),
            false => {
                let buf = read_primitive_bytes_or_else(self, read_described_bytes)?;
                visitor.visit_byte_buf(buf)
            }
        }
    }

    fn forward_read_str<V>(&mut self, len: usize, visitor: V) -> Result<V::Value, Error>
    where
        V: serde::de::Visitor<'de>,
    {
        match self.pending().is_empty() {
            true => self.inner.forward_read_str(len, visitor),
            false => {
                let buf = self.read_bytes(len)?;
                visitor.visit_string(String::from_utf8(buf).map_err(|e| e.utf8_error())?)
            }
        }
    }
}
