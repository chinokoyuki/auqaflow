use std::fmt;
use std::io::{self, Write};

use crate::types::{DEFAULT_MAX_FRAME_BYTES, MAX_FRAME_BYTES};

#[derive(Debug)]
pub enum FrameError {
    InvalidLength(u32),
    BufferLimitExceeded,
    Io(io::Error),
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLength(length) => write!(
                f,
                "invalid frame length {length} (must be 1..=MAX_FRAME_BYTES and within configured limit)"
            ),
            Self::BufferLimitExceeded => f.write_str("framing buffer limit exceeded"),
            Self::Io(error) => write!(f, "frame I/O error: {error}"),
        }
    }
}

impl std::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for FrameError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

fn check_length(length: usize, max_payload: usize) -> Result<(), FrameError> {
    if length == 0 || length > max_payload || length > MAX_FRAME_BYTES as usize {
        return Err(FrameError::InvalidLength(
            length.min(u32::MAX as usize) as u32
        ));
    }
    Ok(())
}

pub fn encode_frame(payload: &[u8], max_payload: u32) -> Result<Vec<u8>, FrameError> {
    check_length(payload.len(), max_payload.min(MAX_FRAME_BYTES) as usize)?;
    let length = u32::try_from(payload.len()).map_err(|_| FrameError::InvalidLength(u32::MAX))?;
    let mut frame = Vec::with_capacity(4 + payload.len());
    frame.extend_from_slice(&length.to_le_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

pub fn write_frame<W: Write>(writer: &mut W, payload: &[u8]) -> Result<(), FrameError> {
    let frame = encode_frame(payload, DEFAULT_MAX_FRAME_BYTES)?;
    writer.write_all(&frame)?;
    writer.flush()?;
    Ok(())
}

pub struct FrameDecoder {
    buffer: Vec<u8>,
    max_payload: usize,
    max_buffer: usize,
}

impl FrameDecoder {
    pub fn new(max_payload: u32) -> Self {
        let max_payload = (max_payload.min(MAX_FRAME_BYTES)) as usize;
        Self {
            buffer: Vec::new(),
            max_payload,
            max_buffer: 2 * (max_payload + 4),
        }
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffer.len()
    }

    pub fn has_partial_frame(&self) -> bool {
        !self.buffer.is_empty()
    }

    pub fn push(&mut self, chunk: &[u8]) -> Result<(), FrameError> {
        if self.buffer.len().saturating_add(chunk.len()) > self.max_buffer {
            return Err(FrameError::BufferLimitExceeded);
        }
        self.buffer.extend_from_slice(chunk);
        Ok(())
    }

    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        if self.buffer.len() < 4 {
            return Ok(None);
        }
        let header = [
            self.buffer[0],
            self.buffer[1],
            self.buffer[2],
            self.buffer[3],
        ];
        let length = u32::from_le_bytes(header) as usize;
        check_length(length, self.max_payload)?;
        if self.buffer.len() < 4 + length {
            return Ok(None);
        }
        let payload = self.buffer[4..4 + length].to_vec();
        self.buffer.drain(..4 + length);
        Ok(Some(payload))
    }
}
