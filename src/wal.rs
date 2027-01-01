use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use crate::{Direction, JournalEntry, LedgerError, LedgerLine, PayoutIntent};

const FRAME_MAGIC: [u8; 4] = *b"MLG1";
const HEADER_LEN: usize = 8; // 4-byte magic + 4-byte payload length
const TRAILER_LEN: usize = 4; // 4-byte IEEE 802.3 CRC32
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

const TAG_CREATE_ACCOUNT: u8 = 1;
const TAG_POST_ENTRY: u8 = 2;
const TAG_OUTBOX_LEASE: u8 = 3;
const TAG_OUTBOX_ACK: u8 = 4;
const TAG_OUTBOX_FAIL: u8 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WalRecord {
    CreateAccount {
        id: String,
        currency: String,
        allow_overdraft: bool,
    },
    PostEntry {
        entry: JournalEntry,
        outbox: Option<(u64, PayoutIntent)>,
    },
    OutboxLease {
        event_ids: Vec<u64>,
        owner: String,
        expires_at_ms: u64,
    },
    OutboxAck {
        event_id: u64,
    },
    OutboxFail {
        event_id: u64,
        dead_letter: bool,
    },
}

pub(crate) struct Wal {
    file: File,
    offset: u64,
}

impl Wal {
    /// Opens or creates the WAL file, replays all CRC-verified frames, and truncates any torn tail.
    pub(crate) fn open(path: impl AsRef<Path>) -> Result<(Self, Vec<WalRecord>), LedgerError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_err)?;

        let file_len = file.metadata().map_err(io_err)?.len();
        let mut records = Vec::new();
        let mut valid_offset: u64 = 0;

        file.seek(SeekFrom::Start(0)).map_err(io_err)?;

        while valid_offset < file_len {
            let remaining = file_len - valid_offset;
            if remaining < (HEADER_LEN + TRAILER_LEN) as u64 {
                break;
            }

            let mut header = [0u8; HEADER_LEN];
            file.read_exact(&mut header).map_err(io_err)?;
            if header[0..4] != FRAME_MAGIC {
                break;
            }

            let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
            if payload_len > MAX_FRAME_BYTES {
                break;
            }

            let frame_len = (HEADER_LEN + payload_len + TRAILER_LEN) as u64;
            if frame_len > remaining {
                break;
            }

            let mut payload = vec![0u8; payload_len];
            file.read_exact(&mut payload).map_err(io_err)?;

            let mut crc_buf = [0u8; TRAILER_LEN];
            file.read_exact(&mut crc_buf).map_err(io_err)?;
            let stored_crc = u32::from_le_bytes(crc_buf);

            if crc32_chunks(&[&header, &payload]) != stored_crc {
                break;
            }

            records.push(WalRecord::decode(&payload)?);
            valid_offset += frame_len;
        }

        if valid_offset < file_len {
            file.set_len(valid_offset).map_err(io_err)?;
            file.sync_data().map_err(io_err)?;
        }
        file.seek(SeekFrom::Start(valid_offset)).map_err(io_err)?;

        Ok((
            Self {
                file,
                offset: valid_offset,
            },
            records,
        ))
    }

    pub(crate) fn append(&mut self, record: &WalRecord) -> Result<(), LedgerError> {
        let mut payload = Vec::new();
        record.encode(&mut payload);
        if payload.len() > MAX_FRAME_BYTES {
            return Err(LedgerError::WalCorrupt("record exceeds max frame size".into()));
        }

        let mut frame = Vec::with_capacity(HEADER_LEN + payload.len() + TRAILER_LEN);
        frame.extend_from_slice(&FRAME_MAGIC);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&payload);
        let crc = crc32_chunks(&[&frame]);
        frame.extend_from_slice(&crc.to_le_bytes());

        if let Err(err) = self.file.write_all(&frame).and_then(|()| self.file.sync_data()) {
            let _ = self.file.set_len(self.offset);
            let _ = self.file.seek(SeekFrom::Start(self.offset));
            return Err(io_err(err));
        }

        self.offset += frame.len() as u64;
        Ok(())
    }
}

/// IEEE 802.3 CRC32 (reflected polynomial 0xEDB88320).
pub fn crc32(data: &[u8]) -> u32 {
    crc32_chunks(&[data])
}

fn crc32_chunks(chunks: &[&[u8]]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for chunk in chunks {
        for &byte in *chunk {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
    }
    !crc
}

impl WalRecord {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::CreateAccount {
                id,
                currency,
                allow_overdraft,
            } => {
                out.push(TAG_CREATE_ACCOUNT);
                write_str(out, id);
                write_str(out, currency);
                out.push(u8::from(*allow_overdraft));
            }
            Self::PostEntry { entry, outbox } => {
                out.push(TAG_POST_ENTRY);
                out.extend_from_slice(&entry.id.to_le_bytes());
                write_str(out, &entry.idempotency_key);
                write_str(out, &entry.currency);
                write_str(out, &entry.description);
                out.extend_from_slice(&(entry.lines.len() as u32).to_le_bytes());
                for line in &entry.lines {
                    write_str(out, &line.account_id);
                    out.push(match line.direction {
                        Direction::Debit => 0,
                        Direction::Credit => 1,
                    });
                    out.extend_from_slice(&line.amount_minor.to_le_bytes());
                }
                match outbox {
                    None => out.push(0),
                    Some((oid, payout)) => {
                        out.push(1);
                        out.extend_from_slice(&oid.to_le_bytes());
                        write_str(out, &payout.destination);
                        out.extend_from_slice(&payout.amount_minor.to_le_bytes());
                        write_str(out, &payout.currency);
                    }
                }
            }
            Self::OutboxLease {
                event_ids,
                owner,
                expires_at_ms,
            } => {
                out.push(TAG_OUTBOX_LEASE);
                out.extend_from_slice(&(event_ids.len() as u32).to_le_bytes());
                for id in event_ids {
                    out.extend_from_slice(&id.to_le_bytes());
                }
                write_str(out, owner);
                out.extend_from_slice(&expires_at_ms.to_le_bytes());
            }
            Self::OutboxAck { event_id } => {
                out.push(TAG_OUTBOX_ACK);
                out.extend_from_slice(&event_id.to_le_bytes());
            }
            Self::OutboxFail {
                event_id,
                dead_letter,
            } => {
                out.push(TAG_OUTBOX_FAIL);
                out.extend_from_slice(&event_id.to_le_bytes());
                out.push(u8::from(*dead_letter));
            }
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self, LedgerError> {
        let mut r = Reader::new(bytes);
        let tag = r.read_u8()?;
        let rec = match tag {
            TAG_CREATE_ACCOUNT => Self::CreateAccount {
                id: r.read_str()?,
                currency: r.read_str()?,
                allow_overdraft: r.read_bool()?,
            },
            TAG_POST_ENTRY => {
                let id = r.read_u64()?;
                let idempotency_key = r.read_str()?;
                let currency = r.read_str()?;
                let description = r.read_str()?;
                let line_count = r.read_u32()? as usize;
                let mut lines = Vec::with_capacity(line_count.min(1024));
                for _ in 0..line_count {
                    let account_id = r.read_str()?;
                    let direction = match r.read_u8()? {
                        0 => Direction::Debit,
                        1 => Direction::Credit,
                        other => {
                            return Err(LedgerError::WalCorrupt(format!(
                                "invalid direction tag {other}"
                            )));
                        }
                    };
                    let amount_minor = r.read_i64()?;
                    lines.push(LedgerLine {
                        account_id,
                        direction,
                        amount_minor,
                    });
                }
                let outbox = match r.read_u8()? {
                    0 => None,
                    1 => {
                        let oid = r.read_u64()?;
                        let destination = r.read_str()?;
                        let amount_minor = r.read_i64()?;
                        let currency = r.read_str()?;
                        Some((
                            oid,
                            PayoutIntent {
                                destination,
                                amount_minor,
                                currency,
                            },
                        ))
                    }
                    other => {
                        return Err(LedgerError::WalCorrupt(format!(
                            "invalid outbox flag {other}"
                        )));
                    }
                };
                Self::PostEntry {
                    entry: JournalEntry {
                        id,
                        idempotency_key,
                        currency,
                        description,
                        lines,
                    },
                    outbox,
                }
            }
            TAG_OUTBOX_LEASE => {
                let count = r.read_u32()? as usize;
                let mut event_ids = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    event_ids.push(r.read_u64()?);
                }
                let owner = r.read_str()?;
                let expires_at_ms = r.read_u64()?;
                Self::OutboxLease {
                    event_ids,
                    owner,
                    expires_at_ms,
                }
            }
            TAG_OUTBOX_ACK => Self::OutboxAck {
                event_id: r.read_u64()?,
            },
            TAG_OUTBOX_FAIL => Self::OutboxFail {
                event_id: r.read_u64()?,
                dead_letter: r.read_bool()?,
            },
            other => {
                return Err(LedgerError::WalCorrupt(format!(
                    "unknown WAL record tag {other}"
                )));
            }
        };
        if !r.is_empty() {
            return Err(LedgerError::WalCorrupt("trailing bytes in WAL record".into()));
        }
        Ok(rec)
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], LedgerError> {
        if self.buf.len() < n {
            return Err(LedgerError::WalCorrupt("unexpected EOF in WAL record".into()));
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    fn read_u8(&mut self) -> Result<u8, LedgerError> {
        Ok(self.take(1)?[0])
    }

    fn read_bool(&mut self) -> Result<bool, LedgerError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(LedgerError::WalCorrupt(format!("invalid bool {other}"))),
        }
    }

    fn read_u32(&mut self) -> Result<u32, LedgerError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64, LedgerError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_i64(&mut self) -> Result<i64, LedgerError> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn read_str(&mut self) -> Result<String, LedgerError> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map(ToOwned::to_owned)
            .map_err(|e| LedgerError::WalCorrupt(format!("invalid utf-8: {e}")))
    }
}

fn io_err(err: io::Error) -> LedgerError {
    LedgerError::Io(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_ieee_802_3_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0x0000_0000);
    }
}
