use std::borrow::Cow;

#[cfg(test)]
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

use crate::config::{
    DEFAULT_MAX_RESP_ARGS, DEFAULT_MAX_RESP_BULK_LEN, DEFAULT_MAX_RESP_CMD_BYTES,
    DEFAULT_MAX_RESP_INLINE_LEN,
};

#[derive(Clone, Copy, Debug)]
pub struct RespLimits {
    pub max_array_len: usize,
    pub max_bulk_len: usize,
    pub max_inline_len: usize,
    pub max_cmd_bytes: usize,
}

impl Default for RespLimits {
    fn default() -> Self {
        Self {
            max_array_len: DEFAULT_MAX_RESP_ARGS,
            max_bulk_len: DEFAULT_MAX_RESP_BULK_LEN,
            max_inline_len: DEFAULT_MAX_RESP_INLINE_LEN,
            max_cmd_bytes: DEFAULT_MAX_RESP_CMD_BYTES,
        }
    }
}

const MAX_RETAINED_SLOT_CAP: usize = 64 * 1024;
const MAX_RETAINED_SLOTS: usize = 64;

pub struct ArgBuf {
    slots: Vec<Vec<u8>>,
    len: usize,
}

impl ArgBuf {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            slots: Vec::with_capacity(cap),
            len: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        for slot in &mut self.slots[..self.len] {
            if slot.capacity() > MAX_RETAINED_SLOT_CAP {
                *slot = Vec::new();
            } else {
                slot.clear();
            }
        }
        if self.slots.len() > MAX_RETAINED_SLOTS {
            self.slots.truncate(MAX_RETAINED_SLOTS);
        }
        self.len = 0;
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[Vec<u8>] {
        &self.slots[..self.len]
    }

    fn set_slot(&mut self, idx: usize, data: &[u8]) {
        if idx < self.slots.len() {
            self.slots[idx].clear();
            self.slots[idx].extend_from_slice(data);
        } else {
            self.slots.push(data.to_vec());
        }
        if idx >= self.len {
            self.len = idx + 1;
        }
    }

    fn set_len(&mut self, len: usize) {
        self.len = len;
    }
}

fn invalid_data(msg: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg)
}

#[cfg(test)]
fn parse_i64(bytes: &[u8], err_msg: &'static str) -> std::io::Result<i64> {
    let s = std::str::from_utf8(bytes).map_err(|_| invalid_data(err_msg))?;
    s.parse::<i64>().map_err(|_| invalid_data(err_msg))
}

#[cfg(test)]
fn parse_bulk_len(hdr: &[u8]) -> std::io::Result<i64> {
    let body = hdr
        .strip_prefix(b"$")
        .ok_or_else(|| invalid_data("expected $"))?;
    parse_i64(body, "bad len")
}

#[cfg(test)]
async fn read_resp_line<'a, R: AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &'a mut Vec<u8>,
    max_line_len: usize,
) -> std::io::Result<Option<&'a [u8]>> {
    buf.clear();
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF",
            ));
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            if buf.len().saturating_add(take) > max_line_len.saturating_add(2) {
                return Err(invalid_data("line too long"));
            }
            buf.extend_from_slice(&chunk[..take]);
            reader.consume(take);
            break;
        }
        if buf.len().saturating_add(chunk.len()) > max_line_len.saturating_add(2) {
            return Err(invalid_data("line too long"));
        }
        let take = chunk.len();
        buf.extend_from_slice(chunk);
        reader.consume(take);
    }
    if buf.ends_with(b"\n") {
        buf.pop();
        if buf.ends_with(b"\r") {
            buf.pop();
        }
    }
    if buf.len() > max_line_len {
        return Err(invalid_data("line too long"));
    }
    Ok(Some(buf.as_slice()))
}

/// Parse one RESP command into `out`, reusing existing `Vec<u8>` slot capacity.
///
/// Returns `true` if a command was parsed, `false` on clean EOF.
/// `out` is cleared and refilled on every call; inner `Vec<u8>` allocations are
/// reused across calls (the same `out` should be passed on every iteration of
/// the connection loop).
#[cfg(test)]
pub(crate) async fn parse_resp_with_limits<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limits: RespLimits,
    out: &mut Vec<Vec<u8>>,
) -> std::io::Result<bool> {
    let mut line = Vec::new();
    let Some(trimmed) = read_resp_line(reader, &mut line, limits.max_inline_len).await? else {
        out.clear();
        return Ok(false);
    };
    out.clear();
    if trimmed.is_empty() {
        return Ok(true);
    }

    let first = trimmed.first().copied().unwrap_or(0);
    let rest = &trimmed[1..];

    match first {
        b'*' => {
            let count = parse_i64(rest, "bad count")?;
            if count < 0 {
                return Ok(true);
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len {
                return Err(invalid_data("too many bulk strings"));
            }
            read_bulk_strings_into(reader, count, limits, out).await?;
            Ok(true)
        }
        b'_' => Ok(true),
        b'#' => {
            let val = if rest == b"t" { b"1" as &[u8] } else { b"0" };
            reuse_slot(out, 0, val);
            Ok(true)
        }
        b',' => {
            reuse_slot(out, 0, rest);
            Ok(true)
        }
        b'(' => {
            reuse_slot(out, 0, rest);
            Ok(true)
        }
        b'~' => {
            let count = parse_i64(rest, "bad count")?;
            if count < 0 {
                return Err(invalid_data("bad count"));
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len {
                return Err(invalid_data("too many bulk strings"));
            }
            read_bulk_strings_into(reader, count, limits, out).await?;
            Ok(true)
        }
        b'%' => {
            let count = parse_i64(rest, "bad count")?;
            if count < 0 {
                return Err(invalid_data("bad count"));
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len / 2 {
                return Err(invalid_data("too many bulk strings"));
            }
            let count = count
                .checked_mul(2)
                .ok_or_else(|| invalid_data("bad count"))?;
            read_bulk_strings_into(reader, count, limits, out).await?;
            Ok(true)
        }
        _ => {
            if trimmed.len() > limits.max_cmd_bytes {
                return Err(invalid_data("command too large"));
            }
            split_inline_command_into(trimmed, limits.max_array_len, out)?;
            Ok(true)
        }
    }
}

#[cfg(test)]
fn reuse_slot(out: &mut Vec<Vec<u8>>, idx: usize, data: &[u8]) {
    if idx < out.len() {
        out[idx].clear();
        out[idx].extend_from_slice(data);
    } else {
        out.push(data.to_vec());
    }
}

#[cfg(test)]
fn reuse_slot_uninit(out: &mut Vec<Vec<u8>>, idx: usize, len: usize) -> &mut [u8] {
    if idx < out.len() {
        let slot = &mut out[idx];
        slot.clear();
        slot.resize(len, 0);
        slot.as_mut_slice()
    } else {
        out.push(vec![0u8; len]);
        out[idx].as_mut_slice()
    }
}

#[cfg(test)]
async fn read_bulk_strings_into<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    n: usize,
    limits: RespLimits,
    out: &mut Vec<Vec<u8>>,
) -> std::io::Result<()> {
    let mut hdr = Vec::new();
    let mut total_bytes = 0usize;
    for i in 0..n {
        let Some(hdr_line) = read_resp_line(reader, &mut hdr, limits.max_inline_len).await? else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF",
            ));
        };
        let len = parse_bulk_len(hdr_line)?;
        if len < 0 {
            reuse_slot(out, i, b"");
        } else {
            let len = usize::try_from(len).map_err(|_| invalid_data("bad len"))?;
            if len > limits.max_bulk_len {
                return Err(invalid_data("bulk string too large"));
            }
            total_bytes = total_bytes.saturating_add(len);
            if total_bytes > limits.max_cmd_bytes {
                return Err(invalid_data("command too large"));
            }
            let slot = reuse_slot_uninit(out, i, len);
            reader.read_exact(slot).await?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).await?;
            if crlf != *b"\r\n" {
                return Err(invalid_data("expected CRLF"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
fn split_inline_command_into(
    line: &[u8],
    max_args: usize,
    out: &mut Vec<Vec<u8>>,
) -> std::io::Result<()> {
    let mut i = 0usize;
    let mut idx = 0usize;
    while i < line.len() {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        if idx >= max_args {
            return Err(invalid_data("too many inline arguments"));
        }
        let start = i;
        while i < line.len() && !line[i].is_ascii_whitespace() {
            i += 1;
        }
        reuse_slot(out, idx, &line[start..i]);
        idx += 1;
    }
    out.truncate(idx);
    Ok(())
}

fn split_inline_command_into_argbuf(
    line: &[u8],
    max_args: usize,
    out: &mut ArgBuf,
) -> std::io::Result<()> {
    let mut i = 0usize;
    let mut idx = 0usize;
    while i < line.len() {
        while i < line.len() && line[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        if idx >= max_args {
            return Err(invalid_data("too many inline arguments"));
        }
        let start = i;
        while i < line.len() && !line[i].is_ascii_whitespace() {
            i += 1;
        }
        out.set_slot(idx, &line[start..i]);
        idx += 1;
    }
    out.set_len(idx);
    Ok(())
}

// ── RESP2 response builders ───────────────────────────────────────────────────

pub(crate) fn resp_ok() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"+OK\r\n")
}
pub(crate) fn resp_pong() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"+PONG\r\n")
}
pub(crate) fn resp_null() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"$-1\r\n")
}
pub(crate) fn resp_int(n: i64) -> Cow<'static, [u8]> {
    let mut buf = itoa::Buffer::new();
    let s = buf.format(n);
    let mut out = Vec::with_capacity(s.len() + 3);
    out.push(b':');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
    Cow::Owned(out)
}
pub(crate) fn resp_usize(n: usize) -> Cow<'static, [u8]> {
    resp_int(i64::try_from(n).unwrap_or(i64::MAX))
}
pub(crate) fn resp_err(msg: &str) -> Cow<'static, [u8]> {
    let mut out = Vec::with_capacity(msg.len() + 7);
    out.extend_from_slice(b"-ERR ");
    for b in msg.bytes() {
        out.push(if matches!(b, b'\r' | b'\n' | b'\0') {
            b' '
        } else {
            b
        });
    }
    out.extend_from_slice(b"\r\n");
    Cow::Owned(out)
}
pub(crate) fn resp_wrongtype() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")
}
#[inline]
pub(crate) fn resp_err_noauth() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-NOAUTH Authentication required.\r\n")
}
#[inline]
pub(crate) fn resp_err_wrongpass() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-WRONGPASS invalid username-password pair or user is disabled.\r\n")
}
#[inline]
pub(crate) fn resp_err_noperm() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-NOPERM this user has no permissions to run this command\r\n")
}

// Pre-formatted "-ERR <msg>\r\n" responses for frequently-returned errors.
// Each returns a borrowed `Cow`, avoiding the `format!` allocation in
// `resp_err`.  Keep these in sync with the message text used elsewhere.
#[inline]
pub(crate) fn resp_err_oom() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR OOM command not allowed when used memory > 'maxmemory'\r\n")
}
#[inline]
pub(crate) fn resp_err_not_integer() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR value is not an integer or out of range\r\n")
}
#[inline]
pub(crate) fn resp_err_not_float() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR value is not a valid float\r\n")
}
#[inline]
pub(crate) fn resp_err_syntax() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR syntax error\r\n")
}
#[inline]
pub(crate) fn resp_err_no_such_key() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR no such key\r\n")
}
#[inline]
pub(crate) fn resp_err_invalid_expire_time() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR invalid expire time\r\n")
}
#[inline]
pub(crate) fn resp_err_min_or_max_not_float() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR min or max is not a float\r\n")
}
#[inline]
pub(crate) fn resp_err_invalid_lex_range() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR invalid lex range\r\n")
}
#[inline]
pub(crate) fn resp_err_unknown_subcommand() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"-ERR unknown subcommand\r\n")
}

pub(crate) fn append_array_header(out: &mut Vec<u8>, len: usize) {
    let mut buf = itoa::Buffer::new();
    out.push(b'*');
    out.extend_from_slice(buf.format(len).as_bytes());
    out.extend_from_slice(b"\r\n");
}

pub(crate) fn append_int(out: &mut Vec<u8>, n: i64) {
    let mut buf = itoa::Buffer::new();
    out.push(b':');
    out.extend_from_slice(buf.format(n).as_bytes());
    out.extend_from_slice(b"\r\n");
}

pub(crate) fn append_null(out: &mut Vec<u8>) {
    out.extend_from_slice(b"$-1\r\n");
}

pub(crate) fn append_bulk(out: &mut Vec<u8>, data: &[u8]) {
    let mut buf = itoa::Buffer::new();
    out.push(b'$');
    out.extend_from_slice(buf.format(data.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

pub fn resp_bulk(data: &[u8]) -> Cow<'static, [u8]> {
    let mut out = Vec::with_capacity(data.len() + 32);
    append_bulk(&mut out, data);
    Cow::Owned(out)
}

pub(crate) fn resp_array(items: &[Vec<u8>]) -> Cow<'static, [u8]> {
    // Pre-size: array header + per-item bulk header (≤ ~16 bytes) + data.
    let capacity = 16 + items.iter().map(|b| b.len() + 16).sum::<usize>();
    let mut out = Vec::with_capacity(capacity);
    append_array_header(&mut out, items.len());
    for item in items {
        append_bulk(&mut out, item);
    }
    Cow::Owned(out)
}

/// Build a RESP array response from an iterator of byte slices, avoiding an
/// intermediate `Vec<Vec<u8>>` materialization at the call site.
pub(crate) fn build_array<'a, I>(count: usize, items: I) -> Cow<'static, [u8]>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut out = Vec::with_capacity(16 + count * 24);
    append_array_header(&mut out, count);
    for item in items {
        append_bulk(&mut out, item);
    }
    Cow::Owned(out)
}

pub(crate) fn resp_null_array() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"*-1\r\n")
}

pub(crate) fn wrong_args(cmd: &[u8]) -> Cow<'static, [u8]> {
    let truncated = &cmd[..cmd.len().min(64)];
    resp_err(&format!(
        "wrong number of arguments for {}",
        String::from_utf8_lossy(truncated)
    ))
}

// ── RESP3 response builders ───────────────────────────────────────────────────

#[allow(dead_code)]
pub(crate) fn resp_null_resp3() -> Cow<'static, [u8]> {
    Cow::Borrowed(b"_\r\n")
}

#[allow(dead_code)]
pub(crate) fn resp_bool(b: bool) -> Cow<'static, [u8]> {
    if b {
        Cow::Borrowed(b"#t\r\n")
    } else {
        Cow::Borrowed(b"#f\r\n")
    }
}

#[allow(dead_code)]
pub(crate) fn resp_double(f: f64) -> Cow<'static, [u8]> {
    if f.is_nan() {
        Cow::Borrowed(b",nan\r\n")
    } else if f.is_infinite() {
        if f > 0.0 {
            Cow::Borrowed(b",inf\r\n")
        } else {
            Cow::Borrowed(b",-inf\r\n")
        }
    } else {
        Cow::Owned(format!(",{f}\r\n").into_bytes())
    }
}

#[allow(dead_code)]
pub(crate) fn resp_big_number(n: &str) -> Cow<'static, [u8]> {
    Cow::Owned(format!("({n}\r\n").into_bytes())
}

#[allow(dead_code)]
pub(crate) fn resp_blob_error(code: &str, msg: &str) -> Cow<'static, [u8]> {
    let payload = format!("{code} {msg}");
    let mut out = format!("!{}\r\n", payload.len()).into_bytes();
    out.extend_from_slice(payload.as_bytes());
    out.extend_from_slice(b"\r\n");
    Cow::Owned(out)
}

pub(crate) fn resp_verbatim(enc: &[u8; 3], data: &[u8]) -> Cow<'static, [u8]> {
    // =<len>\r\n<enc>:<data>\r\n
    let payload_len = 3 + 1 + data.len(); // enc(3) + ':' + data
    let mut out = format!("={payload_len}\r\n").into_bytes();
    out.extend_from_slice(enc);
    out.push(b':');
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    Cow::Owned(out)
}

/// RESP3 map: %<N>\r\n followed by alternating bulk key/value pairs.
pub(crate) fn resp_map(pairs: &[(Vec<u8>, Vec<u8>)]) -> Cow<'static, [u8]> {
    let mut out = format!("%{}\r\n", pairs.len()).into_bytes();
    for (k, v) in pairs {
        append_bulk(&mut out, k);
        append_bulk(&mut out, v);
    }
    Cow::Owned(out)
}

/// RESP3 set type: ~<N>\r\n followed by bulk items.
#[allow(dead_code)]
pub(crate) fn resp_set_type(items: &[Vec<u8>]) -> Cow<'static, [u8]> {
    let mut out = format!("~{}\r\n", items.len()).into_bytes();
    for item in items {
        append_bulk(&mut out, item);
    }
    Cow::Owned(out)
}

/// RESP3 push type: ><N>\r\n followed by bulk items.
#[allow(dead_code)]
pub(crate) fn resp_push(items: &[Vec<u8>]) -> Cow<'static, [u8]> {
    let mut out = format!(">{}\r\n", items.len()).into_bytes();
    for item in items {
        append_bulk(&mut out, item);
    }
    Cow::Owned(out)
}

// ── Synchronous RESP parser (for io_uring / owned-buffer I/O) ────────────────
//
// Works on a `&[u8]` slice of already-buffered data. Returns the number of bytes
// consumed so the caller can advance its accumulation buffer. Returns `Ok(None)`
// when the buffer holds an incomplete frame — the caller should read more data
// and retry without clearing the existing buffer contents.
//
// The helpers below are used exclusively from `uring_server` (Linux). The
// `allow(dead_code)` on each prevents warnings on non-Linux builds.

fn sync_read_line(buf: &[u8], max_line_len: usize) -> std::io::Result<Option<(&[u8], usize)>> {
    let limit = max_line_len.saturating_add(2);
    let search_len = buf.len().min(limit);
    if let Some(pos) = buf[..search_len].iter().position(|&b| b == b'\n') {
        let consumed = pos + 1;
        let line = &buf[..pos];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.len() > max_line_len {
            return Err(invalid_data("line too long"));
        }
        return Ok(Some((line, consumed)));
    }
    if buf.len() >= limit {
        return Err(invalid_data("line too long"));
    }
    Ok(None)
}

fn sync_parse_i64(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn sync_read_bulks(
    buf: &[u8],
    mut pos: usize,
    n: usize,
    limits: RespLimits,
    out: &mut ArgBuf,
) -> std::io::Result<Option<usize>> {
    let mut total_bytes = 0usize;
    for i in 0..n {
        let Some((hdr, hdr_consumed)) = sync_read_line(&buf[pos..], limits.max_inline_len)? else {
            return Ok(None);
        };
        if hdr.first().copied() != Some(b'$') {
            return Err(invalid_data("expected $"));
        }
        let len = sync_parse_i64(&hdr[1..]).ok_or_else(|| invalid_data("bad len"))?;
        pos += hdr_consumed;
        if len < 0 {
            out.set_slot(i, b"");
        } else {
            let len = usize::try_from(len).map_err(|_| invalid_data("bad len"))?;
            if len > limits.max_bulk_len {
                return Err(invalid_data("bulk string too large"));
            }
            total_bytes = total_bytes.saturating_add(len);
            if total_bytes > limits.max_cmd_bytes {
                return Err(invalid_data("command too large"));
            }
            let end = pos
                .checked_add(len)
                .and_then(|v| v.checked_add(2))
                .ok_or_else(|| invalid_data("bulk string too large"))?;
            if buf.len() < end {
                return Ok(None);
            }
            if &buf[pos + len..end] != b"\r\n" {
                return Err(invalid_data("expected CRLF"));
            }
            out.set_slot(i, &buf[pos..pos + len]);
            pos = end;
        }
    }
    out.set_len(n);
    Ok(Some(pos))
}

pub fn parse_resp_sync(
    buf: &[u8],
    limits: RespLimits,
    out: &mut ArgBuf,
) -> std::io::Result<Option<usize>> {
    out.reset();
    let Some((line, after_line)) = sync_read_line(buf, limits.max_inline_len)? else {
        return Ok(None);
    };

    match line.first().copied().unwrap_or(0) {
        b'*' => {
            let count = sync_parse_i64(&line[1..]).ok_or_else(|| invalid_data("bad count"))?;
            if count < 0 {
                return Ok(Some(after_line));
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len {
                return Err(invalid_data("too many bulk strings"));
            }
            sync_read_bulks(buf, after_line, count, limits, out)
        }
        0 => Ok(Some(after_line)),
        b'_' => Ok(Some(after_line)),
        b'#' => {
            out.set_slot(0, if line == b"#t" { b"1" } else { b"0" });
            Ok(Some(after_line))
        }
        b',' | b'(' => {
            out.set_slot(0, &line[1..]);
            Ok(Some(after_line))
        }
        b'~' => {
            let count = sync_parse_i64(&line[1..]).ok_or_else(|| invalid_data("bad count"))?;
            if count < 0 {
                return Err(invalid_data("bad count"));
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len {
                return Err(invalid_data("too many bulk strings"));
            }
            sync_read_bulks(buf, after_line, count, limits, out)
        }
        b'%' => {
            let count = sync_parse_i64(&line[1..]).ok_or_else(|| invalid_data("bad count"))?;
            if count < 0 {
                return Err(invalid_data("bad count"));
            }
            let count = usize::try_from(count).map_err(|_| invalid_data("bad count"))?;
            if count > limits.max_array_len / 2 {
                return Err(invalid_data("too many bulk strings"));
            }
            let count = count
                .checked_mul(2)
                .ok_or_else(|| invalid_data("bad count"))?;
            sync_read_bulks(buf, after_line, count, limits, out)
        }
        _ => {
            if line.len() > limits.max_cmd_bytes {
                return Err(invalid_data("command too large"));
            }
            split_inline_command_into_argbuf(line, limits.max_array_len, out)?;
            Ok(Some(after_line))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    async fn parse(data: &[u8]) -> Vec<Vec<u8>> {
        let mut r = BufReader::new(data);
        let mut out = Vec::new();
        let got = parse_resp_with_limits(&mut r, RespLimits::default(), &mut out)
            .await
            .unwrap();
        assert!(got, "expected a command, got EOF");
        out
    }

    async fn parse_eof(data: &[u8]) -> bool {
        let mut r = BufReader::new(data);
        let mut out = Vec::new();
        !parse_resp_with_limits(&mut r, RespLimits::default(), &mut out)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn parse_array_set_command() {
        let result = parse(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n").await;
        assert_eq!(result, vec![b"SET", b"foo", b"bar"]);
    }

    #[tokio::test]
    async fn parse_inline_ping() {
        let result = parse(b"PING\r\n").await;
        assert_eq!(result, vec![b"PING"]);
    }

    #[tokio::test]
    async fn parse_inline_with_args() {
        let result = parse(b"GET mykey\r\n").await;
        assert_eq!(&*result[0], b"GET");
        assert_eq!(&*result[1], b"mykey");
    }

    #[tokio::test]
    async fn parse_eof_returns_false() {
        assert!(parse_eof(b"").await);
    }

    #[tokio::test]
    async fn parse_empty_line_returns_empty_vec() {
        let result = parse(b"\r\n").await;
        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn parse_null_bulk_string() {
        let result = parse(b"*2\r\n$3\r\nGET\r\n$-1\r\n").await;
        assert_eq!(&*result[0], b"GET");
        assert_eq!(&*result[1], b"");
    }

    #[tokio::test]
    async fn parse_resp3_null() {
        let result = parse(b"_\r\n").await;
        assert!(result.is_empty());
    }

    #[tokio::test]
    async fn parse_resp3_bool_true() {
        let result = parse(b"#t\r\n").await;
        assert_eq!(result, vec![b"1"]);
    }

    #[tokio::test]
    async fn parse_resp3_bool_false() {
        let result = parse(b"#f\r\n").await;
        assert_eq!(result, vec![b"0"]);
    }

    #[tokio::test]
    async fn parse_resp3_double() {
        let result = parse(b",3.14\r\n").await;
        assert_eq!(result, vec![b"3.14"]);
    }

    #[tokio::test]
    async fn parse_rejects_too_many_bulk_strings() {
        let data = b"*2\r\n$4\r\nPING\r\n$4\r\nPONG\r\n";
        let mut r = BufReader::new(&data[..]);
        let limits = RespLimits {
            max_array_len: 1,
            ..RespLimits::default()
        };
        let mut out = Vec::new();
        let err = parse_resp_with_limits(&mut r, limits, &mut out)
            .await
            .expect_err("should reject oversized array");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn parse_rejects_oversized_bulk_string() {
        let data = b"*1\r\n$4\r\nPING\r\n";
        let mut r = BufReader::new(&data[..]);
        let limits = RespLimits {
            max_bulk_len: 3,
            ..RespLimits::default()
        };
        let mut out = Vec::new();
        let err = parse_resp_with_limits(&mut r, limits, &mut out)
            .await
            .expect_err("should reject oversized bulk");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn parse_rejects_oversized_inline_line() {
        let data = b"PING PONG\r\n";
        let mut r = BufReader::new(&data[..]);
        let limits = RespLimits {
            max_inline_len: 4,
            ..RespLimits::default()
        };
        let mut out = Vec::new();
        let err = parse_resp_with_limits(&mut r, limits, &mut out)
            .await
            .expect_err("should reject oversized inline command");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn resp3_null_serializes_correctly() {
        assert_eq!(&*resp_null_resp3(), b"_\r\n");
    }

    #[tokio::test]
    async fn resp3_bool_serializes_correctly() {
        assert_eq!(&*resp_bool(true), b"#t\r\n");
        assert_eq!(&*resp_bool(false), b"#f\r\n");
    }

    #[tokio::test]
    async fn resp3_map_serializes_correctly() {
        let pairs = vec![(b"key".to_vec(), b"val".to_vec())];
        let out = resp_map(&pairs);
        assert!(out.starts_with(b"%1\r\n"));
        assert!(out.windows(3).any(|w| w == b"key"));
    }

    #[tokio::test]
    async fn resp_null_array_is_star_minus_one() {
        assert_eq!(&*resp_null_array(), b"*-1\r\n");
    }

    #[tokio::test]
    async fn resp_double_infinity() {
        assert_eq!(&*resp_double(f64::INFINITY), b",inf\r\n");
        assert_eq!(&*resp_double(f64::NEG_INFINITY), b",-inf\r\n");
    }

    #[tokio::test]
    async fn resp_verbatim_format() {
        let out = resp_verbatim(b"txt", b"hello");
        // =9\r\ntxt:hello\r\n
        assert!(out.starts_with(b"=9\r\n"));
        assert!(out.ends_with(b"txt:hello\r\n"));
    }

    // ── Basic response builder tests ────────────────────────────────────────

    #[test]
    fn test_resp_ok() {
        assert_eq!(&*resp_ok(), b"+OK\r\n");
    }

    #[test]
    fn test_resp_pong() {
        assert_eq!(&*resp_pong(), b"+PONG\r\n");
    }

    #[test]
    fn test_resp_null() {
        assert_eq!(&*resp_null(), b"$-1\r\n");
    }

    #[test]
    fn test_resp_int_positive() {
        assert_eq!(&*resp_int(42), b":42\r\n");
    }

    #[test]
    fn test_resp_int_negative() {
        assert_eq!(&*resp_int(-7), b":-7\r\n");
    }

    #[test]
    fn test_resp_int_zero() {
        assert_eq!(&*resp_int(0), b":0\r\n");
    }

    #[test]
    fn test_resp_usize_delegates_to_resp_int() {
        assert_eq!(&*resp_usize(100), &*resp_int(100));
        assert_eq!(&*resp_usize(0), &*resp_int(0));
    }

    #[test]
    fn test_resp_err() {
        assert_eq!(&*resp_err("something broke"), b"-ERR something broke\r\n");
    }

    #[test]
    fn test_resp_wrongtype() {
        let out = resp_wrongtype();
        assert!(out.starts_with(b"-WRONGTYPE"));
        assert!(out.ends_with(b"\r\n"));
    }

    // ── Pre-formatted error string tests ────────────────────────────────────

    #[test]
    fn test_resp_err_oom() {
        let out = resp_err_oom();
        assert!(out.starts_with(b"-ERR OOM"));
        assert!(out.ends_with(b"\r\n"));
        // Must be Cow::Borrowed
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_not_integer() {
        let out = resp_err_not_integer();
        assert_eq!(&*out, b"-ERR value is not an integer or out of range\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_not_float() {
        let out = resp_err_not_float();
        assert_eq!(&*out, b"-ERR value is not a valid float\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_syntax() {
        let out = resp_err_syntax();
        assert_eq!(&*out, b"-ERR syntax error\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_no_such_key() {
        let out = resp_err_no_such_key();
        assert_eq!(&*out, b"-ERR no such key\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_invalid_expire_time() {
        let out = resp_err_invalid_expire_time();
        assert_eq!(&*out, b"-ERR invalid expire time\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_min_or_max_not_float() {
        let out = resp_err_min_or_max_not_float();
        assert_eq!(&*out, b"-ERR min or max is not a float\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_invalid_lex_range() {
        let out = resp_err_invalid_lex_range();
        assert_eq!(&*out, b"-ERR invalid lex range\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    #[test]
    fn test_resp_err_unknown_subcommand() {
        let out = resp_err_unknown_subcommand();
        assert_eq!(&*out, b"-ERR unknown subcommand\r\n");
        assert!(matches!(out, Cow::Borrowed(_)));
    }

    // ── Vec mutation helper tests ───────────────────────────────────────────

    #[test]
    fn test_append_array_header() {
        let mut out = Vec::new();
        append_array_header(&mut out, 3);
        assert_eq!(&out, b"*3\r\n");
    }

    #[test]
    fn test_append_int() {
        let mut out = Vec::new();
        append_int(&mut out, 99);
        assert_eq!(&out, b":99\r\n");

        out.clear();
        append_int(&mut out, -1);
        assert_eq!(&out, b":-1\r\n");
    }

    #[test]
    fn test_append_null() {
        let mut out = Vec::new();
        append_null(&mut out);
        assert_eq!(&out, b"$-1\r\n");
    }

    #[test]
    fn test_append_bulk() {
        let mut out = Vec::new();
        append_bulk(&mut out, b"hello");
        assert_eq!(&out, b"$5\r\nhello\r\n");
    }

    #[test]
    fn test_append_bulk_empty() {
        let mut out = Vec::new();
        append_bulk(&mut out, b"");
        assert_eq!(&out, b"$0\r\n\r\n");
    }

    // ── Higher-level builder tests ──────────────────────────────────────────

    #[test]
    fn test_resp_bulk() {
        assert_eq!(&*resp_bulk(b"foo"), b"$3\r\nfoo\r\n");
    }

    #[test]
    fn test_resp_bulk_empty() {
        assert_eq!(&*resp_bulk(b""), b"$0\r\n\r\n");
    }

    #[test]
    fn test_resp_array() {
        let items = vec![b"foo".to_vec(), b"bar".to_vec()];
        let out = resp_array(&items);
        assert_eq!(&*out, b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
    }

    #[test]
    fn test_resp_array_empty() {
        let items: Vec<Vec<u8>> = vec![];
        let out = resp_array(&items);
        assert_eq!(&*out, b"*0\r\n");
    }

    #[test]
    fn test_build_array() {
        let slices: Vec<&[u8]> = vec![b"a", b"bb"];
        let out = build_array(slices.len(), slices.iter().copied());
        assert_eq!(&*out, b"*2\r\n$1\r\na\r\n$2\r\nbb\r\n");
    }

    #[test]
    fn test_wrong_args() {
        let out = wrong_args(b"SET");
        assert_eq!(&*out, b"-ERR wrong number of arguments for SET\r\n");
    }

    // ── RESP3 type tests ────────────────────────────────────────────────────

    #[test]
    fn test_resp_big_number() {
        assert_eq!(
            &*resp_big_number("12345678901234567890"),
            b"(12345678901234567890\r\n"
        );
    }

    #[test]
    fn test_resp_blob_error() {
        let out = resp_blob_error("CUSTOM", "something failed");
        // payload = "CUSTOM something failed" (len 23)
        assert_eq!(&*out, b"!23\r\nCUSTOM something failed\r\n");
    }

    #[test]
    fn test_resp_set_type() {
        let items = vec![b"a".to_vec(), b"b".to_vec()];
        let out = resp_set_type(&items);
        assert_eq!(&*out, b"~2\r\n$1\r\na\r\n$1\r\nb\r\n");
    }

    #[test]
    fn test_resp_set_type_empty() {
        let items: Vec<Vec<u8>> = vec![];
        let out = resp_set_type(&items);
        assert_eq!(&*out, b"~0\r\n");
    }

    #[test]
    fn test_resp_push() {
        let items = vec![b"message".to_vec(), b"hello".to_vec()];
        let out = resp_push(&items);
        assert_eq!(&*out, b">2\r\n$7\r\nmessage\r\n$5\r\nhello\r\n");
    }

    #[test]
    fn test_resp_push_empty() {
        let items: Vec<Vec<u8>> = vec![];
        let out = resp_push(&items);
        assert_eq!(&*out, b">0\r\n");
    }

    #[test]
    fn test_resp_double_nan() {
        assert_eq!(&*resp_double(f64::NAN), b",nan\r\n");
    }

    #[test]
    fn test_resp_double_regular() {
        assert_eq!(&*resp_double(2.5), b",2.5\r\n");
    }

    #[test]
    fn test_resp_double_zero() {
        assert_eq!(&*resp_double(0.0), b",0\r\n");
    }

    // Pin the Redis-style "trim integer-valued doubles" output. Redis formats
    // doubles with Grisu (`fpconv_dtoa`), which emits a bare integer with no
    // trailing `.0` — matched here by Rust's `f64::Display`. Guards against a
    // regression to a formatter (e.g. `ryu`) that would emit `,1.0\r\n` and
    // diverge from real Redis.
    #[test]
    fn test_resp_double_integer_valued_is_trimmed() {
        assert_eq!(&*resp_double(1.0), b",1\r\n");
        assert_eq!(&*resp_double(5.0), b",5\r\n");
        assert_eq!(&*resp_double(-3.0), b",-3\r\n");
        assert_eq!(&*resp_double(100.0), b",100\r\n");
    }

    #[test]
    fn test_resp_double_negative_zero() {
        // `f64::Display` preserves the sign of negative zero, so -0.0 serializes
        // distinctly from +0.0. Pins current behavior (edge case).
        assert_eq!(&*resp_double(-0.0), b",-0\r\n");
        assert_eq!(&*resp_double(0.0), b",0\r\n");
    }

    #[test]
    fn test_resp_double_fractional() {
        assert_eq!(&*resp_double(3.25), b",3.25\r\n");
        assert_eq!(&*resp_double(-2.5), b",-2.5\r\n");
    }

    // ── Sync parser helper tests ────────────────────────────────────────────

    #[test]
    fn test_sync_read_line_crlf() {
        let (line, consumed) = sync_read_line(b"hello\r\n", DEFAULT_MAX_RESP_INLINE_LEN)
            .unwrap()
            .unwrap();
        assert_eq!(line, b"hello");
        assert_eq!(consumed, 7);
    }

    #[test]
    fn test_sync_read_line_lf_only() {
        let (line, consumed) = sync_read_line(b"hello\n", DEFAULT_MAX_RESP_INLINE_LEN)
            .unwrap()
            .unwrap();
        assert_eq!(line, b"hello");
        assert_eq!(consumed, 6);
    }

    #[test]
    fn test_sync_read_line_no_newline() {
        assert!(
            sync_read_line(b"hello", DEFAULT_MAX_RESP_INLINE_LEN)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_sync_read_line_empty() {
        let (line, consumed) = sync_read_line(b"\r\n", DEFAULT_MAX_RESP_INLINE_LEN)
            .unwrap()
            .unwrap();
        assert_eq!(line, b"");
        assert_eq!(consumed, 2);
    }

    #[test]
    fn test_sync_parse_i64_valid() {
        assert_eq!(sync_parse_i64(b"42"), Some(42));
        assert_eq!(sync_parse_i64(b"-7"), Some(-7));
        assert_eq!(sync_parse_i64(b"0"), Some(0));
    }

    #[test]
    fn test_sync_parse_i64_invalid() {
        assert!(sync_parse_i64(b"abc").is_none());
        assert!(sync_parse_i64(b"").is_none());
        assert!(sync_parse_i64(b"12.5").is_none());
    }

    // ── parse_resp_sync tests ───────────────────────────────────────────────

    #[test]
    fn test_parse_resp_sync_array_command() {
        let data = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"SET", b"foo", b"bar"]);
    }

    #[test]
    fn test_parse_resp_sync_reuses_inner_slot_allocations() {
        let mut out = ArgBuf::with_capacity(8);
        parse_resp_sync(
            b"*2\r\n$3\r\nGET\r\n$6\r\nmykey1\r\n",
            RespLimits::default(),
            &mut out,
        )
        .unwrap()
        .unwrap();
        let ptr0 = out.as_slice()[0].as_ptr();
        let ptr1 = out.as_slice()[1].as_ptr();

        parse_resp_sync(
            b"*2\r\n$3\r\nGET\r\n$6\r\nmykey2\r\n",
            RespLimits::default(),
            &mut out,
        )
        .unwrap()
        .unwrap();
        assert_eq!(out.as_slice()[0].as_ptr(), ptr0);
        assert_eq!(out.as_slice()[1].as_ptr(), ptr1);
        assert_eq!(out.as_slice()[1], b"mykey2");
    }

    #[test]
    fn test_parse_resp_sync_inline() {
        let data = b"PING\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"PING"]);
    }

    #[test]
    fn test_parse_resp_sync_incomplete() {
        let data = b"*3\r\n$3\r\nSET\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let result = parse_resp_sync(data, RespLimits::default(), &mut out).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_resp_sync_incomplete_no_newline() {
        let data = b"PING";
        let mut out = ArgBuf::with_capacity(8);
        let result = parse_resp_sync(data, RespLimits::default(), &mut out).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_resp_sync_resp3_null() {
        let data = b"_\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert!(out.is_empty());
    }

    #[test]
    fn test_parse_resp_sync_resp3_bool_true() {
        let data = b"#t\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"1"]);
    }

    #[test]
    fn test_parse_resp_sync_resp3_bool_false() {
        let data = b"#f\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"0"]);
    }

    #[test]
    fn test_parse_resp_sync_resp3_double() {
        let data = b",3.14\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"3.14"]);
    }

    #[test]
    fn test_parse_resp_sync_resp3_big_number() {
        let data = b"(42\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"42"]);
    }

    #[test]
    fn test_parse_resp_sync_resp3_set_type() {
        let data = b"~2\r\n$1\r\na\r\n$1\r\nb\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"a", b"b"]);
    }

    #[test]
    fn test_parse_resp_sync_resp3_map_type() {
        let data = b"%1\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert_eq!(out.as_slice(), vec![b"k", b"v"]);
    }

    #[test]
    fn test_parse_resp_sync_rejects_too_many_bulk_strings() {
        let data = b"*2\r\n$4\r\nPING\r\n$4\r\nPONG\r\n";
        let limits = RespLimits {
            max_array_len: 1,
            ..RespLimits::default()
        };
        let mut out = ArgBuf::with_capacity(8);
        let err =
            parse_resp_sync(data, limits, &mut out).expect_err("should reject oversized array");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_parse_resp_sync_null_array() {
        let data = b"*-1\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert!(out.is_empty());
    }

    #[test]
    fn test_parse_resp_sync_empty_line() {
        let data = b"\r\n";
        let mut out = ArgBuf::with_capacity(8);
        let consumed = parse_resp_sync(data, RespLimits::default(), &mut out)
            .unwrap()
            .unwrap();
        assert_eq!(consumed, data.len());
        assert!(out.is_empty());
    }

    #[test]
    fn test_parse_resp_sync_rejects_oversized_line_without_newline() {
        let limits = RespLimits {
            max_inline_len: 4,
            ..RespLimits::default()
        };
        let mut out = ArgBuf::with_capacity(8);
        let err = parse_resp_sync(b"ABCDEF", limits, &mut out).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_parse_resp_sync_rejects_oversized_cmd_bytes() {
        let data = b"*2\r\n$4\r\nAAAA\r\n$4\r\nBBBB\r\n";
        let limits = RespLimits {
            max_cmd_bytes: 6,
            ..RespLimits::default()
        };
        let mut out = ArgBuf::with_capacity(8);
        let err = parse_resp_sync(data, limits, &mut out).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_parse_resp_sync_rejects_invalid_bulk_crlf() {
        let data = b"*1\r\n$4\r\nPINGXX";
        let mut out = ArgBuf::with_capacity(8);
        let err = parse_resp_sync(data, RespLimits::default(), &mut out).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn parse_resp_async_rejects_invalid_bulk_crlf() {
        let data = b"*1\r\n$4\r\nPINGXX";
        let mut r = BufReader::new(&data[..]);
        let mut out = Vec::new();
        let err = parse_resp_with_limits(&mut r, RespLimits::default(), &mut out)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn parse_resp_async_rejects_oversized_cmd_bytes() {
        let data = b"*2\r\n$4\r\nAAAA\r\n$4\r\nBBBB\r\n";
        let mut r = BufReader::new(&data[..]);
        let limits = RespLimits {
            max_cmd_bytes: 6,
            ..RespLimits::default()
        };
        let mut out = Vec::new();
        let err = parse_resp_with_limits(&mut r, limits, &mut out)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn resp_err_sanitizes_crlf_injection() {
        let out = resp_err("foo\r\n+OK");
        assert_eq!(&*out, b"-ERR foo  +OK\r\n");
    }
}
