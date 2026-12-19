//! A narrow MySQL and MariaDB client: the client/server protocol over a
//! socket the policy connected, with only what the connector needs.
//!
//! Written here rather than taken from a driver crate, so that the socket,
//! the authentication methods and the reads stay the node's (ADR 0032,
//! section 12):
//!
//! - every packet's length is read from its header and checked against
//!   the answer's budget (a row) or a fixed bound (anything else) before
//!   its body is read; a packet split in several (16 MiB or more) is never
//!   accepted. Every length-encoded field is read inside its packet, so it
//!   is bounded by it, and a count (columns, parameters) is checked before
//!   anything is sized from it;
//! - the capabilities asked for leave out `LOCAL INFILE`, several
//!   statements per query and several results, and a server that asks for
//!   a local file anyway is a protocol error;
//! - only `mysql_native_password` and `caching_sha2_password` are
//!   answered, and a switch to any other method (a cleartext password, an
//!   old password, a plugin) is refused before anything is sent.
//!   `caching_sha2_password`'s full exchange sends the password, so it is
//!   sent only over TLS; over plain TCP only the fast path (the server's
//!   cache holds the user) logs in. No RSA key exchange;
//! - with TLS, nothing but the request to start TLS is sent before the
//!   handshake: a server that does not offer TLS gets no credentials;
//! - statements are prepared and run over the binary protocol, and every
//!   call ends with `COM_RESET_CONNECTION` and the session's settings
//!   again, pipelined with the call's last command;
//! - the handshake records whether the server takes writes when the binding
//!   lists several hosts ([`Role`], from `@@global.read_only` and
//!   `@@global.super_read_only`), so the choice of host needs no I/O of its
//!   own.
//!
//! A timeout is ended with `KILL QUERY` on a second connection to the same
//! checked address ([`kill`]).

use std::io;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use wasmkeep_wit::wasmkeep::connect::mysql::{Changed, Column, Outcome, Rows, Statement, Value};

use super::super::Failure;
use super::super::MysqlError as SqlError;
use super::super::policy::{Checked, ConnectFailure};
use super::super::wire::{Io, ReadError, Role};

/// An answer's budget: rows and bytes left. Each row's packet is charged
/// before its body is read; so are the columns' definitions and an error,
/// which reach the guest too.
pub(in crate::connect) struct Budget {
    rows_left: u64,
    bytes_left: u64,
}

impl Budget {
    pub(in crate::connect) fn new(rows: u64, bytes: u64) -> Self {
        Self {
            rows_left: rows,
            bytes_left: bytes,
        }
    }

    /// The most the next packet of rows may be: the bytes left, or, with
    /// no row left, only what the end of the rows takes (an EOF packet).
    fn next_limit(&self) -> usize {
        if self.rows_left == 0 {
            return 8;
        }
        usize::try_from(self.bytes_left)
            .unwrap_or(usize::MAX)
            .clamp(8, MAX_ROW - 1)
    }

    fn charge(&mut self, len: usize) -> Result<(), ReadError> {
        let len = len as u64;
        if len > self.bytes_left {
            return Err(ReadError::TooLarge);
        }
        self.bytes_left -= len;
        Ok(())
    }

    fn row(&mut self, len: usize) -> Result<(), ReadError> {
        if self.rows_left == 0 {
            return Err(ReadError::TooLarge);
        }
        self.rows_left -= 1;
        self.charge(len)
    }
}

/// The most a packet other than a row may be: a column's definition, an
/// error, an OK, the handshake.
const MAX_CONTROL: usize = 1 << 20;
/// The most one row may be, whatever the cap: within one call's answer to
/// an actor. A packet of 16 MiB or more comes split, and is refused.
const MAX_ROW: usize = (1 << 24) - 1;
/// The most columns a result may have: MySQL's own limit per table.
pub(in crate::connect) const MAX_COLUMNS: usize = 4096;

// Capability flags.
const CLIENT_LONG_PASSWORD: u32 = 0x1;
const CLIENT_FOUND_ROWS: u32 = 0x2;
const CLIENT_LONG_FLAG: u32 = 0x4;
const CLIENT_CONNECT_WITH_DB: u32 = 0x8;
const CLIENT_PROTOCOL_41: u32 = 0x200;
const CLIENT_SSL: u32 = 0x800;
const CLIENT_TRANSACTIONS: u32 = 0x2000;
const CLIENT_SECURE_CONNECTION: u32 = 0x8000;
const CLIENT_PLUGIN_AUTH: u32 = 0x8_0000;
const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 0x20_0000;

/// `utf8mb4_general_ci`: a collation both MySQL and MariaDB know.
const UTF8MB4: u8 = 45;
/// The `binary` character set: a string column of bytes.
const BINARY: u16 = 63;
/// A column flag: the integer is unsigned.
const UNSIGNED: u16 = 0x20;
/// A status flag: more results follow (never asked for).
const MORE_RESULTS: u16 = 0x8;
/// A status flag: a transaction is open.
const IN_TRANS: u16 = 0x1;

const COM_QUIT: u8 = 0x01;
const COM_QUERY: u8 = 0x03;
const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_CLOSE: u8 = 0x19;
const COM_RESET_CONNECTION: u8 = 0x1f;

const NATIVE: &str = "mysql_native_password";
const CACHING_SHA2: &str = "caching_sha2_password";

/// Whether `e` says the server takes no writes: `--read-only` or
/// `--super-read-only` (1290, which other options share: the message
/// names the option), MariaDB's read-only mode (1836).
fn read_only_error(e: &SqlError) -> bool {
    match e.code {
        1836 => true,
        1290 => {
            let text = e.server_text();
            text.contains("read-only") || text.contains("read_only")
        }
        _ => false,
    }
}

/// Which server answers: their settings differ in name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connect) enum Flavor {
    Mysql,
    Mariadb,
}

/// How a connection reaches its server again for `KILL QUERY`: the address
/// it was checked for, TLS with the same name, and the same login.
#[derive(Clone)]
pub(in crate::connect) struct Route {
    pub(in crate::connect) addr: Checked,
    pub(in crate::connect) tls: Option<(
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
    pub(in crate::connect) login: Arc<Login>,
}

/// The credentials a session opens with, kept for `KILL QUERY`'s own
/// session. Its `Debug` shows nothing of them.
pub(in crate::connect) struct Login {
    pub(in crate::connect) user: String,
    pub(in crate::connect) password: String,
    pub(in crate::connect) database: String,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Login(..)")
    }
}

/// What a session is opened with, beyond its login.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::connect) struct Startup {
    /// The server-side timeout safeguard, in milliseconds
    /// (`max_execution_time`, MySQL, `SELECT` only; `max_statement_time`,
    /// MariaDB, every statement).
    pub(in crate::connect) server_timeout_ms: u64,
    /// A `read-only` binding: every session `SET SESSION TRANSACTION READ
    /// ONLY`.
    pub(in crate::connect) read_only: bool,
    /// The binding lists several hosts: the server's role is asked at the
    /// handshake.
    pub(in crate::connect) probe: bool,
}

/// One open session, authenticated, its settings applied, idle.
pub(in crate::connect) struct Conn {
    io: Box<dyn Io>,
    /// The next packet's sequence number.
    seq: u8,
    pub(in crate::connect) route: Route,
    /// The server's connection id, for `KILL QUERY`: `CONNECTION_ID()`,
    /// read after the login, since the handshake carries only its low 32
    /// bits (MySQL 8 issues larger ids).
    pub(in crate::connect) thread: u64,
    flavor: Flavor,
    startup: Startup,
    /// Whether the session runs over TLS.
    tls: bool,
    /// The server's role as last known.
    pub(in crate::connect) role: Role,
    pub(in crate::connect) idle_since: tokio::time::Instant,
    /// Its place in the node's connector sockets, held for its life.
    pub(in crate::connect) socket: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// A packet's body, read by bounds-checked steps: any read past its end is
/// a protocol error.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], ReadError> {
        let end = self.pos.checked_add(n).ok_or(ReadError::Protocol)?;
        let out = self.buf.get(self.pos..end).ok_or(ReadError::Protocol)?;
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, ReadError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, ReadError> {
        let b = self.take(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, ReadError> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, ReadError> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_le_bytes(a))
    }

    /// A length-encoded integer. `0xfb` (a NULL in a text row) and `0xff`
    /// are not integers.
    fn lenenc(&mut self) -> Result<u64, ReadError> {
        match self.u8()? {
            n @ 0..=0xfa => Ok(u64::from(n)),
            0xfc => Ok(u64::from(self.u16()?)),
            0xfd => {
                let b = self.take(3)?;
                Ok(u64::from(u32::from_le_bytes([b[0], b[1], b[2], 0])))
            }
            0xfe => self.u64(),
            _ => Err(ReadError::Protocol),
        }
    }

    /// A length-encoded string: its length is checked against what is left
    /// of the packet before anything is taken.
    fn lenenc_bytes(&mut self) -> Result<&'a [u8], ReadError> {
        let n = usize::try_from(self.lenenc()?).map_err(|_| ReadError::Protocol)?;
        self.take(n)
    }

    fn nul_terminated(&mut self) -> Result<&'a [u8], ReadError> {
        let rest = self.buf.get(self.pos..).ok_or(ReadError::Protocol)?;
        let n = rest
            .iter()
            .position(|b| *b == 0)
            .ok_or(ReadError::Protocol)?;
        let out = &rest[..n];
        self.pos += n + 1;
        Ok(out)
    }

    fn rest(&mut self) -> &'a [u8] {
        let out = self.buf.get(self.pos..).unwrap_or_default();
        self.pos = self.buf.len();
        out
    }

    fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }
}

fn put_lenenc(out: &mut Vec<u8>, n: u64) {
    if n < 251 {
        out.push(n as u8);
    } else if n < 1 << 16 {
        out.push(0xfc);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n < 1 << 24 {
        out.push(0xfd);
        out.extend_from_slice(&(n as u32).to_le_bytes()[..3]);
    } else {
        out.push(0xfe);
        out.extend_from_slice(&n.to_le_bytes());
    }
}

fn put_lenenc_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_lenenc(out, b.len() as u64);
    out.extend_from_slice(b);
}

/// Appends one packet (`payload` under 16 MiB) with sequence number `seq`.
fn frame(out: &mut Vec<u8>, seq: u8, payload: &[u8]) -> Result<(), ReadError> {
    let len = u32::try_from(payload.len())
        .ok()
        .filter(|n| *n < 0x00ff_ffff)
        .ok_or(ReadError::TooLarge)?;
    out.extend_from_slice(&len.to_le_bytes()[..3]);
    out.push(seq);
    out.extend_from_slice(payload);
    Ok(())
}

/// A command packet: its own sequence starts at 0.
fn command(out: &mut Vec<u8>, com: u8, body: &[u8]) -> Result<(), ReadError> {
    let mut payload = Vec::with_capacity(1 + body.len());
    payload.push(com);
    payload.extend_from_slice(body);
    frame(out, 0, &payload)
}

/// `mysql_native_password`'s answer: SHA1(password) XOR
/// SHA1(nonce, SHA1(SHA1(password))). Empty for an empty password.
fn native_scramble(password: &str, nonce: &[u8]) -> Vec<u8> {
    use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY as SHA1, digest};
    if password.is_empty() {
        return Vec::new();
    }
    let one = digest(&SHA1, password.as_bytes());
    let two = digest(&SHA1, one.as_ref());
    let mut ctx = ring::digest::Context::new(&SHA1);
    ctx.update(nonce);
    ctx.update(two.as_ref());
    let three = ctx.finish();
    one.as_ref()
        .iter()
        .zip(three.as_ref())
        .map(|(a, b)| a ^ b)
        .collect()
}

/// `caching_sha2_password`'s answer: SHA256(password) XOR
/// SHA256(SHA256(SHA256(password)), nonce). Empty for an empty password.
fn sha2_scramble(password: &str, nonce: &[u8]) -> Vec<u8> {
    use ring::digest::{SHA256, digest};
    if password.is_empty() {
        return Vec::new();
    }
    let one = digest(&SHA256, password.as_bytes());
    let two = digest(&SHA256, one.as_ref());
    let mut ctx = ring::digest::Context::new(&SHA256);
    ctx.update(two.as_ref());
    ctx.update(nonce);
    let three = ctx.finish();
    one.as_ref()
        .iter()
        .zip(three.as_ref())
        .map(|(a, b)| a ^ b)
        .collect()
}

/// The answer to `plugin`'s challenge, or `None` for a method this host
/// does not answer.
fn scramble(plugin: &str, password: &str, nonce: &[u8]) -> Option<Vec<u8>> {
    match plugin {
        NATIVE => Some(native_scramble(password, nonce)),
        CACHING_SHA2 => Some(sha2_scramble(password, nonce)),
        _ => None,
    }
}

/// Any error while opening a session: `failed`, whatever it was.
fn failed<E>(_: E) -> ConnectFailure {
    ConnectFailure::Failed
}

/// A challenge's nonce: 20 bytes, without the NUL that may end it.
fn nonce(data: &[u8]) -> &[u8] {
    data.strip_suffix(&[0]).unwrap_or(data)
}

/// An ERR packet's body (after its `0xff`): the error number, the
/// SQLSTATE, the message. The guest gets the number, the SQLSTATE and
/// the node's text; the message goes to the node's log only (#608,
/// [`crate::connect::server_error`]).
fn sql_error(body: &[u8]) -> Result<SqlError, ReadError> {
    let mut r = Reader::new(body);
    let code = r.u16()?;
    let mut sqlstate = String::from("HY000");
    if r.buf.get(r.pos) == Some(&b'#') {
        r.take(1)?;
        sqlstate = String::from_utf8_lossy(r.take(5)?).into_owned();
    }
    // Whole, up to a control packet's bound (an error in a row stream can
    // be as long as the call's cap, and each byte not UTF-8 becomes three):
    // the password is replaced in it before it is cut for the log
    // (`SqlError::redact`), never after.
    let rest = r.rest();
    let message = String::from_utf8_lossy(&rest[..rest.len().min(MAX_CONTROL)]).into_owned();
    Ok(SqlError::mysql(code, &sqlstate, message))
}

/// An OK packet (after its `0x00`): rows matched, the id generated, the
/// status.
fn ok_packet(body: &[u8]) -> Result<(Changed, u16), ReadError> {
    let mut r = Reader::new(body);
    let rows = r.lenenc()?;
    let id = r.lenenc()?;
    let status = r.u16()?;
    Ok((
        Changed {
            rows,
            last_insert_id: (id != 0).then_some(id),
        },
        status,
    ))
}

/// Whether a packet is an EOF packet (the end of column definitions or of
/// rows): `0xfe` and short, which no row can be.
fn is_eof(packet: &[u8]) -> bool {
    packet.first() == Some(&0xfe) && packet.len() < 9
}

/// An EOF packet's status.
fn eof_status(packet: &[u8]) -> Result<u16, ReadError> {
    let mut r = Reader::new(packet.get(1..).ok_or(ReadError::Protocol)?);
    let _warnings = r.u16()?;
    r.u16()
}

/// A column's definition (`Protocol::ColumnDefinition41`).
fn column(packet: &[u8]) -> Result<(Column, u16), ReadError> {
    let mut r = Reader::new(packet);
    for _ in 0..4 {
        // catalog, schema, table, original table
        r.lenenc_bytes()?;
    }
    let name = utf8(r.lenenc_bytes()?)?;
    r.lenenc_bytes()?; // original name
    if r.lenenc()? < 0x0c {
        return Err(ReadError::Protocol);
    }
    let charset = r.u16()?;
    let _length = r.u32()?;
    let type_code = r.u8()?;
    let flags = r.u16()?;
    Ok((
        Column {
            name,
            type_code,
            flags,
        },
        charset,
    ))
}

/// Text the session sends as UTF-8 (`utf8mb4`): anything else is a
/// protocol error, never a lossy copy that could grow past its charge.
fn utf8(b: &[u8]) -> Result<String, ReadError> {
    String::from_utf8(b.to_vec()).map_err(|_| ReadError::Protocol)
}

/// A `TIME`'s fraction: `.25`, `.000001`, or nothing.
fn fraction(micros: u32) -> String {
    if micros == 0 {
        return String::new();
    }
    let digits = format!(".{micros:06}");
    digits.trim_end_matches('0').to_owned()
}

/// A `DATE`, `DATETIME` or `TIMESTAMP` in the binary protocol.
fn date_time(r: &mut Reader<'_>, with_time: bool) -> Result<String, ReadError> {
    let len = r.u8()?;
    let (mut year, mut month, mut day) = (0u16, 0u8, 0u8);
    let (mut hour, mut minute, mut second, mut micros) = (0u8, 0u8, 0u8, 0u32);
    match len {
        0 => {}
        4 | 7 | 11 => {
            year = r.u16()?;
            month = r.u8()?;
            day = r.u8()?;
            if len >= 7 {
                hour = r.u8()?;
                minute = r.u8()?;
                second = r.u8()?;
            }
            if len == 11 {
                micros = r.u32()?;
            }
        }
        _ => return Err(ReadError::Protocol),
    }
    if micros > 999_999 {
        return Err(ReadError::Protocol);
    }
    let date = format!("{year:04}-{month:02}-{day:02}");
    Ok(if with_time {
        format!(
            "{date}T{hour:02}:{minute:02}:{second:02}{}",
            fraction(micros)
        )
    } else {
        date
    })
}

/// A `TIME` in the binary protocol: a duration, which may be negative and
/// pass 24 hours.
fn time(r: &mut Reader<'_>) -> Result<String, ReadError> {
    let len = r.u8()?;
    let (mut negative, mut days, mut hour, mut minute, mut second, mut micros) =
        (false, 0u32, 0u8, 0u8, 0u8, 0u32);
    match len {
        0 => {}
        8 | 12 => {
            negative = r.u8()? == 1;
            days = r.u32()?;
            hour = r.u8()?;
            minute = r.u8()?;
            second = r.u8()?;
            if len == 12 {
                micros = r.u32()?;
            }
        }
        _ => return Err(ReadError::Protocol),
    }
    if micros > 999_999 || days > 34 {
        return Err(ReadError::Protocol);
    }
    let hours = days * 24 + u32::from(hour);
    Ok(format!(
        "{}{hours:02}:{minute:02}:{second:02}{}",
        if negative { "-" } else { "" },
        fraction(micros)
    ))
}

/// One value of a binary row, by its column's type.
fn value(r: &mut Reader<'_>, column: &Column, charset: u16) -> Result<Value, ReadError> {
    let unsigned = column.flags & UNSIGNED != 0;
    let int = |v: i64, u: u64| {
        if unsigned {
            Value::Uint64(u)
        } else {
            Value::Int64(v)
        }
    };
    let text = utf8;
    Ok(match column.type_code {
        // TINY
        1 => {
            let b = r.u8()?;
            int(i64::from(b as i8), u64::from(b))
        }
        // SHORT, YEAR
        2 | 13 => {
            let b = r.u16()?;
            int(i64::from(b as i16), u64::from(b))
        }
        // LONG, INT24
        3 | 9 => {
            let b = r.u32()?;
            int(i64::from(b as i32), u64::from(b))
        }
        // LONGLONG
        8 => {
            let b = r.u64()?;
            int(b as i64, b)
        }
        4 => Value::Float32(f32::from_le_bytes(
            r.take(4)?.try_into().map_err(|_| ReadError::Protocol)?,
        )),
        5 => Value::Float64(f64::from_le_bytes(
            r.take(8)?.try_into().map_err(|_| ReadError::Protocol)?,
        )),
        6 => Value::Null,
        // DECIMAL, NEWDECIMAL
        0 | 246 => Value::Decimal(text(r.lenenc_bytes()?)?),
        // DATE, NEWDATE
        10 | 14 => Value::Date(date_time(r, false)?),
        // TIMESTAMP, DATETIME
        7 | 12 => Value::Datetime(date_time(r, true)?),
        11 => Value::Time(time(r)?),
        245 => Value::Json(text(r.lenenc_bytes()?)?),
        // VARCHAR, ENUM, SET, the BLOBs and TEXTs, VAR_STRING, STRING
        15 | 247..=252 | 253 | 254 => {
            let b = r.lenenc_bytes()?;
            if charset == BINARY {
                Value::Bytes(b.to_vec())
            } else {
                Value::Text(text(b)?)
            }
        }
        // BIT, GEOMETRY, and MySQL 9's VECTOR (packed 32-bit floats)
        16 | 242 | 255 => Value::Bytes(r.lenenc_bytes()?.to_vec()),
        _ => return Err(ReadError::Protocol),
    })
}

/// A binary row (`0x00`, the NULL bitmap, the values).
fn row(packet: &[u8], columns: &[(Column, u16)]) -> Result<Vec<Value>, ReadError> {
    let mut r = Reader::new(packet);
    if r.u8()? != 0 {
        return Err(ReadError::Protocol);
    }
    let bitmap = r.take((columns.len() + 7 + 2) / 8)?;
    let mut values = Vec::with_capacity(columns.len());
    for (i, (column, charset)) in columns.iter().enumerate() {
        let bit = i + 2;
        if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
            values.push(Value::Null);
        } else {
            values.push(value(&mut r, column, *charset)?);
        }
    }
    if !r.is_empty() {
        return Err(ReadError::Protocol);
    }
    Ok(values)
}

/// A parameter's type and its value, for `COM_STMT_EXECUTE`.
fn parameter(v: &Value, types: &mut Vec<u8>, values: &mut Vec<u8>) {
    let (code, unsigned) = match v {
        Value::Null => (6u8, false),
        Value::Int64(n) => {
            values.extend_from_slice(&n.to_le_bytes());
            (8, false)
        }
        Value::Uint64(n) => {
            values.extend_from_slice(&n.to_le_bytes());
            (8, true)
        }
        Value::Float32(n) => {
            values.extend_from_slice(&n.to_le_bytes());
            (4, false)
        }
        Value::Float64(n) => {
            values.extend_from_slice(&n.to_le_bytes());
            (5, false)
        }
        Value::Decimal(s) => {
            put_lenenc_bytes(values, s.as_bytes());
            (246, false)
        }
        // A BLOB parameter is read as bytes, whatever the session's
        // character set.
        Value::Bytes(b) => {
            put_lenenc_bytes(values, b);
            (252, false)
        }
        // Text, and the rest as their text, which the server converts to
        // the column's type.
        Value::Text(s) | Value::Json(s) | Value::Date(s) | Value::Time(s) | Value::Datetime(s) => {
            put_lenenc_bytes(values, s.as_bytes());
            (253, false)
        }
    };
    types.push(code);
    types.push(if unsigned { 0x80 } else { 0 });
}

/// `COM_STMT_EXECUTE`'s body for statement `id`.
fn execute_body(id: u32, params: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + params.len() * 12);
    out.extend_from_slice(&id.to_le_bytes());
    out.push(0); // no cursor
    out.extend_from_slice(&1u32.to_le_bytes()); // one iteration
    if !params.is_empty() {
        let mut nulls = vec![0u8; params.len().div_ceil(8)];
        for (i, p) in params.iter().enumerate() {
            if matches!(p, Value::Null) {
                nulls[i / 8] |= 1 << (i % 8);
            }
        }
        out.extend_from_slice(&nulls);
        out.push(1); // types follow
        let mut types = Vec::with_capacity(params.len() * 2);
        let mut values = Vec::new();
        for p in params {
            parameter(p, &mut types, &mut values);
        }
        out.extend_from_slice(&types);
        out.extend_from_slice(&values);
    }
    out
}

/// What reading a statement's answer gave: the outcome, or the server's
/// error, which leaves the connection ready for the next command.
/// With the server's status after it (whether a transaction is open).
type Answered = Result<(Outcome, u16), SqlError>;

/// Wraps `tcp` in TLS, verified against `name`.
async fn tls(
    tcp: Box<dyn Io>,
    config: &Arc<rustls::ClientConfig>,
    name: &rustls::pki_types::ServerName<'static>,
) -> Result<Box<dyn Io>, ConnectFailure> {
    let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
        .connect(name.clone(), tcp)
        .await
        .map_err(|_| ConnectFailure::Tls)?;
    Ok(Box::new(stream))
}

impl Conn {
    /// Opens a session on `tcp`: the server's greeting, TLS unless the
    /// route is plain, authentication, then the session's settings and,
    /// over several hosts, the server's role.
    pub(in crate::connect) async fn start(
        tcp: Box<dyn Io>,
        route: Route,
        startup: Startup,
    ) -> Result<Self, ConnectFailure> {
        let mut conn = Self::login(tcp, route, startup).await?;
        let mut out = Vec::new();
        conn.settings(&mut out)
            .map_err(|_| ConnectFailure::Failed)?;
        // The session's whole id, in the same round trip (#608, item 3).
        command(&mut out, COM_QUERY, b"SELECT CONNECTION_ID()")
            .map_err(|_| ConnectFailure::Failed)?;
        let probe = startup.probe;
        if probe {
            let sql = match conn.flavor {
                Flavor::Mysql => "SELECT @@global.read_only, @@global.super_read_only",
                // MariaDB has no `super_read_only`.
                Flavor::Mariadb => "SELECT @@global.read_only, 0",
            };
            command(&mut out, COM_QUERY, sql.as_bytes()).map_err(|_| ConnectFailure::Failed)?;
        }
        conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
        if !conn.settings_done().await {
            return Err(ConnectFailure::Failed);
        }
        // An error keeps the handshake's id (exact below 2^32); an answer
        // that is not one number fails the session. Behind a proxy the
        // answer can be another session's id: it is taken only if its low
        // 32 bits are the handshake's, the one case it widens.
        if let Some(id) = conn.read_id().await.map_err(|_| ConnectFailure::Failed)? {
            if id & u64::from(u32::MAX) == conn.thread {
                conn.thread = id;
            } else {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    tracing::warn!(
                        "a MySQL session's CONNECTION_ID() is not its handshake's id (a \
                         proxy?): KILL QUERY uses the handshake's"
                    );
                }
            }
        }
        if probe {
            let read_only = conn.read_role().await.map_err(|_| ConnectFailure::Failed)?;
            conn.role = Role {
                standby: Some(read_only),
                read_only: Some(read_only),
            };
        }
        Ok(conn)
    }

    /// The greeting, TLS and authentication: a session with nothing set.
    async fn login(
        tcp: Box<dyn Io>,
        route: Route,
        startup: Startup,
    ) -> Result<Self, ConnectFailure> {
        let mut conn = Self {
            io: tcp,
            seq: 0,
            route,
            thread: 0,
            flavor: Flavor::Mysql,
            startup,
            tls: false,
            role: Role::default(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
        };
        conn.seq = 0;
        let greeting = conn.read_packet(MAX_CONTROL).await.map_err(failed)?;
        if greeting.first() == Some(&0xff) {
            // Refused before the login: too many connections, a host
            // blocked.
            return Err(ConnectFailure::Failed);
        }
        let mut r = Reader::new(&greeting);
        if r.u8().map_err(failed)? != 10 {
            return Err(ConnectFailure::Failed);
        }
        let version = r.nul_terminated().map_err(failed)?;
        if version
            .windows(7)
            .any(|w| w.eq_ignore_ascii_case(b"mariadb"))
        {
            conn.flavor = Flavor::Mariadb;
        }
        conn.thread = u64::from(r.u32().map_err(failed)?);
        let mut challenge = r.take(8).map_err(failed)?.to_vec();
        r.u8().map_err(failed)?;
        let low = r.u16().map_err(failed)?;
        let _charset = r.u8().map_err(failed)?;
        let _status = r.u16().map_err(failed)?;
        let high = r.u16().map_err(failed)?;
        let caps = u32::from(low) | (u32::from(high) << 16);
        let data_len = r.u8().map_err(failed)?;
        r.take(10).map_err(failed)?;
        let needed = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
        if caps & needed != needed {
            return Err(ConnectFailure::Failed);
        }
        let more = usize::from(data_len).saturating_sub(8).max(13);
        challenge.extend_from_slice(nonce(r.take(more).map_err(failed)?));
        let plugin = String::from_utf8_lossy(r.nul_terminated().unwrap_or(b"")).into_owned();

        let mut ours = CLIENT_LONG_PASSWORD
            | CLIENT_FOUND_ROWS
            | CLIENT_LONG_FLAG
            | CLIENT_CONNECT_WITH_DB
            | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA;
        if let Some((config, name)) = conn.route.tls.clone() {
            // No TLS on offer: nothing more is sent, credentials least.
            if caps & CLIENT_SSL == 0 {
                return Err(ConnectFailure::Tls);
            }
            ours |= CLIENT_SSL;
            let mut request = Vec::with_capacity(32);
            request.extend_from_slice(&ours.to_le_bytes());
            request.extend_from_slice(&(MAX_ROW as u32).to_le_bytes());
            request.push(UTF8MB4);
            request.extend_from_slice(&[0u8; 23]);
            let mut out = Vec::new();
            frame(&mut out, conn.seq, &request).map_err(failed)?;
            conn.seq = conn.seq.wrapping_add(1);
            conn.send(&out).await.map_err(failed)?;
            let plain = std::mem::replace(&mut conn.io, Box::new(tokio::io::empty()));
            conn.io = tls(plain, &config, &name).await?;
            conn.tls = true;
        }
        // The method the server named, if this host answers it; else the
        // server's switch decides.
        let plugin = if plugin == NATIVE || plugin == CACHING_SHA2 {
            plugin
        } else {
            NATIVE.to_owned()
        };
        let login = Arc::clone(&conn.route.login);
        let answer = scramble(&plugin, &login.password, &challenge).unwrap_or_default();
        let mut response = Vec::with_capacity(64 + answer.len());
        response.extend_from_slice(&ours.to_le_bytes());
        response.extend_from_slice(&(MAX_ROW as u32).to_le_bytes());
        response.push(UTF8MB4);
        response.extend_from_slice(&[0u8; 23]);
        response.extend_from_slice(login.user.as_bytes());
        response.push(0);
        put_lenenc_bytes(&mut response, &answer);
        response.extend_from_slice(login.database.as_bytes());
        response.push(0);
        response.extend_from_slice(plugin.as_bytes());
        response.push(0);
        let mut out = Vec::new();
        frame(&mut out, conn.seq, &response).map_err(failed)?;
        conn.seq = conn.seq.wrapping_add(1);
        conn.send(&out).await.map_err(failed)?;
        conn.authenticate(plugin, &login.password).await?;
        Ok(conn)
    }

    /// Reads the server's answers to the login until it accepts or
    /// refuses it, answering at most one switch of method and the
    /// `caching_sha2_password` exchange.
    async fn authenticate(
        &mut self,
        mut plugin: String,
        password: &str,
    ) -> Result<(), ConnectFailure> {
        let mut switched = false;
        // A switch, a fast-auth answer, the password: never more answers
        // than that.
        for _ in 0..4 {
            let packet = self.read_packet(MAX_CONTROL).await.map_err(failed)?;
            match packet.first() {
                Some(0x00) => return Ok(()),
                Some(0xff) => {
                    let code = sql_error(&packet[1..]).map(|e| e.code).unwrap_or(0);
                    // Access denied (1045, 1044, 1698), a method the user
                    // cannot use (1251): the login is refused.
                    return Err(if matches!(code, 1044 | 1045 | 1251 | 1698) {
                        ConnectFailure::Auth
                    } else {
                        ConnectFailure::Failed
                    });
                }
                // A switch of method: answered only for the two this host
                // knows, and only once.
                Some(0xfe) if !switched => {
                    switched = true;
                    let mut r = Reader::new(&packet[1..]);
                    let name =
                        String::from_utf8_lossy(r.nul_terminated().map_err(failed)?).into_owned();
                    let challenge = nonce(r.rest()).to_vec();
                    let Some(answer) = scramble(&name, password, &challenge) else {
                        return Err(ConnectFailure::AuthMethod);
                    };
                    plugin = name;
                    let mut out = Vec::new();
                    frame(&mut out, self.seq, &answer).map_err(failed)?;
                    self.seq = self.seq.wrapping_add(1);
                    self.send(&out).await.map_err(failed)?;
                }
                // `caching_sha2_password`: the server's cache took the
                // scramble (3, the OK follows), or it asks for the password
                // itself (4).
                Some(0x01) if plugin == CACHING_SHA2 => match packet.get(1) {
                    Some(3) => {}
                    Some(4) if self.tls => {
                        let mut clear = password.as_bytes().to_vec();
                        clear.push(0);
                        let mut out = Vec::new();
                        frame(&mut out, self.seq, &clear).map_err(failed)?;
                        self.seq = self.seq.wrapping_add(1);
                        self.send(&out).await.map_err(failed)?;
                    }
                    // The full exchange sends the password: over TLS only.
                    // The pool logs why, once per change of cause.
                    Some(4) => return Err(ConnectFailure::AuthNeedsTls),
                    _ => return Err(ConnectFailure::Failed),
                },
                _ => return Err(ConnectFailure::Failed),
            }
        }
        Err(ConnectFailure::Failed)
    }

    /// The session's settings, as statements after a reset: UTF-8, UTC,
    /// the server-side timeout, and read-only for a `read-only` binding.
    fn settings(&self, out: &mut Vec<u8>) -> Result<(), ReadError> {
        let ms = self.startup.server_timeout_ms;
        let set = match self.flavor {
            Flavor::Mysql => {
                format!(
                    "SET NAMES utf8mb4, autocommit = 1, time_zone = '+00:00', max_execution_time = {ms}"
                )
            }
            Flavor::Mariadb => format!(
                "SET NAMES utf8mb4, autocommit = 1, time_zone = '+00:00', \
                 max_statement_time = {}.{:03}",
                ms / 1000,
                ms % 1000
            ),
        };
        command(out, COM_QUERY, set.as_bytes())?;
        if self.startup.read_only {
            command(out, COM_QUERY, b"SET SESSION TRANSACTION READ ONLY")?;
        }
        Ok(())
    }

    /// Reads the settings' answers: whether every one was taken.
    async fn settings_done(&mut self) -> bool {
        let count = if self.startup.read_only { 2 } else { 1 };
        for _ in 0..count {
            if !matches!(self.read_ok().await, Ok(Ok(_))) {
                return false;
            }
        }
        true
    }

    /// The reset after a call, and the settings again.
    fn reset(&self, out: &mut Vec<u8>) -> Result<(), ReadError> {
        command(out, COM_RESET_CONNECTION, &[])?;
        self.settings(out)
    }

    /// Reads the reset's answers: whether the session is back to its
    /// startup state.
    async fn reset_done(&mut self) -> bool {
        matches!(self.read_ok().await, Ok(Ok(_))) && self.settings_done().await
    }

    /// `CONNECTION_ID()`'s answer: the id, or `None` if the server answered
    /// an error. A text result of one column and one row of decimal
    /// digits, else a protocol error.
    async fn read_id(&mut self) -> Result<Option<u64>, ReadError> {
        self.seq = 1;
        let head = self.read_packet(MAX_CONTROL).await?;
        if head.first() == Some(&0xff) {
            return Ok(None);
        }
        if Reader::new(&head).lenenc()? != 1 {
            return Err(ReadError::Protocol);
        }
        self.read_packet(MAX_CONTROL).await?;
        if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
            return Err(ReadError::Protocol);
        }
        let row = self.read_packet(MAX_CONTROL).await?;
        let mut r = Reader::new(&row);
        let digits = r.lenenc_bytes()?;
        if !r.is_empty() || digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(ReadError::Protocol);
        }
        let id = std::str::from_utf8(digits)
            .ok()
            .and_then(|d| d.parse().ok())
            .ok_or(ReadError::Protocol)?;
        if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
            return Err(ReadError::Protocol);
        }
        Ok(Some(id))
    }

    /// The role probe's one text row: whether the server takes no writes.
    async fn read_role(&mut self) -> Result<bool, ReadError> {
        self.seq = 1;
        let head = self.read_packet(MAX_CONTROL).await?;
        let mut r = Reader::new(&head);
        if r.lenenc()? != 2 {
            return Err(ReadError::Protocol);
        }
        for _ in 0..2 {
            self.read_packet(MAX_CONTROL).await?;
        }
        if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
            return Err(ReadError::Protocol);
        }
        let row = self.read_packet(MAX_CONTROL).await?;
        let mut r = Reader::new(&row);
        let mut read_only = false;
        for _ in 0..2 {
            let v = r.lenenc_bytes()?;
            read_only |= v != b"0";
        }
        if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
            return Err(ReadError::Protocol);
        }
        Ok(read_only)
    }

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    /// Reads one packet whose body is at most `limit` bytes: its header,
    /// checked (its sequence number, its length against `limit`, never a
    /// split packet), then its body. Nothing past it is read.
    async fn read_packet(&mut self, limit: usize) -> Result<Vec<u8>, ReadError> {
        let mut header = [0u8; 4];
        self.io.read_exact(&mut header).await?;
        let len = usize::try_from(u32::from_le_bytes([header[0], header[1], header[2], 0]))
            .map_err(|_| ReadError::Protocol)?;
        if header[3] != self.seq {
            return Err(ReadError::Protocol);
        }
        self.seq = self.seq.wrapping_add(1);
        if len > limit || len >= MAX_ROW {
            return Err(ReadError::TooLarge);
        }
        let mut body = vec![0u8; len];
        self.io.read_exact(&mut body).await?;
        Ok(body)
    }

    /// Reads an OK or an ERR packet, the answer to a command that returns
    /// no rows (its sequence starts at 1).
    async fn read_ok(&mut self) -> Result<Result<(Changed, u16), SqlError>, ReadError> {
        self.seq = 1;
        let packet = self.read_packet(MAX_CONTROL).await?;
        match packet.first() {
            Some(0x00) => Ok(Ok(ok_packet(&packet[1..])?)),
            Some(0xff) => Ok(Err(sql_error(&packet[1..])?)),
            _ => Err(ReadError::Protocol),
        }
    }

    /// Whether the connection can be handed out again: nothing unread is
    /// waiting and the server has not closed it.
    pub(in crate::connect) fn is_clean(&mut self) -> bool {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut byte = [0u8; 1];
        let mut read = tokio::io::ReadBuf::new(&mut byte);
        matches!(
            std::pin::Pin::new(&mut self.io).poll_read(&mut cx, &mut read),
            std::task::Poll::Pending
        )
    }

    /// Prepares `sql`: the statement's id and parameter count, or the
    /// server's error. Nothing of the statement runs.
    async fn prepare(
        &mut self,
        sql: &str,
        budget: &mut Budget,
    ) -> Result<Result<(u32, usize), SqlError>, ReadError> {
        let mut out = Vec::new();
        command(&mut out, COM_STMT_PREPARE, sql.as_bytes())?;
        self.send(&out).await?;
        self.seq = 1;
        let packet = self.read_packet(MAX_CONTROL).await?;
        match packet.first() {
            Some(0x00) => {}
            Some(0xff) => return Ok(Err(sql_error(&packet[1..])?)),
            _ => return Err(ReadError::Protocol),
        }
        let mut r = Reader::new(&packet[1..]);
        let id = r.u32()?;
        let columns = usize::from(r.u16()?);
        let params = usize::from(r.u16()?);
        if columns > MAX_COLUMNS {
            return Err(ReadError::Protocol);
        }
        // The definitions of the parameters and of the columns, each list
        // ended by an EOF packet: read and dropped (the execution sends
        // the columns again).
        for count in [params, columns] {
            if count == 0 {
                continue;
            }
            for _ in 0..count {
                let packet = self.read_packet(MAX_CONTROL).await?;
                budget.charge(packet.len())?;
                if is_eof(&packet) {
                    return Err(ReadError::Protocol);
                }
            }
            if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
                return Err(ReadError::Protocol);
            }
        }
        Ok(Ok((id, params)))
    }

    /// Reads one execution's answer under `budget`: an OK, an error, or
    /// rows. `keep`: the rows are answered (`query`), else only counted.
    async fn read_result(
        &mut self,
        budget: &mut Budget,
        keep: bool,
    ) -> Result<Answered, ReadError> {
        self.seq = 1;
        let head = self.read_packet(MAX_CONTROL).await?;
        let count = match head.first() {
            Some(0x00) => {
                let (changed, status) = ok_packet(&head[1..])?;
                if status & MORE_RESULTS != 0 {
                    return Err(ReadError::Protocol);
                }
                let outcome = if keep {
                    Outcome::Rows(Rows {
                        columns: Vec::new(),
                        values: Vec::new(),
                    })
                } else {
                    Outcome::Changed(changed)
                };
                return Ok(Ok((outcome, status)));
            }
            Some(0xff) => {
                budget.charge(head.len())?;
                return Ok(Err(sql_error(&head[1..])?));
            }
            // `LOCAL INFILE`, never asked for.
            Some(0xfb) => return Err(ReadError::Protocol),
            _ => Reader::new(&head).lenenc()?,
        };
        let count = usize::try_from(count)
            .ok()
            .filter(|c| (1..=MAX_COLUMNS).contains(c))
            .ok_or(ReadError::Protocol)?;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let packet = self.read_packet(MAX_CONTROL).await?;
            budget.charge(packet.len())?;
            columns.push(column(&packet)?);
        }
        if !is_eof(&self.read_packet(MAX_CONTROL).await?) {
            return Err(ReadError::Protocol);
        }
        let mut values = Vec::new();
        let mut matched = 0u64;
        // What a row costs the node once decoded, however few bytes it took
        // on the wire (a NULL is one bit there, a whole value here).
        let decoded = columns.len().saturating_mul(std::mem::size_of::<Value>());
        let status = loop {
            let packet = self.read_packet(budget.next_limit()).await?;
            if is_eof(&packet) {
                let status = eof_status(&packet)?;
                if status & MORE_RESULTS != 0 {
                    return Err(ReadError::Protocol);
                }
                break status;
            }
            if packet.first() == Some(&0xff) {
                budget.charge(packet.len())?;
                return Ok(Err(sql_error(&packet[1..])?));
            }
            budget.row(packet.len().max(decoded))?;
            let row = row(&packet, &columns)?;
            matched += 1;
            if keep {
                values.push(row);
            }
        };
        let outcome = if keep {
            Outcome::Rows(Rows {
                columns: columns.into_iter().map(|(c, _)| c).collect(),
                values,
            })
        } else {
            Outcome::Changed(Changed {
                rows: matched,
                last_insert_id: None,
            })
        };
        Ok(Ok((outcome, status)))
    }

    /// Prepares and runs one statement, under `budget`. `then` is sent in
    /// the execution's round trip, after it (the reset, a `COMMIT`); its
    /// answers are the caller's to read. `sent` is set before the prepare
    /// is written (a prepare can wait on the server, for a lock: given up
    /// on, it is ended as an execution is), `executed` once the execution
    /// and `then` left.
    async fn statement(
        &mut self,
        statement: &Statement,
        budget: &mut Budget,
        then: &[u8],
        sent: &mut bool,
        executed: &mut bool,
    ) -> Result<Result<Answered, Failure>, ReadError> {
        *sent = true;
        let (id, params) = match self.prepare(&statement.sql, budget).await? {
            Ok(prepared) => prepared,
            Err(e) => return Ok(Ok(Err(e))),
        };
        let mut out = Vec::new();
        if params != statement.params.len() {
            command(&mut out, COM_STMT_CLOSE, &id.to_le_bytes())?;
            self.send(&out).await?;
            return Ok(Err(Failure::NotAllowed(format!(
                "the statement has {params} parameters, and {} were given",
                statement.params.len()
            ))));
        }
        command(
            &mut out,
            COM_STMT_EXECUTE,
            &execute_body(id, &statement.params),
        )?;
        command(&mut out, COM_STMT_CLOSE, &id.to_le_bytes())?;
        out.extend_from_slice(then);
        *executed = true;
        self.send(&out).await?;
        Ok(Ok(self.read_result(budget, statement.rows).await?))
    }

    /// Runs one statement and resets the session.
    ///
    /// `Ok((answer, reusable))`: the statement's outcome or its error, and
    /// whether the connection may go back to the pool (the reset
    /// succeeded). `sent` is set before the prepare is written, `executed`
    /// (false when called) before the execution is: a connection that
    /// breaks before it ran nothing of the statement.
    pub(in crate::connect) async fn run_one(
        &mut self,
        statement: &Statement,
        caps: (u64, u64),
        sent: &mut bool,
        executed: &mut bool,
    ) -> Result<(Result<Outcome, Failure>, bool), ReadError> {
        let mut budget = Budget::new(caps.0, caps.1);
        let mut reset = Vec::new();
        self.reset(&mut reset)?;
        let answer = match self
            .statement(statement, &mut budget, &reset, sent, executed)
            .await?
        {
            Ok(answer) => answer,
            // Refused after the prepare: nothing ran, and nothing was reset.
            Err(f) => return Ok((Err(f), true)),
        };
        // The prepare refused: nothing ran, and no reset was sent.
        if !*executed {
            return Ok((answer.map(|(o, _)| o).map_err(Failure::Mysql), true));
        }
        let answer = answer
            .map_err(Failure::Mysql)
            .and_then(|(outcome, status)| {
                // A transaction left open (a server whose autocommit is off
                // despite the session's setting, a procedure that opened one):
                // the reset rolls back what the statement did.
                if status & IN_TRANS == 0 {
                    Ok(outcome)
                } else {
                    Err(Failure::Unknown(
                        "the statement left a transaction open, which the reset rolls back".into(),
                    ))
                }
            });
        let refused = match &answer {
            Err(Failure::Mysql(e)) => self.refused_a_write(e),
            _ => false,
        };
        let reusable = self.reset_done().await && !refused;
        Ok((answer, reusable))
    }

    /// Runs several statements in one transaction, each read under the
    /// caps, and only then `COMMIT`, with the reset in its round trip.
    ///
    /// `Ok(Err(..))` is the first error: nothing more is sent, the
    /// transaction is not committed, and the connection is not reused
    /// (closed, the server rolls back). `sent` is set before a statement's
    /// prepare is written, `executed` before its execution is, and
    /// `committing` once the `COMMIT` may have left.
    pub(in crate::connect) async fn run_batch(
        &mut self,
        statements: &[Statement],
        caps: (u64, u64),
        (sent, executed): (&mut bool, &mut bool),
        committing: &mut bool,
    ) -> Result<(Result<Vec<Outcome>, Failure>, bool), ReadError> {
        let mut out = Vec::new();
        command(&mut out, COM_QUERY, b"START TRANSACTION")?;
        self.send(&out).await?;
        match self.read_ok().await? {
            Err(e) => return Ok((Err(Failure::Mysql(e)), false)),
            Ok((_, status)) if status & IN_TRANS == 0 => return Err(ReadError::Protocol),
            Ok(_) => {}
        }
        let mut budget = Budget::new(caps.0, caps.1);
        let mut outcomes = Vec::with_capacity(statements.len());
        for (i, statement) in statements.iter().enumerate() {
            match self
                .statement(statement, &mut budget, &[], sent, executed)
                .await?
            {
                // The transaction ended under the batch (a procedure that
                // commits, a statement MySQL commits on its own that the
                // check let through): what ran before may be kept, and
                // nothing more is sent.
                Ok(Ok((_, status))) if status & IN_TRANS == 0 => {
                    return Ok((
                        Err(Failure::Unknown(format!(
                            "statement {i} ended the batch's transaction: what ran before it may \
                             have been kept"
                        ))),
                        false,
                    ));
                }
                Ok(Ok((outcome, _))) => outcomes.push(outcome),
                Ok(Err(mut e)) => {
                    e.set_statement(u32::try_from(i).ok());
                    self.refused_a_write(&e);
                    return Ok((Err(Failure::Mysql(e)), false));
                }
                Err(f) => return Ok((Err(f), false)),
            }
        }
        let mut out = Vec::new();
        command(&mut out, COM_QUERY, b"COMMIT")?;
        self.reset(&mut out)?;
        *committing = true;
        self.send(&out).await?;
        // From here the batch may be kept: a failure to read the answer is
        // a broken connection, which the caller reports as an unknown
        // outcome, never `too-large`.
        match self.read_ok().await {
            Ok(Ok(_)) => {
                let reusable = self.reset_done().await;
                Ok((Ok(outcomes), reusable))
            }
            // Not committed: rolled back.
            Ok(Err(e)) => {
                let reusable = self.reset_done().await && !self.refused_a_write(&e);
                Ok((Err(Failure::Mysql(e)), reusable))
            }
            Err(_) => Err(ReadError::Broken),
        }
    }

    /// Whether `e` answers a write the server refused as read-only on a
    /// binding that writes, so that the connection must not be reused: the
    /// server no longer takes writes (a failover, a demotion). The role
    /// records it, so over several hosts the choice of hosts closes this
    /// host's idle connections and goes through the hosts again.
    fn refused_a_write(&mut self, e: &SqlError) -> bool {
        let refused = !self.startup.read_only && read_only_error(e);
        if refused {
            self.role = Role {
                standby: Some(true),
                read_only: Some(true),
            };
        }
        refused && !self.startup.probe
    }

    /// A connection whose role a test sets, for the choice of hosts' tests.
    #[cfg(test)]
    pub(in crate::connect) fn with_role(role: Role) -> Self {
        Self {
            io: Box::new(tokio::io::empty()),
            seq: 0,
            route: Route {
                addr: Checked::under(
                    &crate::connect::ConnectPolicy::default(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], 3306)),
                    true,
                ),
                tls: None,
                login: Arc::new(Login {
                    user: String::new(),
                    password: String::new(),
                    database: String::new(),
                }),
            },
            thread: 0,
            flavor: Flavor::Mysql,
            startup: Startup::default(),
            tls: false,
            role,
            idle_since: tokio::time::Instant::now(),
            socket: None,
        }
    }
}

/// Ends the statement session `thread` runs with `KILL QUERY`, on a new
/// session to the same checked address, dialled through the policy again,
/// with the same TLS and login, and
/// waits for its answer: what tells the pool the kill was answered. `KILL
/// QUERY` ends the statement, not the session (closed already).
pub(in crate::connect) async fn kill(route: &Route, thread: u64) -> bool {
    let Ok(tcp) = route.addr.dial().await else {
        return false;
    };
    // Every write checks the address again (#627): a revocation since the
    // socket opened stops the login, which carries the password.
    let (tcp, _) = super::super::policy::Gated::new(tcp, &route.addr);
    let Ok(mut conn) = Conn::login(Box::new(tcp), route.clone(), Startup::default()).await else {
        return false;
    };
    let mut out = Vec::new();
    if command(
        &mut out,
        COM_QUERY,
        format!("KILL QUERY {thread}").as_bytes(),
    )
    .is_err()
        || conn.send(&out).await.is_err()
    {
        return false;
    }
    // An error (no such thread: the statement and its session had ended)
    // is an answer too.
    let answered = match conn.read_ok().await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) => e.code == 1094,
        Err(_) => false,
    };
    let mut out = Vec::new();
    if command(&mut out, COM_QUIT, &[]).is_ok() {
        let _ = conn.send(&out).await;
    }
    answered
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;
    use tokio::io::DuplexStream;

    const PASSWORD: &str = "k2-s3cret-pw";
    const NONCE: [u8; 20] = *b"abcdefghijklmnopqrst";

    #[tokio::test]
    async fn a_kill_goes_only_where_the_policy_allows() {
        // #597: `KILL QUERY`'s session is dialled through the policy; under
        // one that does not allow the server's address, nothing reaches it
        // (and its login, with the binding's password, is never sent).
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let mut r = route(false);
        r.addr = Checked::under(&crate::connect::ConnectPolicy::default(), addr, true);
        assert!(!kill(&r, 7).await);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), l.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_kill_session_revoked_before_its_login_sends_none() {
        // #627: `KILL QUERY`'s session opened, then the binding's list
        // changed before the server's greeting came: the login (with the
        // binding's password) is never written.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let policy = crate::connect::ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
            .scoped("main", &[]);
        let mut r = route(false);
        r.addr = Checked::under(&policy, addr, true);
        let killing = tokio::spawn(async move { kill(&r, 7).await });
        let (mut server, _) = l.accept().await.unwrap();
        policy.revoke();
        write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
        let mut got = Vec::new();
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            server.read_to_end(&mut got),
        )
        .await;
        assert!(got.is_empty(), "the login was written: {} bytes", got.len());
        assert!(!killing.await.unwrap());
    }

    fn route(tls: bool) -> Route {
        let tls = tls.then(|| {
            use rustls::pki_types::pem::PemObject as _;
            let ca = rustls::pki_types::CertificateDer::from_pem_file(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls/ca.pem"),
            )
            .unwrap();
            let policy =
                super::super::super::ConnectPolicy::allowing(Vec::new()).trusting(vec![ca]);
            (
                policy.tls_config().unwrap(),
                rustls::pki_types::ServerName::try_from("localhost".to_owned()).unwrap(),
            )
        });
        Route {
            addr: Checked::under(
                &crate::connect::ConnectPolicy::default(),
                std::net::SocketAddr::from(([127, 0, 0, 1], 3306)),
                true,
            ),
            tls,
            login: Arc::new(Login {
                user: "app".into(),
                password: PASSWORD.into(),
                database: "shop".into(),
            }),
        }
    }

    async fn write_packet(io: &mut (impl AsyncWriteExt + Unpin), seq: u8, payload: &[u8]) {
        let mut out = Vec::new();
        frame(&mut out, seq, payload).unwrap();
        io.write_all(&out).await.unwrap();
        io.flush().await.unwrap();
    }

    /// One packet, or `None` at the end of the stream.
    async fn read_packet(io: &mut (impl AsyncReadExt + Unpin)) -> Option<(u8, Vec<u8>)> {
        let mut header = [0u8; 4];
        io.read_exact(&mut header).await.ok()?;
        let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
        let mut body = vec![0u8; len];
        io.read_exact(&mut body).await.ok()?;
        Some((header[3], body))
    }

    fn greeting(plugin: &str, ssl: bool) -> Vec<u8> {
        let mut caps = CLIENT_LONG_PASSWORD
            | CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | CLIENT_TRANSACTIONS;
        if ssl {
            caps |= CLIENT_SSL;
        }
        let mut g = vec![10];
        g.extend_from_slice(b"8.4.6\0");
        g.extend_from_slice(&7u32.to_le_bytes());
        g.extend_from_slice(&NONCE[..8]);
        g.push(0);
        g.extend_from_slice(&(caps as u16).to_le_bytes());
        g.push(UTF8MB4);
        g.extend_from_slice(&2u16.to_le_bytes());
        g.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
        g.push(21);
        g.extend_from_slice(&[0u8; 10]);
        g.extend_from_slice(&NONCE[8..]);
        g.push(0);
        g.extend_from_slice(plugin.as_bytes());
        g.push(0);
        g
    }

    fn ok() -> Vec<u8> {
        vec![0, 0, 0, 2, 0, 0, 0]
    }

    /// The client's half of a pipe, as the connector's socket.
    fn pipe() -> (Box<dyn Io>, DuplexStream) {
        let (client, server) = tokio::io::duplex(1 << 16);
        (Box::new(client), server)
    }

    /// Everything the client wrote after `skip` packets, until it closed.
    async fn rest(server: &mut DuplexStream) -> Vec<u8> {
        let mut all = Vec::new();
        let _ = server.read_to_end(&mut all).await;
        all
    }

    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn the_scrambles_are_what_the_server_checks() {
        use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY as SHA1, SHA256, digest};
        // mysql_native_password: the server keeps SHA1(SHA1(password)).
        let stored = digest(&SHA1, digest(&SHA1, PASSWORD.as_bytes()).as_ref());
        let answer = native_scramble(PASSWORD, &NONCE);
        let mut ctx = ring::digest::Context::new(&SHA1);
        ctx.update(&NONCE);
        ctx.update(stored.as_ref());
        let mask = ctx.finish();
        let one: Vec<u8> = answer
            .iter()
            .zip(mask.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(digest(&SHA1, &one).as_ref(), stored.as_ref());
        // caching_sha2_password: the cache holds SHA256(SHA256(password)).
        let cached = digest(&SHA256, digest(&SHA256, PASSWORD.as_bytes()).as_ref());
        let answer = sha2_scramble(PASSWORD, &NONCE);
        let mut ctx = ring::digest::Context::new(&SHA256);
        ctx.update(cached.as_ref());
        ctx.update(&NONCE);
        let mask = ctx.finish();
        let one: Vec<u8> = answer
            .iter()
            .zip(mask.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        assert_eq!(digest(&SHA256, &one).as_ref(), cached.as_ref());
        assert!(native_scramble("", &NONCE).is_empty());
        assert!(!format!("{:?}", route(false).login).contains(PASSWORD));
    }

    #[tokio::test]
    async fn the_fast_path_logs_in_over_plain_tcp() {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            let (seq, response) = read_packet(&mut server).await.unwrap();
            assert_eq!(seq, 1);
            assert!(contains(&response, &sha2_scramble(PASSWORD, &NONCE)));
            assert!(!contains(&response, PASSWORD.as_bytes()));
            write_packet(&mut server, 2, &[1, 3]).await;
            write_packet(&mut server, 3, &ok()).await;
            server
        });
        let conn = Conn::login(client, route(false), Startup::default()).await;
        assert!(conn.is_ok());
        assert_eq!(conn.unwrap().thread, 7);
        drop(serve.await.unwrap());
    }

    /// A text result of one column and one row holding `value`, as a
    /// command's answer (sequence 1 on).
    async fn one_value(server: &mut DuplexStream, value: &[u8]) {
        write_packet(server, 1, &[1]).await;
        let mut c = Vec::new();
        for s in ["def", "", "", "", "CONNECTION_ID()", ""] {
            c.push(u8::try_from(s.len()).unwrap());
            c.extend_from_slice(s.as_bytes());
        }
        c.push(0x0c);
        c.extend_from_slice(&63u16.to_le_bytes());
        c.extend_from_slice(&21u32.to_le_bytes());
        c.push(8);
        c.extend_from_slice(&[0, 0, 0, 0, 0]);
        write_packet(server, 2, &c).await;
        write_packet(server, 3, &[0xfe, 0, 0, 2, 0]).await;
        let mut row = Vec::new();
        put_lenenc_bytes(&mut row, value);
        write_packet(server, 4, &row).await;
        write_packet(server, 5, &[0xfe, 0, 0, 2, 0]).await;
    }

    /// #608, item 3: the session's id is read with `CONNECTION_ID()` once
    /// the login is accepted, since the handshake carries only its low 32
    /// bits; `KILL QUERY` names the whole id.
    #[tokio::test]
    async fn the_session_id_is_read_whole_after_the_login() {
        const WHOLE: u64 = (1 << 32) + 7;
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            read_packet(&mut server).await.unwrap();
            write_packet(&mut server, 2, &[1, 3]).await;
            write_packet(&mut server, 3, &ok()).await;
            let (_, settings) = read_packet(&mut server).await.unwrap();
            assert!(settings[1..].starts_with(b"SET NAMES"));
            let (_, asked) = read_packet(&mut server).await.unwrap();
            assert_eq!(&asked[..], b"\x03SELECT CONNECTION_ID()");
            write_packet(&mut server, 1, &ok()).await;
            one_value(&mut server, WHOLE.to_string().as_bytes()).await;
            server
        });
        let conn = Conn::start(client, route(false), Startup::default())
            .await
            .unwrap();
        assert_eq!(conn.thread, WHOLE, "not the handshake's 7");
        drop(serve.await.unwrap());
        // An error answer keeps the handshake's id, and so does another
        // session's id (a proxy's own: its low 32 bits are not the
        // handshake's); anything else that is not one number fails the
        // session.
        let other = ((1u64 << 32) + 8).to_string().into_bytes();
        for (answer, kept) in [
            (Ok(b"\xff\x28\x04#42000no".to_vec()), Some(7)),
            (Ok(ok()), None),
            (Err(b"7; DROP".to_vec()), None),
            (Err(b"99".to_vec()), Some(7)),
            (Err(other), Some(7)),
        ] {
            let (client, mut server) = pipe();
            let serve = tokio::spawn(async move {
                write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
                read_packet(&mut server).await.unwrap();
                write_packet(&mut server, 2, &[1, 3]).await;
                write_packet(&mut server, 3, &ok()).await;
                read_packet(&mut server).await.unwrap();
                read_packet(&mut server).await.unwrap();
                write_packet(&mut server, 1, &ok()).await;
                match answer {
                    Ok(packet) => write_packet(&mut server, 1, &packet).await,
                    Err(value) => one_value(&mut server, &value).await,
                }
                server
            });
            let conn = Conn::start(client, route(false), Startup::default()).await;
            assert_eq!(conn.as_ref().ok().map(|c| c.thread), kept);
            drop(serve.await.unwrap());
        }
    }

    /// Over plain TCP, `caching_sha2_password`'s full exchange is refused:
    /// the password is never sent.
    #[tokio::test]
    async fn the_full_exchange_never_sends_the_password_over_plain_tcp() {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            let (_, response) = read_packet(&mut server).await.unwrap();
            assert!(!contains(&response, PASSWORD.as_bytes()));
            write_packet(&mut server, 2, &[1, 4]).await;
            rest(&mut server).await
        });
        let e = Conn::login(client, route(false), Startup::default())
            .await
            .err();
        assert_eq!(e, Some(ConnectFailure::AuthNeedsTls));
        let after = serve.await.unwrap();
        assert!(after.is_empty(), "nothing more sent: {after:?}");
    }

    /// A switch to any method but the two is refused before anything is
    /// sent (a cleartext password, an old password, a plugin).
    #[tokio::test]
    async fn a_switch_to_another_method_sends_nothing() {
        for plugin in [
            "mysql_clear_password",
            "mysql_old_password",
            "sha256_password",
            "client_ed25519",
        ] {
            let (client, mut server) = pipe();
            let serve = tokio::spawn(async move {
                write_packet(&mut server, 0, &greeting(NATIVE, false)).await;
                read_packet(&mut server).await.unwrap();
                let mut switch = vec![0xfe];
                switch.extend_from_slice(plugin.as_bytes());
                switch.push(0);
                switch.extend_from_slice(&NONCE);
                switch.push(0);
                write_packet(&mut server, 2, &switch).await;
                rest(&mut server).await
            });
            let e = Conn::login(client, route(false), Startup::default())
                .await
                .err();
            assert_eq!(e, Some(ConnectFailure::AuthMethod), "{plugin}");
            assert!(
                serve.await.unwrap().is_empty(),
                "{plugin}: nothing more sent"
            );
        }
    }

    /// A switch to `mysql_native_password` is answered with its scramble.
    #[tokio::test]
    async fn a_switch_to_native_is_answered() {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            read_packet(&mut server).await.unwrap();
            let fresh = *b"ABCDEFGHIJKLMNOPQRST";
            let mut switch = vec![0xfe];
            switch.extend_from_slice(NATIVE.as_bytes());
            switch.push(0);
            switch.extend_from_slice(&fresh);
            switch.push(0);
            write_packet(&mut server, 2, &switch).await;
            let (seq, answer) = read_packet(&mut server).await.unwrap();
            assert_eq!(seq, 3);
            assert_eq!(answer, native_scramble(PASSWORD, &fresh));
            write_packet(&mut server, 4, &ok()).await;
            server
        });
        assert!(
            Conn::login(client, route(false), Startup::default())
                .await
                .is_ok()
        );
        drop(serve.await.unwrap());
    }

    /// TLS asked for and not offered: nothing but the greeting's read, and
    /// no credentials.
    #[tokio::test]
    async fn no_credentials_go_to_a_server_without_tls() {
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, false)).await;
            rest(&mut server).await
        });
        let e = Conn::login(client, route(true), Startup::default())
            .await
            .err();
        assert_eq!(e, Some(ConnectFailure::Tls));
        assert!(serve.await.unwrap().is_empty());
    }

    /// Over verified TLS the full exchange sends the password, inside TLS:
    /// the clear request before the handshake carries no credentials.
    #[tokio::test]
    async fn the_full_exchange_runs_over_tls() {
        use rustls::pki_types::pem::PemObject as _;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/tls");
        let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls::pki_types::CertificateDer::pem_file_iter(dir.join("localhost.pem"))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
        let key =
            rustls::pki_types::PrivateKeyDer::from_pem_file(dir.join("localhost.key")).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let (client, mut server) = pipe();
        let serve = tokio::spawn(async move {
            write_packet(&mut server, 0, &greeting(CACHING_SHA2, true)).await;
            let (seq, request) = read_packet(&mut server).await.unwrap();
            assert_eq!((seq, request.len()), (1, 32), "the SSL request alone");
            let mut tls = acceptor.accept(server).await.unwrap();
            let (seq, response) = read_packet(&mut tls).await.unwrap();
            assert_eq!(seq, 2);
            assert!(contains(&response, b"app\0"));
            write_packet(&mut tls, 3, &[1, 4]).await;
            let (_, clear) = read_packet(&mut tls).await.unwrap();
            assert_eq!(clear, [PASSWORD.as_bytes(), &[0]].concat());
            write_packet(&mut tls, 5, &ok()).await;
            tls
        });
        let conn = Conn::login(client, route(true), Startup::default()).await;
        assert!(conn.is_ok(), "{:?}", conn.err());
        drop(serve.await.unwrap());
    }

    /// A row over the bytes left, and a packet split in several, are
    /// refused at their header, before their body is read.
    #[tokio::test]
    async fn a_packet_over_its_limit_is_refused_at_its_header() {
        for len in [1000u32, 0x00ff_ffff] {
            let (client, mut server) = pipe();
            let mut conn = Conn::with_role(Role::default());
            conn.io = client;
            tokio::spawn(async move {
                // A result of one column, then a row header too long.
                let column = {
                    let mut c = Vec::new();
                    for s in ["def", "", "", "", "n", ""] {
                        put_lenenc_bytes(&mut c, s.as_bytes());
                    }
                    c.push(0x0c);
                    c.extend_from_slice(&45u16.to_le_bytes());
                    c.extend_from_slice(&10u32.to_le_bytes());
                    c.push(253);
                    c.extend_from_slice(&0u16.to_le_bytes());
                    c.extend_from_slice(&[0, 0, 0]);
                    c
                };
                write_packet(&mut server, 1, &[1]).await;
                write_packet(&mut server, 2, &column).await;
                write_packet(&mut server, 3, &[0xfe, 0, 0, 2, 0]).await;
                let mut header = len.to_le_bytes();
                header[3] = 4;
                server.write_all(&header).await.unwrap();
                server.flush().await.unwrap();
                let _ = rest(&mut server).await;
            });
            let mut budget = Budget::new(100, 500);
            let e = conn.read_result(&mut budget, true).await.err();
            assert!(matches!(e, Some(ReadError::TooLarge)), "{len}: {e:?}");
        }
    }

    /// A row is charged what it costs once decoded, not only its bytes on
    /// the wire: 200 NULLs take 27 bytes there, 200 values here.
    #[tokio::test]
    async fn a_row_of_nulls_is_charged_as_decoded() {
        let (client, mut server) = pipe();
        let mut conn = Conn::with_role(Role::default());
        conn.io = client;
        let columns = 200usize;
        tokio::spawn(async move {
            let mut column = Vec::new();
            for s in ["def", "", "", "", "n", ""] {
                put_lenenc_bytes(&mut column, s.as_bytes());
            }
            column.push(0x0c);
            column.extend_from_slice(&45u16.to_le_bytes());
            column.extend_from_slice(&10u32.to_le_bytes());
            column.push(253);
            column.extend_from_slice(&[0, 0, 0, 0, 0]);
            let mut seq = 1;
            let mut count = Vec::new();
            put_lenenc(&mut count, columns as u64);
            write_packet(&mut server, seq, &count).await;
            for _ in 0..columns {
                seq += 1;
                write_packet(&mut server, seq, &column).await;
            }
            seq += 1;
            write_packet(&mut server, seq, &[0xfe, 0, 0, 2, 0]).await;
            let mut row = vec![0u8];
            row.extend(std::iter::repeat_n(0xffu8, (columns + 9) / 8));
            seq += 1;
            write_packet(&mut server, seq, &row).await;
            let _ = rest(&mut server).await;
        });
        // Room for the columns' definitions and the row's bytes, not for
        // 200 decoded values.
        let mut budget = Budget::new(100, 8000);
        let e = conn.read_result(&mut budget, true).await.err();
        assert!(matches!(e, Some(ReadError::TooLarge)), "{e:?}");
    }

    #[test]
    fn a_servers_error_text_never_reaches_the_guest() {
        // #608: the server reflects the password in its message and its
        // SQLSTATE; the guest gets the number, a checked SQLSTATE and the
        // node's text. The node still reads the text for `--read-only`.
        let mut body = 1062u16.to_le_bytes().to_vec();
        body.extend_from_slice(b"#23000");
        body.extend_from_slice(format!("Duplicate entry '{PASSWORD}' for key 'k'").as_bytes());
        let e = sql_error(&body).unwrap();
        assert!(e.server_text().contains(PASSWORD));
        let g = e.into_guest();
        assert_eq!((g.code, g.sqlstate.as_str()), (1062, "23000"));
        assert_eq!(
            g.message,
            "duplicate key (integrity constraint violation); the server's text is in the node's \
             log"
        );
        let mut body = 1290u16.to_le_bytes().to_vec();
        body.extend_from_slice(b"#k2-s3");
        body.extend_from_slice(b"The MySQL server is running with the --read-only option");
        let e = sql_error(&body).unwrap();
        assert!(read_only_error(&e));
        let g = e.into_guest();
        assert_eq!(g.sqlstate, "HY000", "a SQLSTATE of the server's text");
        assert!(!g.message.contains("read-only option"));
    }

    /// The message is read whole from its packet, so the password is
    /// replaced before the text is cut for the log: one across the cut is
    /// never left in part.
    #[test]
    fn a_password_across_the_cut_is_replaced_whole() {
        let bound = 4096;
        for keep in 1..PASSWORD.len() {
            let mut body = 1366u16.to_le_bytes().to_vec();
            body.extend_from_slice(b"#HY000");
            body.extend_from_slice(
                format!("{}{PASSWORD} tail", "x".repeat(bound - keep)).as_bytes(),
            );
            let mut e = sql_error(&body).unwrap();
            e.redact(PASSWORD);
            let t = e.server_text();
            assert_eq!(t.len(), bound, "{keep}");
            let masked = format!("{}<password> tail", "x".repeat(bound - keep));
            assert_eq!(t, &masked[..bound], "{keep}: {}", &t[t.len() - 20..]);
        }
    }

    /// An error in a row stream can be as long as the call's cap (8 MiB),
    /// and each byte that is not UTF-8 becomes three: the node converts at
    /// most a control packet's bound of it, and keeps 4,096 bytes once the
    /// password is replaced, which a password across the cut still is.
    #[test]
    fn a_long_error_not_utf8_stays_bounded() {
        let keep = 5;
        let mut body = 1366u16.to_le_bytes().to_vec();
        body.extend_from_slice(b"#HY000");
        body.extend_from_slice(format!("{}{PASSWORD}", "x".repeat(4096 - keep)).as_bytes());
        body.resize(body.len() + (8 << 20), 0xff);
        let mut e = sql_error(&body).unwrap();
        assert!(e.held() <= 3 * MAX_CONTROL + 3, "{}", e.held());
        e.redact(PASSWORD);
        assert_eq!(e.held(), 4096);
        let masked = format!("{}<password>", "x".repeat(4096 - keep));
        assert_eq!(e.server_text(), &masked[..4096]);
    }

    #[test]
    fn length_encoded_fields_stay_inside_their_packet() {
        // A string that says it is longer than the packet.
        let mut r = Reader::new(&[0xfc, 0xff, 0xff, b'a']);
        assert!(matches!(r.lenenc_bytes(), Err(ReadError::Protocol)));
        let mut r = Reader::new(&[0xfe, 1, 2]);
        assert!(matches!(r.lenenc(), Err(ReadError::Protocol)));
        let mut r = Reader::new(&[0xff]);
        assert!(matches!(r.lenenc(), Err(ReadError::Protocol)));
        // A row whose value overruns it.
        let column = (
            Column {
                name: "n".into(),
                type_code: 253,
                flags: 0,
            },
            45,
        );
        assert!(matches!(
            row(&[0, 0, 5, b'a'], std::slice::from_ref(&column)),
            Err(ReadError::Protocol)
        ));
        assert_eq!(
            format!(
                "{:?}",
                row(&[0, 0, 1, b'a'], std::slice::from_ref(&column)).unwrap()
            ),
            format!("{:?}", vec![Value::Text("a".into())])
        );
        // A NULL by the bitmap.
        assert_eq!(
            format!("{:?}", row(&[0, 0b100], &[column]).unwrap()),
            format!("{:?}", vec![Value::Null])
        );
    }

    #[test]
    fn a_vector_column_reads_as_bytes() {
        // #608: MySQL 9's `VECTOR` (type 242), length-encoded like a blob:
        // its bytes, not a protocol error that ends the session.
        let column = (
            Column {
                name: "v".into(),
                type_code: 242,
                flags: 0,
            },
            BINARY,
        );
        let one = 1.0f32.to_le_bytes();
        let mut packet = vec![0, 0, 4];
        packet.extend(one);
        assert_eq!(
            format!("{:?}", row(&packet, &[column]).unwrap()),
            format!("{:?}", vec![Value::Bytes(one.to_vec())])
        );
    }

    #[test]
    fn dates_and_times_read_as_the_wit_says() {
        let mut r = Reader::new(&[11, 0xea, 0x07, 11, 14, 13, 5, 0, 0x90, 0xd0, 0x03, 0]);
        assert_eq!(date_time(&mut r, true).unwrap(), "2026-11-14T13:05:00.25");
        let mut r = Reader::new(&[0]);
        assert_eq!(date_time(&mut r, false).unwrap(), "0000-00-00");
        let mut r = Reader::new(&[8, 1, 34, 0, 0, 0, 22, 59, 59]);
        assert_eq!(time(&mut r).unwrap(), "-838:59:59");
        let mut r = Reader::new(&[5, 0, 0, 0, 0, 0]);
        assert!(matches!(time(&mut r), Err(ReadError::Protocol)));
    }
}
