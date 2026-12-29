//! A narrow PostgreSQL client: the frontend and backend protocol (version
//! 3) over a socket the policy connected, with only what the connector
//! needs.
//!
//! Message framing and SCRAM come from `postgres-protocol`; the socket,
//! the authentication methods, the result format and the reads are this
//! module's, so that:
//!
//! - the caps bound what the node buffers, not only what it decodes: a
//!   message's length is read from its header and checked against the
//!   bytes left in the answer's budget before its body is read (build
//!   question 3). A data row past the row cap is refused at its header;
//! - on a plain connection only SCRAM-SHA-256 is answered: a server that
//!   asks for a cleartext or MD5 password gets nothing (build question 5);
//! - results come back as text (build question 1, see `sql.rs`);
//! - every call ends with `DISCARD ALL`, pipelined with the call's own
//!   messages, except through a pooler in transaction mode, where the next
//!   call may not get the same server session anyway;
//! - the handshake records whether the server takes writes and whether it
//!   is a standby ([`Role`]), from the startup parameters PostgreSQL 14 and
//!   later report, else from one query, so the binding's choice of host
//!   (`pg_hosts.rs`) needs no I/O of its own.

use std::io;
use std::sync::Arc;

use bytes::BytesMut;
use fallible_iterator::FallibleIterator as _;
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use wasmkeep_wit::wasmkeep::connect::postgres::{Column, Outcome, Rows, Statement, Value};

use super::PgError as SqlError;

use super::policy::{Checked, ConnectFailure};
use super::sql;

/// The most a message other than a data row or a row description may be:
/// an error, a notice, a parameter status.
const MAX_CONTROL: usize = 1 << 20;
/// The most one data row or row description may be, whatever the cap:
/// within one call's answer to an actor.
const MAX_ANSWER_MESSAGE: usize = 16 << 20;

pub(super) trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// How a connection reaches its server again for a cancel request: the
/// address it was checked for, and TLS with the same name.
#[derive(Clone)]
pub(super) struct Route {
    pub(super) addr: Checked,
    pub(super) tls: Option<(
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
}

/// What a session knows of its server's role: what libpq's
/// `target_session_attrs` judges by. Read at the handshake, and kept up to
/// date from the parameter statuses the server reports during calls
/// (PostgreSQL 14 and later report both on a change: a promotion, a
/// reload).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Role {
    /// The server is a standby (`in_hot_standby`, or
    /// `pg_is_in_recovery()`); `None` when not known.
    pub(super) standby: Option<bool>,
    /// New transactions are read-only (`default_transaction_read_only`, or
    /// `transaction_read_only` at the handshake); `None` when not known.
    /// Not recorded on a read-only binding, whose sessions set it.
    pub(super) read_only: Option<bool>,
}

impl Role {
    /// Whether the server takes writes: `Some(true)` only when it is known
    /// to be neither a standby nor read-only.
    pub(super) fn writable(self) -> Option<bool> {
        match (self.standby, self.read_only) {
            (Some(true), _) | (_, Some(true)) => Some(false),
            (Some(false), Some(false)) => Some(true),
            _ => None,
        }
    }
}

/// The query that tells a server's role when its startup parameters did
/// not: libpq's `SHOW transaction_read_only`, with whether it is a standby.
const ROLE_QUERY: &str = "SELECT pg_catalog.pg_is_in_recovery(), \
                          pg_catalog.current_setting('transaction_read_only')";

/// The statement a `read-only` binding's call starts with: the implicit
/// transaction that runs until the call's sync is read-only, whatever the
/// session's defaults (a pooler in transaction mode passes none).
const READ_ONLY_CALL: &str = "SELECT pg_catalog.set_config('transaction_read_only', 'on', true)";

/// How a session was opened, in one byte (a pooled connection stays
/// small): for a `read-only` binding (every call runs read-only), through
/// a pooler in transaction mode (no `DISCARD ALL`; the parameter statuses
/// are the pooler's, not one server's), for a binding of several hosts
/// (whose choice of hosts judges its idle connections by [`Conn::role`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Opened(u8);

impl Opened {
    const READ_ONLY: u8 = 1;
    const POOLER: u8 = 2;
    const SEVERAL: u8 = 4;

    fn of(read_only: bool, pooler: bool, several: bool) -> Self {
        let bit = |on: bool, bit: u8| if on { bit } else { 0 };
        Self(
            bit(read_only, Self::READ_ONLY)
                | bit(pooler, Self::POOLER)
                | bit(several, Self::SEVERAL),
        )
    }

    fn read_only(self) -> bool {
        self.0 & Self::READ_ONLY != 0
    }

    fn pooler(self) -> bool {
        self.0 & Self::POOLER != 0
    }

    fn several(self) -> bool {
        self.0 & Self::SEVERAL != 0
    }
}

/// One open connection, authenticated and ready for a query.
pub(super) struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
    key: Option<(i32, i32)>,
    pub(super) route: Route,
    /// The server's role as last known.
    pub(super) role: Role,
    /// How it was opened.
    opened: Opened,
    /// When it last went back to the pool.
    pub(super) idle_since: tokio::time::Instant,
    /// Its place in the node's connector sockets, held for its life.
    pub(super) socket: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// Why reading an answer stopped.
#[derive(Debug)]
pub(super) enum ReadError {
    /// The deadline passed before the next write.
    Expired,
    /// The socket broke or closed.
    Broken,
    /// The answer passed a cap: nothing more is read.
    TooLarge,
    /// The server sent what the protocol does not allow here.
    Protocol,
}

/// A ready future can be polled at or past its timeout. Check again
/// after any wait or encoding work, before marking a write as sent.
pub(super) fn before_send(end: tokio::time::Instant) -> Result<(), ReadError> {
    if tokio::time::Instant::now() >= end {
        return Err(ReadError::Expired);
    }
    Ok(())
}

impl From<io::Error> for ReadError {
    fn from(_: io::Error) -> Self {
        Self::Broken
    }
}

/// An answer's budget: rows and bytes of data rows left.
pub(super) struct Budget {
    rows_left: u64,
    bytes_left: u64,
}

impl Budget {
    pub(super) fn new(rows: u64, bytes: u64) -> Self {
        Self {
            rows_left: rows,
            bytes_left: bytes,
        }
    }
}

/// What the connection parameters are at startup: `DISCARD ALL` returns
/// to them after every call.
pub(super) struct Startup<'a> {
    pub(super) user: &'a str,
    pub(super) password: &'a str,
    pub(super) database: &'a str,
    pub(super) application_name: Option<&'a str>,
    /// `statement_timeout` and `idle_in_transaction_session_timeout`, in
    /// milliseconds (ADR 0032, section 7).
    pub(super) server_timeout_ms: u64,
    /// No TLS: only SCRAM-SHA-256 is answered.
    pub(super) plain: bool,
    /// A `read-only` binding: `default_transaction_read_only` at startup
    /// (unless through a pooler), and each call read-only.
    pub(super) read_only: bool,
    /// Through a pooler in transaction mode: only the startup parameters
    /// such a pooler passes, no `DISCARD ALL`.
    pub(super) pooler: bool,
    /// The role must be known once the session is open (the binding
    /// chooses among several hosts): asked with [`ROLE_QUERY`] when the
    /// startup parameters did not say it.
    pub(super) probe: bool,
}

/// The startup parameters of a session: everything the connector relies on
/// directly, or, through a pooler in transaction mode, only what PgBouncer
/// passes without `ignore_startup_parameters` (its tracked parameters of
/// every version: `IntervalStyle` only from 1.20, `extra_float_digits` and
/// the timeouts never). The server's own defaults stand for the rest.
fn startup_params<'a>(s: &Startup<'a>, timeout: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut params: Vec<(&str, &str)> = vec![
        ("user", s.user),
        ("database", s.database),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
    ];
    if !s.pooler {
        params.extend([
            ("IntervalStyle", "postgres"),
            ("extra_float_digits", "3"),
            ("bytea_output", "hex"),
            ("statement_timeout", timeout),
            ("idle_in_transaction_session_timeout", timeout),
        ]);
        if s.read_only {
            params.push(("default_transaction_read_only", "on"));
        }
    }
    if let Some(name) = s.application_name {
        params.push(("application_name", name));
    }
    params
}

/// Wraps `tcp` in TLS unless the connection is plain: `SSLRequest`, then
/// a handshake verified against `name` (whatever the URL's `sslmode`, but
/// `disable`, asked: `verify-full`).
pub(super) async fn secure<S: Io + 'static>(
    mut tcp: S,
    tls: Option<&(
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
) -> Result<Box<dyn Io>, ConnectFailure> {
    let Some((config, name)) = tls else {
        return Ok(Box::new(tcp));
    };
    let mut buf = BytesMut::new();
    frontend::ssl_request(&mut buf);
    tcp.write_all(&buf)
        .await
        .map_err(|_| ConnectFailure::Failed)?;
    let mut answer = [0u8; 1];
    // One byte exactly: nothing the server sends before the handshake is
    // read as part of it.
    tcp.read_exact(&mut answer)
        .await
        .map_err(|_| ConnectFailure::Failed)?;
    if answer[0] != b'S' {
        return Err(ConnectFailure::Tls);
    }
    let stream = tokio_rustls::TlsConnector::from(Arc::clone(config))
        .connect(name.clone(), tcp)
        .await
        .map_err(|_| ConnectFailure::Tls)?;
    Ok(Box::new(stream))
}

impl Conn {
    /// Starts a session on `io` and authenticates.
    pub(super) async fn start(
        io: Box<dyn Io>,
        route: Route,
        s: &Startup<'_>,
    ) -> Result<Self, ConnectFailure> {
        let mut conn = Self {
            io,
            buf: BytesMut::with_capacity(8192),
            key: None,
            route,
            role: Role::default(),
            opened: Opened::of(s.read_only, s.pooler, s.probe),
            idle_since: tokio::time::Instant::now(),
            socket: None,
        };
        let timeout = s.server_timeout_ms.to_string();
        let params = startup_params(s, &timeout);
        let mut out = BytesMut::new();
        frontend::startup_message(params.iter().copied(), &mut out)
            .map_err(|_| ConnectFailure::Failed)?;
        conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
        let mut scram: Option<ScramSha256> = None;
        // A SCRAM exchange once begun must end with the server's proof:
        // a session is not taken from a server that skipped it.
        let mut scram_proved = false;
        loop {
            let message = conn
                .read_control()
                .await
                .map_err(|_| ConnectFailure::Failed)?;
            let mut out = BytesMut::new();
            match message {
                Message::AuthenticationOk => {
                    if scram.is_some() && !scram_proved {
                        return Err(ConnectFailure::Auth);
                    }
                }
                Message::AuthenticationCleartextPassword => {
                    if s.plain {
                        return Err(ConnectFailure::Auth);
                    }
                    frontend::password_message(s.password.as_bytes(), &mut out)
                        .map_err(|_| ConnectFailure::Failed)?;
                }
                Message::AuthenticationMd5Password(body) => {
                    if s.plain {
                        return Err(ConnectFailure::Auth);
                    }
                    let hash = postgres_protocol::authentication::md5_hash(
                        s.user.as_bytes(),
                        s.password.as_bytes(),
                        body.salt(),
                    );
                    frontend::password_message(hash.as_bytes(), &mut out)
                        .map_err(|_| ConnectFailure::Failed)?;
                }
                Message::AuthenticationSasl(body) => {
                    let mut mechanisms = body.mechanisms();
                    let mut offered = false;
                    while let Some(m) = mechanisms.next().map_err(|_| ConnectFailure::Failed)? {
                        offered |= m == SCRAM_SHA_256;
                    }
                    if !offered {
                        return Err(ConnectFailure::Auth);
                    }
                    let state =
                        ScramSha256::new(s.password.as_bytes(), ChannelBinding::unsupported());
                    frontend::sasl_initial_response(SCRAM_SHA_256, state.message(), &mut out)
                        .map_err(|_| ConnectFailure::Failed)?;
                    scram = Some(state);
                }
                Message::AuthenticationSaslContinue(body) => {
                    let state = scram.as_mut().ok_or(ConnectFailure::Failed)?;
                    state
                        .update(body.data())
                        .map_err(|_| ConnectFailure::Auth)?;
                    frontend::sasl_response(state.message(), &mut out)
                        .map_err(|_| ConnectFailure::Failed)?;
                }
                Message::AuthenticationSaslFinal(body) => {
                    // Checks the server's signature: a server that does not
                    // know the password cannot pass.
                    scram
                        .as_mut()
                        .ok_or(ConnectFailure::Failed)?
                        .finish(body.data())
                        .map_err(|_| ConnectFailure::Auth)?;
                    scram_proved = true;
                }
                Message::BackendKeyData(body) => {
                    conn.key = Some((body.process_id(), body.secret_key()));
                }
                Message::ParameterStatus(_) | Message::NoticeResponse(_) => {}
                Message::ErrorResponse(body) => {
                    let code = error_code(&body);
                    return Err(if code.starts_with("28") {
                        ConnectFailure::Auth
                    } else {
                        ConnectFailure::Failed
                    });
                }
                Message::ReadyForQuery(_) => {
                    if scram.is_some() && !scram_proved {
                        return Err(ConnectFailure::Auth);
                    }
                    if s.probe && conn.role_unknown() {
                        conn.ask_role().await.map_err(|_| ConnectFailure::Failed)?;
                    }
                    return Ok(conn);
                }
                // Kerberos, GSS, SSPI: not answered.
                _ => return Err(ConnectFailure::Auth),
            }
            if !out.is_empty() {
                conn.send(&out).await.map_err(|_| ConnectFailure::Failed)?;
            }
        }
    }

    /// Whether the startup parameters left the role unknown: always
    /// through a pooler (its statuses are not one server's), else when the
    /// server did not report what the binding judges by (before 14).
    fn role_unknown(&self) -> bool {
        self.opened.pooler()
            || self.role.standby.is_none()
            || (!self.opened.read_only() && self.role.read_only.is_none())
    }

    /// Asks the server its role with [`ROLE_QUERY`]: one round trip, at
    /// the handshake only.
    async fn ask_role(&mut self) -> Result<(), ReadError> {
        let mut out = BytesMut::new();
        frontend::query(ROLE_QUERY, &mut out).map_err(|_| ReadError::Protocol)?;
        self.send(&out).await?;
        let mut answer = None;
        loop {
            match self.read_control().await? {
                Message::DataRow(body) => {
                    let buffer = body.buffer();
                    let mut ranges = body.ranges();
                    let mut field = || -> Result<&[u8], ReadError> {
                        match ranges.next().map_err(|_| ReadError::Protocol)? {
                            Some(Some(r)) => Ok(&buffer[r]),
                            _ => Err(ReadError::Protocol),
                        }
                    };
                    let standby = match field()? {
                        b"t" => true,
                        b"f" => false,
                        _ => return Err(ReadError::Protocol),
                    };
                    let read_only = match field()? {
                        b"on" => true,
                        b"off" => false,
                        _ => return Err(ReadError::Protocol),
                    };
                    answer = Some((standby, read_only));
                }
                Message::ErrorResponse(_) => return Err(ReadError::Protocol),
                Message::ReadyForQuery(body) => {
                    let (standby, read_only) = answer.ok_or(ReadError::Protocol)?;
                    if body.status() != b'I' {
                        return Err(ReadError::Protocol);
                    }
                    self.role.standby = Some(standby);
                    if !self.opened.read_only() {
                        self.role.read_only = Some(read_only);
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    /// Keeps [`Self::role`] up to date from a parameter status the server
    /// reported. Through a pooler the statuses are the pooler's: not read.
    fn note(&mut self, name: &str, value: &str) -> Result<(), ReadError> {
        if self.opened.pooler() {
            return Ok(());
        }
        let flag = match name {
            "in_hot_standby" => &mut self.role.standby,
            "default_transaction_read_only" if !self.opened.read_only() => &mut self.role.read_only,
            _ => return Ok(()),
        };
        *flag = Some(match value {
            "on" => true,
            "off" => false,
            _ => return Err(ReadError::Protocol),
        });
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    /// Whether the connection can be handed out again: nothing unread is
    /// waiting and the server has not closed it (ADR 0032, section 7: a
    /// connection is checked when it leaves the pool only by its state).
    pub(super) fn is_clean(&mut self) -> bool {
        if !self.buf.is_empty() {
            return false;
        }
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut byte = [0u8; 1];
        let mut read = tokio::io::ReadBuf::new(&mut byte);
        matches!(
            std::pin::Pin::new(&mut self.io).poll_read(&mut cx, &mut read),
            std::task::Poll::Pending
        )
    }

    /// Reads one whole message, refusing one whose body passes the limit
    /// for its tag before reading that body.
    ///
    /// Only the bytes of the message at hand are read from the socket:
    /// its five header bytes, then, once the header was checked, its body.
    /// Nothing of the next message is buffered before its own header was
    /// checked. Within an answer (`budget`), a data row or a row
    /// description is charged to the answer's bytes, and a row past the
    /// row cap is refused at its header.
    async fn read_frame(&mut self, budget: Option<&mut Budget>) -> Result<Message, ReadError> {
        while self.buf.len() < 5 {
            self.read_exactly(5).await?;
        }
        let tag = self.buf[0];
        let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]);
        if len < 4 {
            return Err(ReadError::Protocol);
        }
        let body = usize::try_from(len - 4).map_err(|_| ReadError::TooLarge)?;
        // What reaches the guest is charged to the answer: rows, their
        // description, and the server's errors.
        let charged = matches!(tag, b'D' | b'T' | b'E');
        let limit = match (&budget, charged) {
            (Some(b), true) => {
                if tag == b'D' && b.rows_left == 0 {
                    return Err(ReadError::TooLarge);
                }
                usize::try_from(b.bytes_left)
                    .unwrap_or(usize::MAX)
                    .min(MAX_ANSWER_MESSAGE)
            }
            _ => MAX_CONTROL,
        };
        if body > limit {
            // An error that cannot be read cannot tell whether the session
            // lived through it (a pooler's own error closes it, #665): the
            // call is cut mid-flight, never `too-large`, which promises
            // that nothing of a batch was kept and nothing more of a
            // statement runs.
            return Err(if tag == b'E' {
                ReadError::Broken
            } else {
                ReadError::TooLarge
            });
        }
        while self.buf.len() < 5 + body {
            self.read_exactly(5 + body).await?;
        }
        if charged && let Some(b) = budget {
            if tag == b'D' {
                b.rows_left -= 1;
            }
            b.bytes_left -= body as u64;
        }
        let mut frame = self.buf.split_to(5 + body);
        let message = Message::parse(&mut frame)
            .map_err(|_| ReadError::Protocol)?
            .ok_or(ReadError::Protocol)?;
        if let Message::ParameterStatus(status) = &message
            && let (Ok(name), Ok(value)) = (status.name(), status.value())
        {
            self.note(name, value)?;
        }
        Ok(message)
    }

    /// Reads from the socket until the buffer holds `want` bytes, never
    /// past them.
    async fn read_exactly(&mut self, want: usize) -> Result<(), ReadError> {
        let missing = want.saturating_sub(self.buf.len());
        if missing == 0 {
            return Ok(());
        }
        self.buf.reserve(missing);
        let read = (&mut self.io)
            .take(missing as u64)
            .read_buf(&mut self.buf)
            .await?;
        if read == 0 {
            return Err(ReadError::Broken);
        }
        Ok(())
    }

    async fn read_control(&mut self) -> Result<Message, ReadError> {
        self.read_frame(None).await
    }

    /// Reads up to and including `ReadyForQuery`; its status.
    async fn read_ready(&mut self) -> Result<u8, ReadError> {
        Ok(self.read_sync(None).await?.0)
    }

    /// After an error inside a batch, before `COMMIT` was sent: whether the
    /// server's session lived through it, its `ReadyForQuery` read. An
    /// error that ends the session (a `FATAL`, or a pooler's own: PgBouncer
    /// answers 08P01 "server conn crashed?" and closes, #665) is the
    /// connection cut mid-flight, `Broken`, as on a direct connection: the
    /// caller answers `unknown-outcome` with its own text, never the
    /// error, whose text is the pooler's or the server's state and not the
    /// batch's answer. Only an error the session survived is the batch's
    /// `sql` (PostgreSQL answers 08P01 itself, at `ERROR`, for a bind that
    /// does not fit its statement).
    async fn survived(&mut self) -> Result<(), ReadError> {
        self.read_ready()
            .await
            .map(|_| ())
            .map_err(|_| ReadError::Broken)
    }

    /// Reads up to and including `ReadyForQuery`: its status, and the first
    /// error the server sent on the way. The implicit transaction of a
    /// single statement commits at the sync, after its completion: a
    /// deferred constraint fails there.
    async fn read_sync(
        &mut self,
        mut budget: Option<&mut Budget>,
    ) -> Result<(u8, Option<SqlError>), ReadError> {
        let mut late = None;
        loop {
            match self.read_frame(budget.as_deref_mut()).await? {
                Message::ReadyForQuery(body) => return Ok((body.status(), late)),
                Message::ErrorResponse(body) => {
                    let e = sql_error(&body)?;
                    late.get_or_insert(e);
                }
                Message::DataRow(_) | Message::RowDescription(_) => {
                    return Err(ReadError::Protocol);
                }
                _ => {}
            }
        }
    }

    /// Reads one statement's answer (parse, bind, description, rows,
    /// completion); the server's error as `Ok(Err)`.
    async fn read_statement(
        &mut self,
        budget: &mut Budget,
        keep: bool,
    ) -> Result<Result<Outcome, SqlError>, ReadError> {
        let mut columns: Vec<Column> = Vec::new();
        let mut described = false;
        let mut values: Vec<Vec<Value>> = Vec::new();
        loop {
            match self.read_frame(Some(&mut *budget)).await? {
                Message::ParseComplete
                | Message::BindComplete
                | Message::NoData
                | Message::NoticeResponse(_)
                | Message::ParameterStatus(_)
                | Message::NotificationResponse(_) => {}
                Message::RowDescription(body) => {
                    // One description per statement, before its rows.
                    if described || !values.is_empty() {
                        return Err(ReadError::Protocol);
                    }
                    described = true;
                    let mut fields = body.fields();
                    while let Some(f) = fields.next().map_err(|_| ReadError::Protocol)? {
                        // What a column takes once decoded, charged before
                        // it is kept (its name is in the wire bytes).
                        let held = std::mem::size_of::<Column>() as u64;
                        if held > budget.bytes_left {
                            return Err(ReadError::TooLarge);
                        }
                        budget.bytes_left -= held;
                        columns.push(Column {
                            name: f.name().to_owned(),
                            type_oid: f.type_oid(),
                        });
                    }
                }
                Message::DataRow(body) => {
                    // A row has exactly the described columns.
                    let fields = body.ranges().count().map_err(|_| ReadError::Protocol)?;
                    if fields != columns.len() {
                        return Err(ReadError::Protocol);
                    }
                    // What the decoded values take beyond the wire bytes
                    // is charged too, so the cap bounds what is held.
                    let held = (columns.len() * std::mem::size_of::<Value>()
                        + std::mem::size_of::<Vec<Value>>()) as u64;
                    if held > budget.bytes_left {
                        return Err(ReadError::TooLarge);
                    }
                    budget.bytes_left -= held;
                    if !keep {
                        continue;
                    }
                    let mut row = Vec::with_capacity(columns.len());
                    let buffer = body.buffer();
                    let mut ranges = body.ranges();
                    let mut i = 0;
                    while let Some(range) = ranges.next().map_err(|_| ReadError::Protocol)? {
                        let oid = columns.get(i).map_or(0, |c| c.type_oid);
                        row.push(match range {
                            None => Value::Null,
                            // Text that is not UTF-8 (the session's encoding
                            // is) is a protocol error, never re-encoded.
                            Some(r) => sql::value(oid, &buffer[r]).ok_or(ReadError::Protocol)?,
                        });
                        i += 1;
                    }
                    values.push(row);
                }
                Message::CommandComplete(body) => {
                    let tag = body.tag().map_err(|_| ReadError::Protocol)?;
                    return Ok(Ok(if keep {
                        Outcome::Rows(Rows { columns, values })
                    } else {
                        Outcome::Changed(sql::changed(tag))
                    }));
                }
                Message::EmptyQueryResponse => {
                    return Ok(Ok(if keep {
                        Outcome::Rows(Rows { columns, values })
                    } else {
                        Outcome::Changed(0)
                    }));
                }
                Message::ErrorResponse(body) => return Ok(Err(sql_error(&body)?)),
                _ => return Err(ReadError::Protocol),
            }
        }
    }

    /// Reads a simple query's answer (`COMMIT`, `DISCARD ALL`): its tag or
    /// its error, and the status it left the session in.
    async fn read_simple(
        &mut self,
        mut budget: Option<&mut Budget>,
    ) -> Result<(Result<String, SqlError>, u8), ReadError> {
        let mut result = None;
        loop {
            match self.read_frame(budget.as_deref_mut()).await? {
                Message::CommandComplete(body) => {
                    result = Some(Ok(body.tag().map_err(|_| ReadError::Protocol)?.to_owned()));
                }
                Message::ErrorResponse(body) => result = Some(Err(sql_error(&body)?)),
                Message::ReadyForQuery(body) => {
                    return Ok((result.ok_or(ReadError::Protocol)?, body.status()));
                }
                Message::DataRow(_) | Message::RowDescription(_) => {
                    return Err(ReadError::Protocol);
                }
                _ => {}
            }
        }
    }

    /// Runs one statement and pipelines the reset for the pool to read.
    ///
    /// `Ok((answer, reusable))`: the statement's outcome or its SQL error,
    /// and whether it can be reused if the reset succeeds. `sent` is
    /// set before the first byte is written.
    pub(super) async fn run_one(
        &mut self,
        statement: &Statement,
        caps: (u64, u64),
        end: tokio::time::Instant,
        sent: &mut bool,
    ) -> Result<(Result<Outcome, SqlError>, bool), ReadError> {
        let mut out = BytesMut::new();
        // A read-only binding's call: its implicit transaction is made
        // read-only first, in the same round trip.
        let preamble = Statement {
            sql: READ_ONLY_CALL.into(),
            params: Vec::new(),
            rows: false,
        };
        if self.opened.read_only() {
            encode_statement(&mut out, &preamble)?;
        }
        encode_statement(&mut out, statement)?;
        frontend::sync(&mut out);
        if !self.opened.pooler() {
            frontend::query("DISCARD ALL", &mut out).map_err(|_| ReadError::Protocol)?;
        }
        before_send(end)?;
        *sent = true;
        self.send(&out).await?;
        if self.opened.read_only() {
            // Its one row is the host's, not charged to the guest's caps.
            let mut own = Budget::new(1, 4096);
            if let Err(e) = self.read_statement(&mut own, false).await? {
                // Nothing of the guest's statement ran.
                let (status, _) = self.read_sync(None).await.map_err(|_| ReadError::Broken)?;
                let reusable = status == b'I';
                return Ok((Err(e), reusable));
            }
        }
        let mut budget = Budget::new(caps.0, caps.1);
        let answer = self.read_statement(&mut budget, statement.rows).await?;
        // The implicit transaction commits at the sync: its outcome is known
        // only once `ReadyForQuery` is read. An error on the way (a deferred
        // constraint) is the statement's; an answer lost there is a broken
        // connection, which the caller reports as an unknown outcome.
        let (status, late) = self
            .read_sync(Some(&mut budget))
            .await
            .map_err(|_| ReadError::Broken)?;
        let answer = match (answer, late) {
            (Ok(_), Some(e)) => Err(e),
            (answer, _) => answer,
        };
        // From here a failure only means the connection is not reused.
        let reusable = !self.refused_a_write(&answer) && status == b'I';
        Ok((answer, reusable))
    }

    /// Reads `DISCARD ALL`'s answer: whether the session is back to its
    /// startup state and idle. Through a pooler in transaction mode none
    /// was sent: the session is idle once the call's sync was read.
    pub(super) async fn reset_done(&mut self) -> bool {
        if self.opened.pooler() {
            return true;
        }
        matches!(self.read_simple(None).await, Ok((Ok(tag), b'I')) if tag == "DISCARD ALL")
    }

    /// Whether `answer` is a write the server refused as read-only
    /// (SQLSTATE 25006) on a binding that writes, so that the connection
    /// must not be reused. Over several hosts the pool publishes the
    /// role before cleanup so checkout closes other idle connections to
    /// that host too. With one host it is closed here. On a `read-only`
    /// binding it is the expected answer to a write, and says nothing of
    /// the server.
    fn refused_a_write<T>(&mut self, answer: &Result<T, SqlError>) -> bool {
        let refused = !self.opened.read_only() && matches!(answer, Err(e) if e.sqlstate == "25006");
        if refused {
            self.role.read_only = Some(true);
        }
        refused && !self.opened.several()
    }

    /// Runs several statements in one transaction: `BEGIN`, the statements
    /// and a sync; every outcome read under the caps; only then `COMMIT`.
    ///
    /// `Ok(Err(..))` is the first SQL error: the transaction is not
    /// committed, and the connection is not reused (ADR 0032, section 7).
    /// `committing` is set once the `COMMIT` may have left.
    pub(super) async fn run_batch(
        &mut self,
        statements: &[Statement],
        caps: (u64, u64),
        end: tokio::time::Instant,
        sent: &mut bool,
        committing: &mut bool,
    ) -> Result<(Result<Vec<Outcome>, SqlError>, bool), ReadError> {
        let mut out = BytesMut::new();
        frontend::parse("", "BEGIN", std::iter::empty(), &mut out)
            .map_err(|_| ReadError::Protocol)?;
        frontend::bind(
            "",
            "",
            std::iter::empty(),
            std::iter::empty::<()>(),
            |(), _| Ok(postgres_protocol::IsNull::Yes),
            std::iter::empty(),
            &mut out,
        )
        .map_err(|_| ReadError::Protocol)?;
        frontend::execute("", 0, &mut out).map_err(|_| ReadError::Protocol)?;
        for statement in statements {
            encode_statement(&mut out, statement)?;
        }
        frontend::sync(&mut out);
        before_send(end)?;
        *sent = true;
        self.send(&out).await?;
        let mut budget = Budget::new(caps.0, caps.1);
        // BEGIN's own answer.
        if let Err(e) = self.read_statement(&mut budget, false).await? {
            self.survived().await?;
            let answer = Err(e);
            self.refused_a_write(&answer);
            return Ok((answer, false));
        }
        let mut outcomes = Vec::with_capacity(statements.len());
        for (i, statement) in statements.iter().enumerate() {
            match self.read_statement(&mut budget, statement.rows).await? {
                Ok(outcome) => outcomes.push(outcome),
                Err(mut e) => {
                    self.survived().await?;
                    e.set_statement(u32::try_from(i).ok());
                    // Nothing more is sent: the connection closes and the
                    // server rolls back.
                    let e = Err(e);
                    self.refused_a_write(&e);
                    return Ok((e, false));
                }
            }
        }
        if self.read_ready().await? != b'T' {
            return Err(ReadError::Protocol);
        }
        let mut out = BytesMut::new();
        frontend::query("COMMIT", &mut out).map_err(|_| ReadError::Protocol)?;
        if !self.opened.pooler() {
            frontend::query("DISCARD ALL", &mut out).map_err(|_| ReadError::Protocol)?;
        }
        before_send(end)?;
        *committing = true;
        self.send(&out).await?;
        // From here the batch may be kept: a failure to read the answer is
        // never `too-large` (which promises nothing was kept), always a
        // broken connection, which the caller reports as an unknown
        // outcome.
        let commit = match self.read_simple(Some(&mut budget)).await {
            Ok(answer) => answer,
            Err(_) => return Err(ReadError::Broken),
        };
        match commit {
            // A deferred constraint fails at the commit: nothing is kept.
            (Err(e), status) => {
                let e = Err(e);
                let reusable = !self.refused_a_write(&e) && status == b'I';
                Ok((e, reusable))
            }
            // `ROLLBACK` would be a transaction the server had aborted.
            (Ok(tag), _) if tag != "COMMIT" => Err(ReadError::Broken),
            // Kept: whatever the reset answers, the batch's outcome stands.
            (Ok(_), status) => Ok((Ok(outcomes), status == b'I')),
        }
    }

    /// Opens a transaction across calls (ADR 0032, section 6): `BEGIN`,
    /// then, for it alone (`SET LOCAL`), the server's own limits: a
    /// statement at most `statement_ms`, the session idle in it at most
    /// `idle_ms` (what holds if the node stops). Through a pooler in
    /// transaction mode, whose sessions open with neither, they are the
    /// only ones. `sent` is set before the first byte is written.
    ///
    /// `Ok(Err(..))`: the server refused; the session is not reused.
    pub(super) async fn begin(
        &mut self,
        statement_ms: u64,
        idle_ms: u64,
        end: tokio::time::Instant,
        sent: &mut bool,
    ) -> Result<Result<(), SqlError>, ReadError> {
        let mut out = BytesMut::new();
        let sql = format!(
            "BEGIN; SET LOCAL statement_timeout = {statement_ms}; \
             SET LOCAL idle_in_transaction_session_timeout = {idle_ms}"
        );
        frontend::query(&sql, &mut out).map_err(|_| ReadError::Protocol)?;
        before_send(end)?;
        *sent = true;
        self.send(&out).await?;
        match self.read_simple(None).await? {
            (Ok(_), b'T') => Ok(Ok(())),
            (Err(e), _) => Ok(Err(e)),
            _ => Err(ReadError::Protocol),
        }
    }

    /// Runs one statement inside the open transaction, and reads it to the
    /// sync: its outcome or its SQL error (which aborts the transaction on
    /// the server: later statements are refused there, and `COMMIT` rolls
    /// back), and whether the session must not be reused once the
    /// transaction ends (a write the server refused as read-only, with one
    /// host: see [`Self::refused_a_write`]). Anything but a session still in
    /// the transaction after the sync is a protocol error.
    pub(super) async fn run_in_transaction(
        &mut self,
        statement: &Statement,
        caps: (u64, u64),
        end: tokio::time::Instant,
        sent: &mut bool,
    ) -> Result<(Result<Outcome, SqlError>, bool), ReadError> {
        let mut out = BytesMut::new();
        encode_statement(&mut out, statement)?;
        frontend::sync(&mut out);
        before_send(end)?;
        *sent = true;
        self.send(&out).await?;
        let mut budget = Budget::new(caps.0, caps.1);
        let answer = self.read_statement(&mut budget, statement.rows).await?;
        let (status, late) = self.read_sync(Some(&mut budget)).await?;
        if !matches!(status, b'T' | b'E') {
            return Err(ReadError::Protocol);
        }
        let answer = match (answer, late) {
            (Ok(_), Some(e)) => Err(e),
            (answer, _) => answer,
        };
        let poisoned = self.refused_a_write(&answer);
        Ok((answer, poisoned))
    }

    /// Ends the open transaction: `COMMIT` (`commit`) or `ROLLBACK`, and
    /// the reset (`DISCARD ALL`, but through a pooler in transaction
    /// mode) pipelined with it. `committing` is set once a `COMMIT` may
    /// have left: from there a failure to read its answer is an unknown
    /// outcome, never a refusal.
    ///
    /// `Ok((Ok(()), status))`: committed (or rolled back) as asked.
    /// `Ok((Err(..), status))`: a `COMMIT` that kept nothing: the server
    /// refused it (a deferred constraint), or the transaction had been
    /// aborted by an earlier error and the server answered `ROLLBACK`.
    /// `status` is the session's after it, for [`Self::reset_after`], which
    /// reads the reset: the outcome is known before it.
    pub(super) async fn end_transaction(
        &mut self,
        commit: bool,
        committing: &mut bool,
    ) -> Result<(Result<(), SqlError>, u8), ReadError> {
        let mut out = BytesMut::new();
        let end = if commit { "COMMIT" } else { "ROLLBACK" };
        frontend::query(end, &mut out).map_err(|_| ReadError::Protocol)?;
        if !self.opened.pooler() {
            frontend::query("DISCARD ALL", &mut out).map_err(|_| ReadError::Protocol)?;
        }
        *committing = commit;
        self.send(&out).await?;
        let (answer, status) = self.read_simple(None).await?;
        let answer = match answer {
            Ok(tag) if tag == end => Ok(()),
            // `COMMIT` of a transaction an earlier error aborted: the
            // server rolled it back.
            Ok(tag) if commit && tag == "ROLLBACK" => Err(SqlError::node(
                "25P02",
                "the transaction was aborted by an earlier error: COMMIT rolled it back, \
                 nothing was kept",
            )),
            Ok(_) => return Err(ReadError::Protocol),
            Err(e) => Err(e),
        };
        self.refused_a_write(&answer);
        Ok((answer, status))
    }

    /// After [`Self::end_transaction`] left the session in `status`: whether
    /// it is idle and reset, so it may go back to the pool.
    pub(super) async fn reset_after(&mut self, status: u8) -> bool {
        status == b'I' && self.reset_done().await
    }

    /// The cancel request's key: the backend's process id and secret.
    pub(super) fn cancel_key(&self) -> Option<(i32, i32)> {
        self.key
    }

    /// A connection to nowhere whose server has `role`, for a test of the
    /// choice of hosts.
    #[cfg(test)]
    pub(super) fn with_role(role: Role) -> Self {
        let (io, _) = tokio::io::duplex(64);
        Self {
            io: Box::new(io),
            buf: BytesMut::new(),
            key: None,
            route: Route {
                addr: Checked::under(
                    &super::ConnectPolicy::default(),
                    std::net::SocketAddr::from(([127, 0, 0, 1], 1)),
                    true,
                ),
                tls: None,
            },
            role,
            opened: Opened::of(false, false, true),
            idle_since: tokio::time::Instant::now(),
            socket: None,
        }
    }
}

/// Parse, bind (text results), describe and execute one statement.
fn encode_statement(out: &mut BytesMut, statement: &Statement) -> Result<(), ReadError> {
    let params: Vec<sql::Param> = statement.params.iter().map(sql::param).collect();
    frontend::parse("", &statement.sql, params.iter().map(|p| p.oid), out)
        .map_err(|_| ReadError::Protocol)?;
    frontend::bind(
        "",
        "",
        params.iter().map(|p| p.format),
        params.iter(),
        |p, buf| match &p.bytes {
            None => Ok(postgres_protocol::IsNull::Yes),
            Some(b) => {
                bytes::BufMut::put_slice(buf, b);
                Ok(postgres_protocol::IsNull::No)
            }
        },
        // One format for every column: text.
        std::iter::once(0),
        out,
    )
    .map_err(|_| ReadError::Protocol)?;
    frontend::describe(b'P', "", out).map_err(|_| ReadError::Protocol)?;
    frontend::execute("", 0, out).map_err(|_| ReadError::Protocol)?;
    Ok(())
}

fn error_code(body: &postgres_protocol::message::backend::ErrorResponseBody) -> String {
    let mut fields = body.fields();
    while let Ok(Some(f)) = fields.next() {
        if f.type_() == b'C' {
            return String::from_utf8_lossy(f.value_bytes()).into_owned();
        }
    }
    String::new()
}

/// The server's error: its SQLSTATE, message and detail, read as the
/// server sent them. The guest gets the SQLSTATE and the node's text; the
/// message and detail go to the node's log only (#608, [`super::server_error`]).
/// A field that is not UTF-8 (the session's encoding is) is a protocol
/// error, never re-encoded.
fn sql_error(
    body: &postgres_protocol::message::backend::ErrorResponseBody,
) -> Result<SqlError, ReadError> {
    let (mut sqlstate, mut message, mut detail) = (String::new(), String::new(), None);
    let mut fields = body.fields();
    while let Some(f) = fields.next().map_err(|_| ReadError::Protocol)? {
        let text = std::str::from_utf8(f.value_bytes())
            .map_err(|_| ReadError::Protocol)?
            .to_owned();
        match f.type_() {
            b'C' => sqlstate = text,
            b'M' => message = text,
            b'D' => detail = Some(text),
            _ => {}
        }
    }
    Ok(SqlError::postgres(&sqlstate, &message, detail.as_deref()))
}

/// Sends a cancel request for the statement `key` names, on a new
/// connection to the same checked address, dialled through the policy
/// again, with the same TLS, and waits for the server to close it: what
/// tells the pool the cancel was answered. Best effort: it has no
/// acknowledgement of its own.
pub(super) async fn cancel(route: &Route, key: (i32, i32)) -> bool {
    let Ok(tcp) = route.addr.dial().await else {
        return false;
    };
    // Armed for the whole cancellation (#627): every write (the TLS hello,
    // the cancel key) checks the address again, so a revocation while the
    // server's SSL answer is on its way stops it.
    let (tcp, _) = super::policy::Gated::new(tcp, &route.addr);
    let Ok(mut io) = secure(tcp, route.tls.as_ref()).await else {
        return false;
    };
    let mut out = BytesMut::new();
    frontend::cancel_request(key.0, key.1, &mut out);
    if io.write_all(&out).await.is_err() || io.flush().await.is_err() {
        return false;
    }
    let mut sink = [0u8; 64];
    loop {
        match io.read(&mut sink).await {
            // The server closed it: the cancel was read.
            Ok(0) => return true,
            // Reset or broken: whether it arrived is not known.
            Err(_) => return false,
            Ok(_) => {}
        }
    }
}

/// Drains nothing: a closed connection is simply dropped. Present so the
/// pool can say why a connection was discarded in one place.
pub(super) fn discard(conn: Conn) {
    drop(conn);
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use super::*;

    /// A plain route to a loopback listener under `policy`.
    fn route_to(policy: &super::super::ConnectPolicy, addr: std::net::SocketAddr) -> Route {
        Route {
            addr: Checked::under(policy, addr, true),
            tls: None,
        }
    }

    #[tokio::test]
    async fn a_cancel_goes_only_where_the_policy_allows() {
        // #597: the cancel's connection is dialled through the policy, not
        // straight to the address it holds. Under a policy that does not
        // allow the server's address, no socket reaches it.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let closed = route_to(&super::super::ConnectPolicy::default(), addr);
        assert!(!cancel(&closed, (1, 2)).await);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), l.accept())
                .await
                .is_err(),
            "the cancel reached an address the policy does not allow"
        );
        // Allowed: the server reads the cancel request and closes.
        let open = super::super::ConnectPolicy::allowing(vec![addr.to_string().parse().unwrap()]);
        let server = tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            let mut got = [0u8; 16];
            s.read_exact(&mut got).await.unwrap();
            got
        });
        assert!(cancel(&route_to(&open, addr), (1, 2)).await);
        let got = server.await.unwrap();
        assert_eq!(&got[..4], &16u32.to_be_bytes());
    }

    #[tokio::test]
    async fn a_cancel_revoked_while_its_ssl_request_waits_sends_nothing_more() {
        // #627: the cancel's connection opened and asked for TLS; the
        // binding's list changed while the server's answer was on its way.
        // An `S` then triggers no TLS hello, and the cancel key never
        // leaves.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let policy = super::super::ConnectPolicy::allowing(vec!["127.0.0.0/8".parse().unwrap()])
            .scoped("main", &[]);
        let route = Route {
            addr: Checked::under(&policy, addr, false),
            tls: Some((
                policy.tls_config().unwrap(),
                rustls::pki_types::ServerName::try_from("localhost".to_owned()).unwrap(),
            )),
        };
        let cancelling = tokio::spawn(async move { cancel(&route, (1, 2)).await });
        let (mut s, _) = l.accept().await.unwrap();
        let mut ssl_request = [0u8; 8];
        s.read_exact(&mut ssl_request).await.unwrap();
        policy.revoke();
        s.write_all(b"S").await.unwrap();
        let mut got = Vec::new();
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            s.read_to_end(&mut got),
        )
        .await;
        assert!(got.is_empty(), "{} bytes after the revocation", got.len());
        assert!(!cancelling.await.unwrap());
    }

    fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        out.extend_from_slice(&(u32::try_from(body.len()).unwrap() + 4).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn description(columns: u16) -> Vec<u8> {
        let mut body = columns.to_be_bytes().to_vec();
        for _ in 0..columns {
            body.extend(b"x\0");
            body.extend(0u32.to_be_bytes());
            body.extend(0u16.to_be_bytes());
            body.extend(25u32.to_be_bytes());
            body.extend((-1i16).to_be_bytes());
            body.extend((-1i32).to_be_bytes());
            body.extend(0i16.to_be_bytes());
        }
        msg(b'T', &body)
    }

    fn row(fields: &[&[u8]]) -> Vec<u8> {
        let mut body = u16::try_from(fields.len()).unwrap().to_be_bytes().to_vec();
        for f in fields {
            body.extend(i32::try_from(f.len()).unwrap().to_be_bytes());
            body.extend_from_slice(f);
        }
        msg(b'D', &body)
    }

    fn conn(io: tokio::io::DuplexStream) -> Conn {
        Conn {
            io: Box::new(io),
            buf: BytesMut::new(),
            key: None,
            route: Route {
                addr: Checked::under(
                    &super::super::ConnectPolicy::default(),
                    "127.0.0.1:1".parse().unwrap(),
                    true,
                ),
                tls: None,
            },
            role: Role::default(),
            opened: Opened::default(),
            idle_since: tokio::time::Instant::now(),
            socket: None,
        }
    }

    #[tokio::test]
    async fn malformed_role_status_is_not_a_writable_server() {
        let (client, mut server) = tokio::io::duplex(512);
        let mut c = conn(client);
        let body = b"default_transaction_read_only\0maybe\0";
        server.write_u8(b'S').await.unwrap();
        server.write_u32((body.len() + 4) as u32).await.unwrap();
        server.write_all(body).await.unwrap();
        assert!(matches!(c.read_frame(None).await, Err(ReadError::Protocol)));
    }

    #[tokio::test]
    async fn nothing_of_the_next_message_is_read_before_its_header_is_checked() {
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        // A small row, then, in the same write, a row whose header passes
        // the cap followed by part of its body.
        let mut bytes = row(&[b"1"]);
        bytes.push(b'D');
        bytes.extend(100_000u32.to_be_bytes());
        bytes.extend(vec![b'z'; 50_000]);
        server.write_all(&bytes).await.unwrap();
        let mut budget = Budget::new(10, 1_000);
        assert!(matches!(
            c.read_frame(Some(&mut budget)).await.unwrap(),
            Message::DataRow(_)
        ));
        assert!(c.buf.is_empty(), "read ahead {} bytes", c.buf.len());
        assert!(matches!(
            c.read_frame(Some(&mut budget)).await,
            Err(ReadError::TooLarge)
        ));
        assert_eq!(c.buf.len(), 5, "only the header was read");
    }

    fn error(message: &[u8]) -> Vec<u8> {
        let mut body = b"SERROR\0C42000\0M".to_vec();
        body.extend_from_slice(message);
        body.extend(b"\0\0");
        msg(b'E', &body)
    }

    #[tokio::test]
    async fn errors_are_charged_to_the_answer_and_must_be_text() {
        // An error past the bytes left: refused at its header, and, since
        // whether the session lived through it cannot be read, a broken
        // connection, not `too-large` (#665).
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        server.write_all(&error(&vec![b'x'; 10_000])).await.unwrap();
        let mut budget = Budget::new(10, 1_000);
        assert!(matches!(
            c.read_statement(&mut budget, true).await,
            Err(ReadError::Broken)
        ));
        // An error that is not UTF-8: a protocol error.
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        server.write_all(&error(&[0xff, 0xfe])).await.unwrap();
        let mut budget = Budget::new(10, 1_000);
        assert!(matches!(
            c.read_statement(&mut budget, true).await,
            Err(ReadError::Protocol)
        ));
        // At the sync of a single statement too.
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        server.write_all(&error(&vec![b'x'; 10_000])).await.unwrap();
        let mut budget = Budget::new(10, 1_000);
        assert!(matches!(
            c.read_sync(Some(&mut budget)).await,
            Err(ReadError::Broken)
        ));
    }

    #[tokio::test]
    async fn descriptions_and_rows_are_checked_and_charged() {
        // A second description, a row with fewer fields than described,
        // and a description past the bytes left: refused.
        for (bytes, protocol) in [
            ([description(1), description(1)].concat(), true),
            ([description(3), row(&[b"1"])].concat(), true),
            (description(2_000), false),
        ] {
            let (client, mut server) = tokio::io::duplex(1 << 20);
            let mut c = conn(client);
            server.write_all(&bytes).await.unwrap();
            let mut budget = Budget::new(10, 4_096);
            let got = c.read_statement(&mut budget, true).await;
            match (got, protocol) {
                (Err(ReadError::Protocol), true) | (Err(ReadError::TooLarge), false) => {}
                (other, _) => panic!("{protocol}: {:?}", other.map(|_| ())),
            }
        }
        // Many columns and tiny rows: what the values take is charged, so
        // the cap is reached long before the rows' wire bytes reach it.
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        let nulls = 100u16;
        let mut bytes = description(nulls);
        let mut null_row = nulls.to_be_bytes().to_vec();
        for _ in 0..nulls {
            null_row.extend((-1i32).to_be_bytes());
        }
        for _ in 0..50 {
            bytes.extend(msg(b'D', &null_row));
        }
        server.write_all(&bytes).await.unwrap();
        let mut budget = Budget::new(1_000, 64 * 1024);
        assert!(matches!(
            c.read_statement(&mut budget, true).await,
            Err(ReadError::TooLarge)
        ));
    }
}
