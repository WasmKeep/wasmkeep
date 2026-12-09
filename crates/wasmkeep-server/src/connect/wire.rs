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
//!   messages.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use bytes::BytesMut;
use fallible_iterator::FallibleIterator as _;
use postgres_protocol::authentication::sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256};
use postgres_protocol::message::backend::Message;
use postgres_protocol::message::frontend;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use wasmkeep_wit::wasmkeep::connect::postgres::{
    Column, Outcome, Rows, SqlError, Statement, Value,
};

use super::policy::ConnectFailure;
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
    pub(super) addr: SocketAddr,
    pub(super) tls: Option<(
        Arc<rustls::ClientConfig>,
        rustls::pki_types::ServerName<'static>,
    )>,
}

/// One open connection, authenticated and ready for a query.
pub(super) struct Conn {
    io: Box<dyn Io>,
    buf: BytesMut,
    key: Option<(i32, i32)>,
    pub(super) route: Route,
    /// When it last went back to the pool.
    pub(super) idle_since: tokio::time::Instant,
    /// Its place in the node's connector sockets, held for its life.
    pub(super) socket: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// Why reading an answer stopped.
#[derive(Debug)]
pub(super) enum ReadError {
    /// The socket broke or closed.
    Broken,
    /// The answer passed a cap: nothing more is read.
    TooLarge,
    /// The server sent what the protocol does not allow here.
    Protocol,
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
}

/// Wraps `tcp` in TLS unless the connection is plain: `SSLRequest`, then
/// a handshake verified against `name` (whatever the URL's `sslmode`, but
/// `disable`, asked: `verify-full`).
pub(super) async fn secure(
    mut tcp: tokio::net::TcpStream,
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
            idle_since: tokio::time::Instant::now(),
            socket: None,
        };
        let timeout = s.server_timeout_ms.to_string();
        let mut params: Vec<(&str, &str)> = vec![
            ("user", s.user),
            ("database", s.database),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("TimeZone", "UTC"),
            ("IntervalStyle", "postgres"),
            ("extra_float_digits", "3"),
            ("bytea_output", "hex"),
            ("statement_timeout", &timeout),
            ("idle_in_transaction_session_timeout", &timeout),
        ];
        if let Some(name) = s.application_name {
            params.push(("application_name", name));
        }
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
            return Err(ReadError::TooLarge);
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
        Message::parse(&mut frame)
            .map_err(|_| ReadError::Protocol)?
            .ok_or(ReadError::Protocol)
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

    /// Runs one statement and resets the connection.
    ///
    /// `Ok((answer, reusable))`: the statement's outcome or its SQL error,
    /// and whether the connection may go back to the pool (the reset
    /// succeeded). `sent` is set before the first byte is written.
    pub(super) async fn run_one(
        &mut self,
        statement: &Statement,
        caps: (u64, u64),
        sent: &mut bool,
    ) -> Result<(Result<Outcome, SqlError>, bool), ReadError> {
        let mut out = BytesMut::new();
        encode_statement(&mut out, statement)?;
        frontend::sync(&mut out);
        frontend::query("DISCARD ALL", &mut out).map_err(|_| ReadError::Protocol)?;
        *sent = true;
        self.send(&out).await?;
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
        let reusable = status == b'I' && self.reset_done().await;
        Ok((answer, reusable))
    }

    /// Reads `DISCARD ALL`'s answer: whether the session is back to its
    /// startup state and idle.
    async fn reset_done(&mut self) -> bool {
        matches!(self.read_simple(None).await, Ok((Ok(tag), b'I')) if tag == "DISCARD ALL")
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
        *sent = true;
        self.send(&out).await?;
        let mut budget = Budget::new(caps.0, caps.1);
        // BEGIN's own answer.
        if let Err(e) = self.read_statement(&mut budget, false).await? {
            let _ = self.read_ready().await;
            return Ok((Err(e), false));
        }
        let mut outcomes = Vec::with_capacity(statements.len());
        for (i, statement) in statements.iter().enumerate() {
            match self.read_statement(&mut budget, statement.rows).await? {
                Ok(outcome) => outcomes.push(outcome),
                Err(mut e) => {
                    e.statement = u32::try_from(i).ok();
                    // Nothing more is sent: the connection closes and the
                    // server rolls back.
                    return Ok((Err(e), false));
                }
            }
        }
        if self.read_ready().await? != b'T' {
            return Err(ReadError::Protocol);
        }
        let mut out = BytesMut::new();
        frontend::query("COMMIT", &mut out).map_err(|_| ReadError::Protocol)?;
        frontend::query("DISCARD ALL", &mut out).map_err(|_| ReadError::Protocol)?;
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
            (Err(e), _) => {
                let reusable = self.reset_done().await;
                Ok((Err(e), reusable))
            }
            // `ROLLBACK` would be a transaction the server had aborted.
            (Ok(tag), _) if tag != "COMMIT" => Err(ReadError::Broken),
            // Kept: whatever the reset answers, the batch's outcome stands.
            (Ok(_), _) => {
                let reusable = self.reset_done().await;
                Ok((Ok(outcomes), reusable))
            }
        }
    }

    /// The cancel request's key: the backend's process id and secret.
    pub(super) fn cancel_key(&self) -> Option<(i32, i32)> {
        self.key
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

/// The server's error as the guest gets it: SQLSTATE, message and detail,
/// as the server sent them. Never logged by the host: they quote row
/// values (ADR 0032, section 9).
/// A field that is not UTF-8 (the session's encoding is) is a protocol
/// error, never re-encoded.
fn sql_error(
    body: &postgres_protocol::message::backend::ErrorResponseBody,
) -> Result<SqlError, ReadError> {
    let mut e = SqlError {
        sqlstate: String::new(),
        message: String::new(),
        detail: None,
        statement: None,
    };
    let mut fields = body.fields();
    while let Some(f) = fields.next().map_err(|_| ReadError::Protocol)? {
        let text = std::str::from_utf8(f.value_bytes())
            .map_err(|_| ReadError::Protocol)?
            .to_owned();
        match f.type_() {
            b'C' => e.sqlstate = text,
            b'M' => e.message = text,
            b'D' => e.detail = Some(text),
            _ => {}
        }
    }
    Ok(e)
}

/// Sends a cancel request for the statement `key` names, on a new
/// connection to the same checked address, with the same TLS, and waits
/// for the server to close it: what tells the pool the cancel was answered
/// (build question 7). Best effort: it has no acknowledgement of its own.
pub(super) async fn cancel(route: &Route, key: (i32, i32)) -> bool {
    let Ok(tcp) = tokio::net::TcpStream::connect(route.addr).await else {
        return false;
    };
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
                addr: "127.0.0.1:1".parse().unwrap(),
                tls: None,
            },
            idle_since: tokio::time::Instant::now(),
            socket: None,
        }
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
        // An error past the bytes left: refused at its header.
        let (client, mut server) = tokio::io::duplex(1 << 20);
        let mut c = conn(client);
        server.write_all(&error(&vec![b'x'; 10_000])).await.unwrap();
        let mut budget = Budget::new(10, 1_000);
        assert!(matches!(
            c.read_statement(&mut budget, true).await,
            Err(ReadError::TooLarge)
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
            Err(ReadError::TooLarge)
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
