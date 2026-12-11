// Outbound HTTP: one request through `wasi:http/outgoing-handler`, as the
// Rust SDK's `http::fetch`.

///|
/// A response to `fetch_url`.
pub(all) struct Fetched {
  status : Int
  /// In the order they arrived, names in lower case.
  headers : Array[(String, String)]
  /// The whole body, or its first `limit` bytes.
  body : Bytes
}

///|
/// The first value of header `name` (any case), if there is one.
pub fn Fetched::header(self : Fetched, name : String) -> String? {
  let want = name.to_lower()
  for h in self.headers {
    if h.0.to_lower() == want {
      return Some(h.1)
    }
  }
  None
}

///|
/// Sends an outbound HTTP request to `url` (`http://` or `https://`) and
/// waits for the response. `verb` is the method (GET unless given);
/// `timeout_ms` bounds connecting, the first byte of the response and each
/// gap between bytes (10 s); `limit` is how many bytes of the response body
/// are kept (16 MiB; the rest is dropped unread, and the response still
/// succeeds). A failure raises `Failure` with its description alone (refused,
/// timeout, ...), ready to log. A body that breaks before its end and
/// before the limit (the connection closes short of its Content-Length or
/// inside a chunk, a reset, a timeout between bytes) is a failure starting
/// `<url>: incomplete body:`, not the status with the bytes that came.
///
/// The actor's event waits meanwhile (other events to it queue); waiting
/// does not count against its CPU budget, but does against the event's
/// wall-clock limit (30 s by default). The host's egress rules apply.
pub fn fetch_url(
  url : String,
  verb~ : String = "GET",
  headers~ : Array[(String, String)] = [],
  body~ : Bytes = b"",
  timeout_ms~ : Int64 = 10000,
  limit~ : Int = 16777216,
) -> Fetched raise {
  let (https, authority, path) = split_url(url)
  let timeout = (if timeout_ms > 0 { timeout_ms } else { 10000L }).reinterpret_as_uint64() * 1000000
  let limit = if limit > 0 { limit } else { 16777216 }
  let fields = @http.Fields::fields()
  let mut sized = false
  for h in headers {
    if fields.append(h.0, @utf8.encode(h.1).to_fixedarray()) is Err(_) {
      fields.drop()
      raise Failure("header \{h.0}: not allowed or invalid")
    }
    sized = sized || h.0.to_lower() == "content-length"
  }
  // A known length rather than a chunked body: some servers refuse requests
  // without one.
  if body.length() > 0 && !sized {
    fields.append("content-length", @utf8.encode(body.length().to_string()).to_fixedarray()) |> ignore
  }
  let request = @http.OutgoingRequest::outgoing_request(fields)
  let set = request.set_method(outgoing_method(verb)) is Ok(_) &&
    request.set_scheme(Some(if https { Https } else { Http })) is Ok(_) &&
    request.set_authority(Some(authority)) is Ok(_) &&
    request.set_path_with_query(Some(path)) is Ok(_)
  if !set {
    request.drop()
    raise Failure("\{url}: invalid request")
  }
  guard request.body() is Ok(outgoing) else {
    request.drop()
    raise Failure("request body unavailable")
  }
  let options = @http.RequestOptions::request_options()
  options.set_connect_timeout(Some(timeout)) |> ignore
  options.set_first_byte_timeout(Some(timeout)) |> ignore
  options.set_between_bytes_timeout(Some(timeout)) |> ignore
  let future = match @outgoing.handle(request, Some(options)) {
    Ok(f) => f
    Err(e) => {
      outgoing.drop()
      raise Failure(error_code_name(e))
    }
  }

  // The body, then its end. A body whose stream breaks means the request
  // ended first: either it failed, and the response says why, or the server
  // already answered, and that answer is the result.
  let mut written = true
  if body.length() > 0 {
    match outgoing.write() {
      Ok(stream) => {
        let mut at = 0
        while at < body.length() {
          let end = if at + 4096 < body.length() { at + 4096 } else { body.length() }
          match stream.blocking_write_and_flush(body[at:end].to_owned().to_fixedarray()) {
            Ok(_) => ()
            Err(LastOperationFailed(e)) => {
              e.drop()
              written = false
              break
            }
            Err(_) => {
              written = false
              break
            }
          }
          at = end
        }
        stream.drop()
      }
      Err(_) => written = false
    }
  }
  if written {
    if @http.OutgoingBody::finish(outgoing, None) is Err(e) {
      future.drop()
      raise Failure(error_code_name(e))
    }
  } else {
    outgoing.drop()
  }
  let sending = if written { "" } else { "sending the body: " }

  // The response head.
  let got = match future.get() {
    Some(got) => Some(got)
    None => {
      let ready = future.subscribe()
      ready.block()
      ready.drop()
      future.get()
    }
  }
  let response = match got {
    Some(Ok(Ok(r))) => r
    Some(Ok(Err(e))) => {
      future.drop()
      raise Failure(sending + error_code_name(e))
    }
    _ => {
      future.drop()
      raise Failure(sending + "response already taken")
    }
  }
  let status = response.status().reinterpret_as_int()
  let fields = response.headers()
  let out_headers = []
  for e in fields.entries() {
    out_headers.push((e.0, @utf8.decode_lossy(Bytes::from_array(e.1[:]))))
  }
  fields.drop()

  // The body, up to the limit.
  guard response.consume() is Ok(incoming) else {
    response.drop()
    future.drop()
    raise Failure("\{url}: response body already taken")
  }
  guard incoming.stream() is Ok(stream) else {
    incoming.drop()
    response.drop()
    future.drop()
    raise Failure("\{url}: incomplete body: its stream was already taken")
  }
  let buf = Buffer()
  let mut ended = false
  let mut broken : String? = None
  while buf.length() < limit {
    let want = if limit - buf.length() < 65536 { limit - buf.length() } else { 65536 }
    match stream.blocking_read(want.to_uint64()) {
      Ok(chunk) => buf.write_bytes(Bytes::from_array(chunk[:]))
      Err(Closed) => {
        ended = true
        break
      }
      Err(LastOperationFailed(e)) => {
        broken = Some(
          match @http.http_error_code(e) {
            Some(code) => error_code_name(code)
            None => e.to_debug_string()
          },
        )
        e.drop()
        break
      }
    }
  }
  stream.drop()
  if broken is Some(why) {
    incoming.drop()
    response.drop()
    future.drop()
    raise Failure("\{url}: incomplete body: \{why}")
  }
  if !ended {
    // At the limit: the rest is dropped unread.
    incoming.drop()
    response.drop()
    future.drop()
    return { status, headers: out_headers, body: buf.to_bytes() }
  }
  // Closed: the body's own end, unless the trailers say otherwise.
  let trailers = @http.IncomingBody::finish(incoming)
  let got = match trailers.get() {
    Some(got) => Some(got)
    None => {
      let ready = trailers.subscribe()
      ready.block()
      ready.drop()
      trailers.get()
    }
  }
  let failure = match got {
    // Trailers received are the future's child: dropped first.
    Some(Ok(Ok(Some(t)))) => {
      t.drop()
      None
    }
    Some(Ok(Ok(None))) => None
    Some(Ok(Err(e))) => Some(error_code_name(e))
    _ => Some("its trailers were already taken")
  }
  trailers.drop()
  response.drop()
  future.drop()
  if failure is Some(why) {
    raise Failure("\{url}: incomplete body: \{why}")
  }
  { status, headers: out_headers, body: buf.to_bytes() }
}

///|
fn outgoing_method(verb : String) -> @http.Method {
  match verb.to_upper() {
    "" | "GET" => Get
    "HEAD" => Head
    "POST" => Post
    "PUT" => Put
    "DELETE" => Delete
    "PATCH" => Patch
    "OPTIONS" => Options
    other => Other(other)
  }
}

///|
/// The scheme (true: https), authority and path with query of `url`, as the
/// Rust SDK splits them.
fn split_url(url : String) -> (Bool, String, String) raise {
  guard url.find("://") is Some(sep) else { raise Failure("\{url}: no scheme") }
  let scheme = url.view(end_offset=sep).to_string()
  let rest = url.view(start_offset=sep + 3).to_string()
  let https = match scheme {
    "http" => false
    "https" => true
    _ => raise Failure("\{url}: unsupported scheme \{scheme}")
  }
  let mut cut = rest.length()
  for i, c in rest {
    if c == '/' || c == '?' {
      cut = i
      break
    }
  }
  let authority = rest.view(end_offset=cut).to_string()
  let path = if cut < rest.length() { rest.view(start_offset=cut).to_string() } else { "/" }
  let path = if path.has_prefix("/") { path } else { "/" + path }
  if authority.length() == 0 {
    raise Failure("\{url}: no host")
  }
  (https, authority, path)
}

///|
/// The error-code case's name in WIT's kebab case (connection-refused), with
/// its text for an internal error.
fn error_code_name(e : @http.ErrorCode) -> String {
  match e {
    DnsTimeout => "dns-timeout"
    DnsError(_) => "dns-error"
    DestinationNotFound => "destination-not-found"
    DestinationUnavailable => "destination-unavailable"
    DestinationIpProhibited => "destination-ip-prohibited"
    DestinationIpUnroutable => "destination-ip-unroutable"
    ConnectionRefused => "connection-refused"
    ConnectionTerminated => "connection-terminated"
    ConnectionTimeout => "connection-timeout"
    ConnectionReadTimeout => "connection-read-timeout"
    ConnectionWriteTimeout => "connection-write-timeout"
    ConnectionLimitReached => "connection-limit-reached"
    TlsProtocolError => "tls-protocol-error"
    TlsCertificateError => "tls-certificate-error"
    TlsAlertReceived(_) => "tls-alert-received"
    HttpRequestDenied => "http-request-denied"
    HttpRequestLengthRequired => "http-request-length-required"
    HttpRequestBodySize(_) => "http-request-body-size"
    HttpRequestMethodInvalid => "http-request-method-invalid"
    HttpRequestUriInvalid => "http-request-uri-invalid"
    HttpRequestUriTooLong => "http-request-uri-too-long"
    HttpRequestHeaderSectionSize(_) => "http-request-header-section-size"
    HttpRequestHeaderSize(_) => "http-request-header-size"
    HttpRequestTrailerSectionSize(_) => "http-request-trailer-section-size"
    HttpRequestTrailerSize(_) => "http-request-trailer-size"
    HttpResponseIncomplete => "http-response-incomplete"
    HttpResponseHeaderSectionSize(_) => "http-response-header-section-size"
    HttpResponseHeaderSize(_) => "http-response-header-size"
    HttpResponseBodySize(_) => "http-response-body-size"
    HttpResponseTrailerSectionSize(_) => "http-response-trailer-section-size"
    HttpResponseTrailerSize(_) => "http-response-trailer-size"
    HttpResponseTransferCoding(_) => "http-response-transfer-coding"
    HttpResponseContentCoding(_) => "http-response-content-coding"
    HttpResponseTimeout => "http-response-timeout"
    HttpUpgradeFailed => "http-upgrade-failed"
    HttpProtocolError => "http-protocol-error"
    LoopDetected => "loop-detected"
    ConfigurationError => "configuration-error"
    InternalError(Some(s)) => "internal-error: \{s}"
    InternalError(None) => "internal-error"
  }
}
