use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{Ledger, LedgerError, LedgerLine, PayoutIntent, PostRequest};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_BODY_BYTES: usize = 64 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_LEASE_MS: u64 = 30_000;
const DEFAULT_LEASE_LIMIT: usize = 10;

/// Multi-threaded HTTP/1.1 JSON server backed by `std::net::TcpListener`.
// shortcut: thread-per-connection with Connection: close and no chunked transfer-encoding;
// swap for a bounded worker pool + keep-alive if high connection churn is required.
pub struct HttpServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl HttpServer {
    pub fn bind(addr: &str, ledger: Arc<Ledger>) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        let local_addr = listener.local_addr()?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&shutdown);

        let handle = thread::spawn(move || {
            for incoming in listener.incoming() {
                if flag.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = incoming else {
                    continue;
                };
                if flag.load(Ordering::Acquire) {
                    break;
                }
                let l = Arc::clone(&ledger);
                thread::spawn(move || handle_connection(stream, &l));
            }
        });

        Ok(Self {
            addr: local_addr,
            shutdown,
            handle: Some(handle),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn shutdown(&mut self) {
        if !self.shutdown.swap(true, Ordering::AcqRel) {
            // Wake the blocking accept() call immediately.
            let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    body: String,
}

impl HttpResponse {
    fn json(status: u16, reason: &'static str, body: String) -> Self {
        Self {
            status,
            reason,
            body,
        }
    }

    fn error(status: u16, reason: &'static str, message: &str) -> Self {
        Self::json(
            status,
            reason,
            format!("{{\"error\":\"{}\"}}", json_escape(message)),
        )
    }
}

fn handle_connection(mut stream: TcpStream, ledger: &Ledger) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));

    let resp = match read_request(&mut stream) {
        Ok(req) => route(req, ledger),
        Err(resp) => resp,
    };
    let _ = write_response(&mut stream, &resp);
}

fn read_request(stream: &mut TcpStream) -> Result<HttpRequest, HttpResponse> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err(HttpResponse::error(
                431,
                "Request Header Fields Too Large",
                "request headers exceed limit",
            ));
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(HttpResponse::error(
                    400,
                    "Bad Request",
                    "unexpected EOF while reading headers",
                ));
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => {
                return Err(HttpResponse::error(
                    408,
                    "Request Timeout",
                    "timed out reading request",
                ));
            }
        }
    };

    let head_str = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| HttpResponse::error(400, "Bad Request", "non-UTF-8 request headers"))?;
    let mut lines = head_str.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| HttpResponse::error(400, "Bad Request", "empty request"))?;
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| HttpResponse::error(400, "Bad Request", "missing method"))?
        .to_string();
    let target = parts
        .next()
        .ok_or_else(|| HttpResponse::error(400, "Bad Request", "missing target"))?;
    let version = parts
        .next()
        .ok_or_else(|| HttpResponse::error(400, "Bad Request", "missing HTTP version"))?;
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(HttpResponse::error(
            505,
            "HTTP Version Not Supported",
            "only HTTP/1.0 and HTTP/1.1 are supported",
        ));
    }

    let mut headers = HashMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, val)) = line.split_once(':') else {
            return Err(HttpResponse::error(
                400,
                "Bad Request",
                "malformed header line",
            ));
        };
        headers.insert(name.trim().to_ascii_lowercase(), val.trim().to_string());
    }

    if headers.contains_key("transfer-encoding") {
        return Err(HttpResponse::error(
            501,
            "Not Implemented",
            "Transfer-Encoding is not supported; send Content-Length",
        ));
    }

    let content_len = match headers.get("content-length") {
        Some(raw) => raw.parse::<usize>().map_err(|_| {
            HttpResponse::error(400, "Bad Request", "invalid Content-Length header")
        })?,
        None => 0,
    };
    if content_len > MAX_BODY_BYTES {
        return Err(HttpResponse::error(
            413,
            "Payload Too Large",
            "request body exceeds 64 KiB limit",
        ));
    }

    let body_start = header_end + 4;
    let mut body = Vec::with_capacity(content_len);
    let already = &buf[body_start..];
    if already.len() >= content_len {
        body.extend_from_slice(&already[..content_len]);
    } else {
        body.extend_from_slice(already);
        let remaining = content_len - body.len();
        let old_len = body.len();
        body.resize(old_len + remaining, 0);
        stream.read_exact(&mut body[old_len..]).map_err(|_| {
            HttpResponse::error(400, "Bad Request", "incomplete request body")
        })?;
    }

    let path = target.split('?').next().unwrap_or(target).to_string();
    Ok(HttpRequest {
        method,
        path,
        headers,
        body,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn write_response(stream: &mut TcpStream, resp: &HttpResponse) -> io::Result<()> {
    let raw = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        resp.status,
        resp.reason,
        resp.body.len(),
        resp.body
    );
    stream.write_all(raw.as_bytes())?;
    stream.flush()
}

fn route(req: HttpRequest, ledger: &Ledger) -> HttpResponse {
    let path = req.path.as_str();
    match (req.method.as_str(), path) {
        ("GET", "/v1/health") => HttpResponse::json(
            200,
            "OK",
            format!("{{\"status\":\"ok\",\"entries\":{}}}", ledger.entry_count()),
        ),
        ("POST", "/v1/accounts") => handle_create_account(&req.body, ledger),
        ("POST", "/v1/transfers") => handle_transfer(&req.headers, &req.body, ledger),
        ("POST", "/v1/outbox/lease") => handle_outbox_lease(&req.body, ledger),
        _ => {
            if let Some(id) = path
                .strip_prefix("/v1/accounts/")
                .and_then(|s| s.strip_suffix("/balance"))
                && !id.is_empty()
                && !id.contains('/')
            {
                if req.method != "GET" {
                    return HttpResponse::error(405, "Method Not Allowed", "use GET");
                }
                return handle_get_balance(id, ledger);
            }
            if let Some(id_str) = path
                .strip_prefix("/v1/outbox/")
                .and_then(|s| s.strip_suffix("/ack"))
                && !id_str.is_empty()
                && !id_str.contains('/')
            {
                if req.method != "POST" {
                    return HttpResponse::error(405, "Method Not Allowed", "use POST");
                }
                return handle_outbox_ack(id_str, &req.body, ledger);
            }
            if matches!(
                path,
                "/v1/health" | "/v1/accounts" | "/v1/transfers" | "/v1/outbox/lease"
            ) {
                return HttpResponse::error(405, "Method Not Allowed", "method not allowed");
            }
            HttpResponse::error(404, "Not Found", "route not found")
        }
    }
}

fn handle_create_account(body: &[u8], ledger: &Ledger) -> HttpResponse {
    let obj = match parse_json_object(body) {
        Ok(o) => o,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let id = match req_str(&obj, "id") {
        Ok(s) if !s.trim().is_empty() => s,
        Ok(_) => return HttpResponse::error(400, "Bad Request", "id must not be empty"),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let currency = match req_str(&obj, "currency") {
        Ok(s) => s,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let allow_overdraft = match opt_bool(&obj, "allow_overdraft") {
        Ok(v) => v.unwrap_or(false),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };

    match ledger.create_account(&id, &currency, allow_overdraft) {
        Ok(()) => HttpResponse::json(
            201,
            "Created",
            format!(
                "{{\"account_id\":\"{}\",\"currency\":\"{}\",\"allow_overdraft\":{},\"balance_minor\":0}}",
                json_escape(&id),
                json_escape(&currency.trim().to_ascii_uppercase()),
                allow_overdraft
            ),
        ),
        Err(err) => ledger_error_response(err),
    }
}

fn handle_get_balance(raw_id: &str, ledger: &Ledger) -> HttpResponse {
    let id = match percent_decode(raw_id) {
        Ok(s) => s,
        Err(msg) => return HttpResponse::error(400, "Bad Request", msg),
    };
    match ledger.balance(&id) {
        Ok(balance_minor) => HttpResponse::json(
            200,
            "OK",
            format!(
                "{{\"account_id\":\"{}\",\"balance_minor\":{balance_minor}}}",
                json_escape(&id)
            ),
        ),
        Err(err) => ledger_error_response(err),
    }
}

fn handle_transfer(
    headers: &HashMap<String, String>,
    body: &[u8],
    ledger: &Ledger,
) -> HttpResponse {
    let Some(idempotency_key) = headers
        .get("idempotency-key")
        .filter(|k| !k.trim().is_empty())
        .cloned()
    else {
        return HttpResponse::error(400, "Bad Request", "missing Idempotency-Key header");
    };

    let obj = match parse_json_object(body) {
        Ok(o) => o,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let from = match req_str(&obj, "from") {
        Ok(s) if !s.trim().is_empty() => s,
        Ok(_) => return HttpResponse::error(400, "Bad Request", "from must not be empty"),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let to = match req_str(&obj, "to") {
        Ok(s) if !s.trim().is_empty() => s,
        Ok(_) => return HttpResponse::error(400, "Bad Request", "to must not be empty"),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let amount_minor = match req_i64(&obj, "amount_minor") {
        Ok(v) => v,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let currency = match req_str(&obj, "currency") {
        Ok(s) => s,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let description = match opt_str(&obj, "description") {
        Ok(v) => v.unwrap_or_else(|| "transfer".to_string()),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let payout_destination = match opt_str(&obj, "payout_destination") {
        Ok(v) => v,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };

    let payout = payout_destination.map(|destination| PayoutIntent {
        destination,
        amount_minor,
        currency: currency.clone(),
    });

    let req = PostRequest {
        idempotency_key,
        currency,
        description,
        lines: vec![
            LedgerLine::debit(to, amount_minor),
            LedgerLine::credit(from, amount_minor),
        ],
        payout,
    };

    match ledger.post(req) {
        Ok(receipt) => {
            let outbox_json = match receipt.outbox_event_id {
                Some(id) => id.to_string(),
                None => "null".to_string(),
            };
            let (status, reason) = if receipt.replayed {
                (200, "OK")
            } else {
                (201, "Created")
            };
            HttpResponse::json(
                status,
                reason,
                format!(
                    "{{\"journal_entry_id\":{},\"outbox_event_id\":{outbox_json},\"replayed\":{}}}",
                    receipt.journal_entry_id, receipt.replayed
                ),
            )
        }
        Err(err) => ledger_error_response(err),
    }
}

fn handle_outbox_lease(body: &[u8], ledger: &Ledger) -> HttpResponse {
    let obj = match parse_json_object(body) {
        Ok(o) => o,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let worker = match req_str(&obj, "worker") {
        Ok(s) if !s.trim().is_empty() => s,
        Ok(_) => return HttpResponse::error(400, "Bad Request", "worker must not be empty"),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let lease_ms = match opt_u64(&obj, "lease_ms") {
        Ok(v) => v.unwrap_or(DEFAULT_LEASE_MS),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let limit = match opt_u64(&obj, "limit") {
        Ok(Some(v)) if v > 0 => (v as usize).min(1000),
        Ok(Some(_)) => return HttpResponse::error(400, "Bad Request", "limit must be positive"),
        Ok(None) => DEFAULT_LEASE_LIMIT,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let now_ms = match opt_u64(&obj, "now_ms") {
        Ok(v) => v.unwrap_or_else(unix_now_ms),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };

    match ledger.try_lease_outbox(&worker, now_ms, lease_ms, limit) {
        Ok(events) => {
            let mut items = String::from("{\"events\":[");
            for (idx, ev) in events.iter().enumerate() {
                if idx > 0 {
                    items.push(',');
                }
                items.push_str(&format!(
                    "{{\"id\":{},\"journal_entry_id\":{},\"destination\":\"{}\",\"amount_minor\":{},\"currency\":\"{}\",\"attempts\":{},\"max_attempts\":{}}}",
                    ev.id,
                    ev.journal_entry_id,
                    json_escape(&ev.destination),
                    ev.amount_minor,
                    json_escape(&ev.currency),
                    ev.attempts,
                    ev.max_attempts
                ));
            }
            items.push_str("]}");
            HttpResponse::json(200, "OK", items)
        }
        Err(err) => ledger_error_response(err),
    }
}

fn handle_outbox_ack(id_str: &str, body: &[u8], ledger: &Ledger) -> HttpResponse {
    let Ok(event_id) = id_str.parse::<u64>() else {
        return HttpResponse::error(400, "Bad Request", "invalid outbox event id");
    };
    let obj = match parse_json_object(body) {
        Ok(o) => o,
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };
    let worker = match req_str(&obj, "worker") {
        Ok(s) if !s.trim().is_empty() => s,
        Ok(_) => return HttpResponse::error(400, "Bad Request", "worker must not be empty"),
        Err(msg) => return HttpResponse::error(400, "Bad Request", &msg),
    };

    match ledger.ack_outbox(event_id, &worker) {
        Ok(()) => HttpResponse::json(
            200,
            "OK",
            format!("{{\"event_id\":{event_id},\"status\":\"sent\"}}"),
        ),
        Err(err) => ledger_error_response(err),
    }
}

fn ledger_error_response(err: LedgerError) -> HttpResponse {
    let msg = err.to_string();
    match err {
        LedgerError::AccountExists(_)
        | LedgerError::IdempotencyConflict(_)
        | LedgerError::OutboxNotLeasedBy(_, _) => HttpResponse::error(409, "Conflict", &msg),
        LedgerError::AccountNotFound(_) | LedgerError::OutboxEventNotFound(_) => {
            HttpResponse::error(404, "Not Found", &msg)
        }
        LedgerError::InvalidCurrency(_)
        | LedgerError::EmptyIdempotencyKey
        | LedgerError::TooFewLines
        | LedgerError::NonPositiveAmount(_)
        | LedgerError::CurrencyMismatch { .. }
        | LedgerError::Unbalanced { .. }
        | LedgerError::ArithmeticOverflow
        | LedgerError::InsufficientFunds { .. }
        | LedgerError::InvalidPayout(_) => HttpResponse::error(422, "Unprocessable Entity", &msg),
        LedgerError::Io(_) | LedgerError::WalCorrupt(_) => {
            HttpResponse::error(500, "Internal Server Error", &msg)
        }
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn percent_decode(input: &str) -> Result<String, &'static str> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("malformed percent-encoding");
            }
            let hi = hex_val(bytes[i + 1]).ok_or("malformed percent-encoding")?;
            let lo = hex_val(bytes[i + 2]).ok_or("malformed percent-encoding")?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "invalid UTF-8 in path")
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

#[derive(Debug)]
enum JsonVal {
    Null,
    Bool(bool),
    Int(i64),
    Str(String),
    Array,
    Object(HashMap<String, JsonVal>),
}

fn parse_json_object(body: &[u8]) -> Result<HashMap<String, JsonVal>, String> {
    let s = std::str::from_utf8(body).map_err(|_| "body must be valid UTF-8".to_string())?;
    let mut p = JsonParser::new(s);
    let val = p.parse_value()?;
    p.skip_ws();
    if !p.is_eof() {
        return Err("trailing characters after JSON value".into());
    }
    match val {
        JsonVal::Object(map) => Ok(map),
        _ => Err("expected JSON object".into()),
    }
}

fn req_str(obj: &HashMap<String, JsonVal>, key: &str) -> Result<String, String> {
    match obj.get(key) {
        Some(JsonVal::Str(s)) => Ok(s.clone()),
        Some(_) => Err(format!("field '{key}' must be a string")),
        None => Err(format!("missing required field '{key}'")),
    }
}

fn opt_str(obj: &HashMap<String, JsonVal>, key: &str) -> Result<Option<String>, String> {
    match obj.get(key) {
        None | Some(JsonVal::Null) => Ok(None),
        Some(JsonVal::Str(s)) => Ok(Some(s.clone())),
        Some(_) => Err(format!("field '{key}' must be a string or null")),
    }
}

fn opt_bool(obj: &HashMap<String, JsonVal>, key: &str) -> Result<Option<bool>, String> {
    match obj.get(key) {
        None | Some(JsonVal::Null) => Ok(None),
        Some(JsonVal::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(format!("field '{key}' must be a boolean")),
    }
}

fn req_i64(obj: &HashMap<String, JsonVal>, key: &str) -> Result<i64, String> {
    match obj.get(key) {
        Some(JsonVal::Int(n)) => Ok(*n),
        Some(_) => Err(format!("field '{key}' must be an integer")),
        None => Err(format!("missing required field '{key}'")),
    }
}

fn opt_u64(obj: &HashMap<String, JsonVal>, key: &str) -> Result<Option<u64>, String> {
    match obj.get(key) {
        None | Some(JsonVal::Null) => Ok(None),
        Some(JsonVal::Int(n)) if *n >= 0 => Ok(Some(*n as u64)),
        Some(_) => Err(format!("field '{key}' must be a non-negative integer")),
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn parse_value(&mut self) -> Result<JsonVal, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'{') => self.parse_object(),
            Some(b'[') => self.parse_array(),
            Some(b'"') => self.parse_string().map(JsonVal::Str),
            Some(b't') => self.expect_lit(b"true").map(|()| JsonVal::Bool(true)),
            Some(b'f') => self.expect_lit(b"false").map(|()| JsonVal::Bool(false)),
            Some(b'n') => self.expect_lit(b"null").map(|()| JsonVal::Null),
            Some(b'-' | b'0'..=b'9') => self.parse_int().map(JsonVal::Int),
            _ => Err("invalid JSON value".into()),
        }
    }

    fn expect_lit(&mut self, lit: &[u8]) -> Result<(), String> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err("invalid JSON literal".into())
        }
    }

    fn parse_object(&mut self) -> Result<JsonVal, String> {
        self.pos += 1; // '{'
        let mut map = HashMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonVal::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err("expected string key in object".into());
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err("expected ':' after object key".into());
            }
            self.pos += 1;
            let val = self.parse_value()?;
            map.insert(key, val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonVal::Object(map));
                }
                _ => return Err("expected ',' or '}' in object".into()),
            }
        }
    }

    fn parse_array(&mut self) -> Result<JsonVal, String> {
        self.pos += 1; // '['
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonVal::Array);
        }
        loop {
            let _ = self.parse_value()?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonVal::Array);
                }
                _ => return Err("expected ',' or ']' in array".into()),
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, String> {
        self.pos += 1; // '"'
        let mut out = String::new();
        while !self.is_eof() {
            let b = self.bytes[self.pos];
            self.pos += 1;
            match b {
                b'"' => return Ok(out),
                b'\\' => {
                    if self.is_eof() {
                        return Err("unterminated escape sequence".into());
                    }
                    let esc = self.bytes[self.pos];
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            if self.pos + 4 > self.bytes.len() {
                                return Err("short unicode escape".into());
                            }
                            let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4])
                                .map_err(|_| "invalid unicode escape")?;
                            let code = u32::from_str_radix(hex, 16)
                                .map_err(|_| "invalid unicode escape")?;
                            let ch = char::from_u32(code).ok_or("invalid unicode scalar")?;
                            out.push(ch);
                            self.pos += 4;
                        }
                        _ => return Err("unsupported escape sequence".into()),
                    }
                }
                c if c < 0x20 => return Err("unescaped control character in string".into()),
                _ => {
                    // Decode UTF-8 char starting at pos - 1.
                    let rest = std::str::from_utf8(&self.bytes[self.pos - 1..])
                        .map_err(|_| "invalid UTF-8 in string")?;
                    let ch = rest.chars().next().ok_or("unexpected EOF")?;
                    out.push(ch);
                    self.pos += ch.len_utf8() - 1;
                }
            }
        }
        Err("unterminated JSON string".into())
    }

    fn parse_int(&mut self) -> Result<i64, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let digits_start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == digits_start {
            return Err("invalid integer".into());
        }
        if matches!(self.peek(), Some(b'.' | b'e' | b'E')) {
            return Err("floating-point numbers are not permitted; use integer minor units".into());
        }
        let raw = std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| "invalid int")?;
        raw.parse::<i64>().map_err(|_| "integer out of i64 range".into())
    }
}
