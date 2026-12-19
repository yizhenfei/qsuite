use crate::{MAX_MESSAGE_BYTES, ProtoError, ProtoError::Invalid};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::{
    hash::{BuildHasher, RandomState},
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
fn sha1(input: &[u8]) -> [u8; 20] {
    let mut h = [
        0x67452301u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    let mut buf = input.to_vec();
    buf.push(128);
    while buf.len() % 64 != 56 {
        buf.push(0);
    }
    buf.extend_from_slice(&((input.len() as u64) * 8).to_be_bytes());
    for block in buf.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (slot, b) in w.iter_mut().zip(block.as_chunks::<4>().0) {
            *slot = u32::from_be_bytes(*b)
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, x) in w.into_iter().enumerate() {
            let (f, k) = match i {
                0..20 => ((b & c) | (!b & d), 0x5a827999),
                20..40 => (b ^ c ^ d, 0x6ed9eba1),
                40..60 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let t = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(x);
            (a, b, c, d, e) = (t, a, b.rotate_left(30), c, d);
        }
        for (v, n) in h.iter_mut().zip([a, b, c, d, e]) {
            *v = v.wrapping_add(n)
        }
    }
    let mut digest = [0; 20];
    for (b, n) in digest.as_chunks_mut::<4>().0.iter_mut().zip(h) {
        b.copy_from_slice(&n.to_be_bytes());
    }
    digest
}
pub fn websocket_accept(key: &str) -> String {
    STANDARD.encode(sha1(
        format!("{}258EAFA5-E914-47DA-95CA-C5AB0DC85B11", key.trim()).as_bytes(),
    ))
}
fn nonce() -> [u8; 8] {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    RandomState::new()
        .hash_one(SEQ.fetch_add(1, Ordering::Relaxed))
        .to_be_bytes()
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WsRole {
    Client,
    Server,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WsMessage {
    Binary(Vec<u8>),
    Text(String),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<(u16, String)>),
}
pub struct WebSocket<T> {
    io: T,
    role: WsRole,
    max_message_bytes: usize,
    read_buf: Vec<u8>,
    fragment: Option<(u8, Vec<u8>)>,
    sent_close: bool,
    received_close: bool,
}
enum FramePoll {
    Ready(WsMessage),
    Need(usize),
}
async fn headers<T: AsyncRead + Unpin>(io: &mut T) -> Result<String, ProtoError> {
    let mut buf = Vec::new();
    while !buf.ends_with(b"\r\n\r\n") {
        if buf.len() >= 16384 {
            return Err(ProtoError::TooLarge);
        }
        buf.push(io.read_u8().await?);
    }
    let s = String::from_utf8(buf).map_err(|_| Invalid("HTTP headers"))?;
    if s.starts_with("HTTP/") {
        match s.split_whitespace().nth(1) {
            Some("401") => return Err(ProtoError::Unauthorized),
            Some("426") => {
                let len = header(&s, "Content-Length")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0)
                    .min(4096);
                let mut buf = vec![0; len];
                if !matches!(
                    tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        io.read_exact(&mut buf)
                    )
                    .await,
                    Ok(Ok(_))
                ) {
                    buf.clear();
                }
                return Err(ProtoError::UpgradeRequired {
                    status: 426,
                    body: String::from_utf8_lossy(&buf).into_owned(),
                });
            }
            _ => {}
        }
    }
    for (name, token) in [("Connection", "upgrade"), ("Upgrade", "websocket")] {
        if !header(&s, name)?
            .split(',')
            .any(|v| v.trim().eq_ignore_ascii_case(token))
        {
            return Err(Invalid("upgrade"));
        }
    }
    Ok(s)
}
fn header<'a>(s: &'a str, name: &str) -> Result<&'a str, ProtoError> {
    let mut fields = s
        .lines()
        .skip(1)
        .filter_map(|l| l.split_once(':'))
        .filter(|(k, _)| k.eq_ignore_ascii_case(name));
    match (fields.next(), fields.next()) {
        (Some((_, v)), None) => Ok(v.trim()),
        _ => Err(Invalid("missing or duplicate header")),
    }
}
fn close_code(code: u16) -> Result<u16, ProtoError> {
    match code {
        1000..=1003 | 1007..=1014 | 3000..=4999 => Ok(code),
        _ => Err(Invalid("close code")),
    }
}
fn mask(data: &mut [u8], key: [u8; 4]) {
    for (i, v) in data.iter_mut().enumerate() {
        *v ^= key[i % 4];
    }
}
impl<T: AsyncRead + AsyncWrite + Unpin> WebSocket<T> {
    pub fn new(io: T, role: WsRole) -> Self {
        Self {
            io,
            role,
            max_message_bytes: MAX_MESSAGE_BYTES,
            read_buf: Vec::new(),
            fragment: None,
            sent_close: false,
            received_close: false,
        }
    }
    pub fn with_max_message_bytes(mut self, max: usize) -> Self {
        self.max_message_bytes = max;
        self
    }
    pub async fn client(io: T, host: &str, path: &str) -> Result<Self, ProtoError> {
        Self::client_with_headers(io, host, path, &[]).await
    }
    pub fn split(
        self,
    ) -> (
        WebSocket<tokio::io::ReadHalf<T>>,
        WebSocket<tokio::io::WriteHalf<T>>,
    ) {
        let (read, write) = tokio::io::split(self.io);
        (
            WebSocket {
                io: read,
                role: self.role,
                max_message_bytes: self.max_message_bytes,
                read_buf: self.read_buf,
                fragment: self.fragment,
                sent_close: self.sent_close,
                received_close: self.received_close,
            },
            WebSocket {
                io: write,
                role: self.role,
                max_message_bytes: self.max_message_bytes,
                read_buf: Vec::new(),
                fragment: None,
                sent_close: self.sent_close,
                received_close: self.received_close,
            },
        )
    }
    pub async fn client_with_headers(
        mut io: T,
        host: &str,
        path: &str,
        extra: &[(&str, &str)],
    ) -> Result<Self, ProtoError> {
        let mut fields = String::new();
        for &(key, value) in extra {
            if key.is_empty()
                || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                || value.bytes().any(|b| b.is_ascii_control())
            {
                return Err(Invalid("HTTP header"));
            }
            fields.push_str(&format!("{key}: {value}\r\n"));
        }
        if host.is_empty()
            || !path.starts_with('/')
            || host
                .bytes()
                .chain(path.bytes())
                .any(|b| !b.is_ascii_graphic())
        {
            return Err(Invalid("request target"));
        }
        let key = STANDARD.encode([nonce(), nonce()].concat());
        io.write_all(format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n{fields}\r\n").as_bytes()).await?;
        io.flush().await?;
        let s = headers(&mut io).await?;
        if !matches!(
            s.lines()
                .next()
                .unwrap_or_default()
                .split_whitespace()
                .take(2)
                .collect::<Vec<_>>()
                .as_slice(),
            ["HTTP/1.1", "101"]
        ) || header(&s, "Sec-WebSocket-Accept")? != websocket_accept(&key)
        {
            return Err(Invalid("accept"));
        }
        Ok(Self::new(io, WsRole::Client))
    }
    pub async fn server(mut io: T) -> Result<Self, ProtoError> {
        let s = headers(&mut io).await?;
        let key = header(&s, "Sec-WebSocket-Key")?;
        if !matches!(
            s.lines()
                .next()
                .unwrap_or_default()
                .split_whitespace()
                .collect::<Vec<_>>()
                .as_slice(),
            ["GET", _, "HTTP/1.1"]
        ) || header(&s, "Host")?.is_empty()
            || header(&s, "Sec-WebSocket-Version")? != "13"
            || STANDARD.decode(key).map_or(true, |v| v.len() != 16)
        {
            return Err(Invalid("handshake"));
        }
        io.write_all(format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",websocket_accept(key)).as_bytes()).await?;
        io.flush().await?;
        Ok(Self::new(io, WsRole::Server))
    }
}
impl<T: AsyncWrite + Unpin> WebSocket<T> {
    pub async fn send(&mut self, msg: WsMessage) -> Result<(), ProtoError> {
        let (op, data) = match msg {
            WsMessage::Text(t) => (1, t.into_bytes()),
            WsMessage::Binary(v) => (2, v),
            WsMessage::Ping(v) => (9, v),
            WsMessage::Pong(v) => (10, v),
            WsMessage::Close(None) => (8, vec![]),
            WsMessage::Close(Some((code, s))) => {
                let mut v = close_code(code)?.to_be_bytes().to_vec();
                v.extend_from_slice(s.as_bytes());
                (8, v)
            }
        };
        if self.sent_close || (self.received_close && op != 8) {
            return Err(Invalid("closed"));
        }
        self.write_frame(true, op, data).await?;
        self.sent_close = op == 8;
        Ok(())
    }
    async fn write_frame(
        &mut self,
        fin: bool,
        op: u8,
        mut data: Vec<u8>,
    ) -> Result<(), ProtoError> {
        let n = data.len();
        if n > self.max_message_bytes || (op >= 8 && n > 125) {
            return Err(ProtoError::TooLarge);
        }
        let m = if self.role == WsRole::Client { 128 } else { 0 };
        let mut head = vec![(u8::from(fin) << 7) | op];
        match n {
            0..=125 => head.push(m | n as u8),
            126..=65535 => {
                head.push(m | 126);
                head.extend_from_slice(&(n as u16).to_be_bytes());
            }
            _ => {
                head.push(m | 127);
                head.extend_from_slice(&(n as u64).to_be_bytes());
            }
        }
        if m != 0 {
            let key = nonce()[..4].try_into().unwrap();
            mask(&mut data, key);
            head.extend_from_slice(&key);
        }
        self.io.write_all(&head).await?;
        self.io.write_all(&data).await?;
        self.io.flush().await?;
        Ok(())
    }
}
impl<T: AsyncRead + Unpin> WebSocket<T> {
    fn try_decode_frame(&mut self) -> Result<FramePoll, ProtoError> {
        loop {
            let buf = self.read_buf.as_slice();
            if buf.len() < 2 {
                return Ok(FramePoll::Need(2 - buf.len()));
            }
            let (a, b) = (buf[0], buf[1]);
            let fin = a & 128 != 0;
            let op = a & 15;
            let control = op >= 8;
            let masked = b & 128 != 0;
            if a & 112 != 0
                || masked != (self.role == WsRole::Server)
                || !matches!(op, 0..=2 | 8..=10)
                || (control && (!fin || b & 127 > 125))
                || (!control && (op == 0) != self.fragment.is_some())
            {
                return Err(Invalid("websocket header"));
            }
            let mut offset = 2usize;
            let n = match b & 127 {
                126 => {
                    if buf.len() < offset + 2 {
                        return Ok(FramePoll::Need(offset + 2 - buf.len()));
                    }
                    let n = u16::from_be_bytes([buf[offset], buf[offset + 1]]);
                    if n < 126 {
                        return Err(Invalid("length"));
                    }
                    offset += 2;
                    u64::from(n)
                }
                127 => {
                    if buf.len() < offset + 8 {
                        return Ok(FramePoll::Need(offset + 8 - buf.len()));
                    }
                    let n = u64::from_be_bytes(buf[offset..offset + 8].try_into().unwrap());
                    if !(65536..=i64::MAX as u64).contains(&n) {
                        return Err(Invalid("length"));
                    }
                    offset += 8;
                    n
                }
                n => u64::from(n),
            };
            let prior = if control {
                0
            } else {
                self.fragment.as_ref().map_or(0, |(_, v)| v.len())
            };
            if n > self.max_message_bytes.saturating_sub(prior) as u64 {
                return Err(ProtoError::TooLarge);
            }
            let payload_len = n as usize;
            let mask_len = if masked { 4 } else { 0 };
            let frame_len = offset
                .checked_add(mask_len)
                .and_then(|v| v.checked_add(payload_len))
                .ok_or(ProtoError::TooLarge)?;
            if buf.len() < frame_len {
                return Ok(FramePoll::Need(frame_len - buf.len()));
            }
            let mut key = [0; 4];
            if masked {
                key.copy_from_slice(&buf[offset..offset + 4]);
                offset += 4;
            }
            let mut data = buf[offset..frame_len].to_vec();
            if frame_len == self.read_buf.len() {
                self.read_buf.clear();
            } else {
                self.read_buf.drain(..frame_len);
            }
            if masked {
                mask(&mut data, key);
            }
            match op {
                8 => {
                    self.received_close = true;
                    self.fragment = None;
                    let close = if data.is_empty() {
                        None
                    } else {
                        let (code, reason) =
                            data.split_first_chunk::<2>().ok_or(Invalid("close"))?;
                        Some((
                            close_code(u16::from_be_bytes(*code))?,
                            std::str::from_utf8(reason)
                                .map_err(|_| Invalid("reason"))?
                                .to_owned(),
                        ))
                    };
                    return Ok(FramePoll::Ready(WsMessage::Close(close)));
                }
                9 => return Ok(FramePoll::Ready(WsMessage::Ping(data))),
                10 => return Ok(FramePoll::Ready(WsMessage::Pong(data))),
                _ => {}
            }
            let (op, data) = if let Some((kind, mut prev)) = self.fragment.take() {
                prev.extend(data);
                (kind, prev)
            } else {
                (op, data)
            };
            if !fin {
                self.fragment = Some((op, data));
                continue;
            }
            return Ok(FramePoll::Ready(if op == 1 {
                WsMessage::Text(String::from_utf8(data).map_err(|_| Invalid("text"))?)
            } else {
                WsMessage::Binary(data)
            }));
        }
    }

    pub async fn recv(&mut self) -> Result<WsMessage, ProtoError> {
        if self.received_close {
            return Err(Invalid("closed"));
        }
        loop {
            match self.try_decode_frame()? {
                FramePoll::Ready(msg) => {
                    if self.read_buf.is_empty() && self.read_buf.capacity() > 64 * 1024 {
                        self.read_buf.shrink_to(0);
                    }
                    return Ok(msg);
                }
                FramePoll::Need(need) => {
                    let spare = self.read_buf.capacity() - self.read_buf.len();
                    if spare < need.max(4096) {
                        self.read_buf.reserve(need.clamp(4096, 64 * 1024));
                    }
                    let read = self.io.read_buf(&mut self.read_buf).await?;
                    if read == 0 {
                        return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                    }
                }
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;
    #[tokio::test]
    async fn handshake_and_stream() {
        assert_eq!(
            websocket_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
        let (a, b) = duplex(128);
        let (c, s) = tokio::join!(
            WebSocket::client(a, "localhost", "/worker"),
            WebSocket::server(b)
        );
        let (mut c, mut s) = (c.unwrap(), s.unwrap());
        for msg in [0, 125, 126, 65535, 65536, 80000]
            .map(|n| WsMessage::Binary(vec![173; n]))
            .into_iter()
            .chain([
                WsMessage::Text("行情".into()),
                WsMessage::Close(Some((1000, "done".into()))),
            ])
        {
            let (sent, got) = tokio::join!(c.send(msg.clone()), s.recv());
            sent.unwrap();
            assert_eq!(got.unwrap(), msg);
            let (sent, got) = tokio::join!(s.send(msg.clone()), c.recv());
            sent.unwrap();
            assert_eq!(got.unwrap(), msg);
        }
    }
    #[tokio::test]
    async fn interleaved_controls() {
        let (a, b) = duplex(256);
        let mut c = WebSocket::new(a, WsRole::Client);
        let mut s = WebSocket::new(b, WsRole::Server);
        c.write_frame(false, 2, vec![1]).await.unwrap();
        c.send(WsMessage::Ping(vec![2])).await.unwrap();
        c.write_frame(false, 0, vec![3]).await.unwrap();
        c.send(WsMessage::Pong(vec![4])).await.unwrap();
        c.write_frame(true, 0, vec![5]).await.unwrap();
        assert_eq!(s.recv().await.unwrap(), WsMessage::Ping(vec![2]));
        assert_eq!(s.recv().await.unwrap(), WsMessage::Pong(vec![4]));
        assert_eq!(s.recv().await.unwrap(), WsMessage::Binary(vec![1, 3, 5]));
    }
    #[tokio::test]
    async fn rejects_invalid_frames() {
        for data in [
            &[130, 4][..],
            &[2, 2, 1, 2, 128, 2],
            &[128, 0],
            &[9, 0],
            &[137, 126],
            &[130, 126, 0, 2],
            &[130, 128],
            &[129, 1, 255],
        ] {
            let (mut a, b) = duplex(32);
            a.write_all(data).await.unwrap();
            drop(a);
            let mut c = WebSocket::new(b, WsRole::Client).with_max_message_bytes(3);
            assert!(matches!(
                c.recv().await,
                Err(ProtoError::TooLarge | ProtoError::Invalid(_))
            ));
        }
    }

    #[tokio::test]
    async fn recv_is_cancel_safe_across_partial_reads_and_select() {
        let (mut writer, reader) = duplex(16);
        let mut ws = WebSocket::new(reader, WsRole::Client);
        let payload: Vec<u8> = (0..300).map(|i| (i % 251) as u8).collect();
        let mut raw = vec![0x82, 126];
        raw.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        raw.extend_from_slice(&payload);
        let mut received = None;
        for chunk in raw.chunks(3) {
            writer.write_all(chunk).await.unwrap();
            let got = tokio::select! {
                biased;
                res = ws.recv() => Some(res.unwrap()),
                _ = tokio::task::yield_now() => None,
            };
            if let Some(msg) = got {
                received = Some(msg);
                break;
            }
        }
        assert_eq!(received, Some(WsMessage::Binary(payload)));

        let (sa, ca) = duplex(64);
        let (sb, cb) = duplex(64);
        let mut server_a = WebSocket::new(sa, WsRole::Server);
        let mut server_b = WebSocket::new(sb, WsRole::Server);
        let mut client_a = WebSocket::new(ca, WsRole::Client);
        let mut client_b = WebSocket::new(cb, WsRole::Client);
        let msgs_a: Vec<Vec<u8>> = (0..8).map(|i| vec![0xA0 + i; 4096]).collect();
        let msgs_b: Vec<Vec<u8>> = (0..8).map(|i| vec![0xB0 + i; 4096]).collect();
        let expected_a = msgs_a.clone();
        let expected_b = msgs_b.clone();
        let send_a = tokio::spawn(async move {
            for body in msgs_a {
                server_a.send(WsMessage::Binary(body)).await.unwrap();
            }
        });
        let send_b = tokio::spawn(async move {
            for body in msgs_b {
                server_b.send(WsMessage::Binary(body)).await.unwrap();
            }
        });
        let mut got_a = Vec::new();
        let mut got_b = Vec::new();
        while got_a.len() < expected_a.len() || got_b.len() < expected_b.len() {
            tokio::select! {
                res = client_a.recv(), if got_a.len() < expected_a.len() => {
                    let WsMessage::Binary(b) = res.unwrap() else { panic!() };
                    got_a.push(b);
                }
                res = client_b.recv(), if got_b.len() < expected_b.len() => {
                    let WsMessage::Binary(b) = res.unwrap() else { panic!() };
                    got_b.push(b);
                }
            }
        }
        send_a.await.unwrap();
        send_b.await.unwrap();
        assert_eq!(got_a, expected_a);
        assert_eq!(got_b, expected_b);
    }
}
