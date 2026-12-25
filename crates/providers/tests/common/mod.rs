#![allow(dead_code)]

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use auqaflow_core::{
    BoundProfileCredential, Credential, ModelCapabilityOverrides, ProtocolFamily, ProviderProfile,
    normalize_base_url,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::timeout;

#[derive(Debug, Clone)]
pub struct CapturedRequest {
    pub method: String,
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl CapturedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn json_body(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body must be JSON")
    }
}

pub struct FixtureConnection {
    stream: TcpStream,
}

impl FixtureConnection {
    pub async fn write_raw(&mut self, bytes: &[u8]) -> bool {
        if self.stream.write_all(bytes).await.is_err() {
            return false;
        }
        self.stream.flush().await.is_ok()
    }

    pub async fn send_chunk(&mut self, bytes: &[u8]) -> bool {
        if bytes.is_empty() {
            return true;
        }
        let prefix = format!("{:x}\r\n", bytes.len());
        if !self.write_raw(prefix.as_bytes()).await {
            return false;
        }
        if !self.write_raw(bytes).await {
            return false;
        }
        self.write_raw(b"\r\n").await
    }

    pub async fn start_chunked_sse(&mut self) -> bool {
        self.start_chunked_with_headers(200, "text/event-stream; charset=utf-8", &[])
            .await
    }

    pub async fn start_chunked_with_headers(
        &mut self,
        status: u16,
        content_type: &str,
        extra: &[(&str, &str)],
    ) -> bool {
        let reason = match status {
            200 => "OK",
            _ => "Fixture",
        };
        let mut head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n"
        );
        for (key, value) in extra {
            head.push_str(key);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        self.write_raw(head.as_bytes()).await
    }

    pub async fn finish_chunks(&mut self) -> bool {
        self.write_raw(b"0\r\n\r\n").await
    }

    pub async fn send_response(
        &mut self,
        status: u16,
        content_type: &str,
        extra: &[(&str, &str)],
        body: &[u8],
    ) -> bool {
        let reason = match status {
            200 => "OK",
            302 => "Found",
            307 => "Temporary Redirect",
            400 => "Bad Request",
            401 => "Unauthorized",
            403 => "Forbidden",
            429 => "Too Many Requests",
            500 => "Internal Server Error",
            503 => "Service Unavailable",
            _ => "Fixture",
        };
        let mut head = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
            body.len()
        );
        for (key, value) in extra {
            head.push_str(key);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        if !self.write_raw(head.as_bytes()).await {
            return false;
        }
        self.write_raw(body).await
    }

    pub async fn wait_client_closed(&mut self, wait: Duration) -> bool {
        let mut buf = [0u8; 1024];
        let check = async {
            loop {
                match self.stream.read(&mut buf).await {
                    Ok(0) | Err(_) => return true,
                    Ok(_) => continue,
                }
            }
        };
        timeout(wait, check).await.unwrap_or(false)
    }

    pub async fn sleep_open(&mut self, wait: Duration) {
        tokio::time::sleep(wait).await;
    }
}

type HandlerFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type Handler =
    dyn Fn(usize, FixtureConnection, CapturedRequest) -> HandlerFuture + Send + Sync + 'static;

pub struct FixtureServer {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl FixtureServer {
    pub async fn start<F, Fut>(handler: F) -> Self
    where
        F: Fn(usize, FixtureConnection, CapturedRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<CapturedRequest>>> = Arc::new(Mutex::new(Vec::new()));
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
        let handler: Arc<Handler> =
            Arc::new(move |index, conn, request| Box::pin(handler(index, conn, request)));
        let handler_for_task = handler.clone();
        let requests_for_task = requests.clone();

        let task = tokio::spawn(async move {
            let mut set = JoinSet::new();
            let mut next_index = 0usize;
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _peer)) = accepted else { break };
                        let index = next_index;
                        next_index += 1;
                        let handler = handler_for_task.clone();
                        let requests = requests_for_task.clone();
                        set.spawn(async move {
                            if let Some(request) = read_request(&mut stream).await {
                                requests.lock().unwrap().push(request.clone());
                                let conn = FixtureConnection { stream };
                                handler(index, conn, request).await;
                            }
                        });
                    }
                    _ = set.join_next(), if !set.is_empty() => {}
                }
            }
        });

        Self {
            addr,
            requests,
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.addr.port())
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn requests(&self) -> Vec<CapturedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for FixtureServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task.abort();
    }
}

async fn read_request(stream: &mut TcpStream) -> Option<CapturedRequest> {
    let mut buffer = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = find_subslice(&buffer, b"\r\n\r\n") {
            break pos + 4;
        }
        if buffer.len() > 128 * 1024 {
            return None;
        }
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    };

    let head = std::str::from_utf8(&buffer[..head_end]).ok()?;
    let mut lines = head.split("\r\n");
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = Vec::new();
    let mut content_length = 0usize;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let value = value.trim().to_owned();
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value.parse().ok()?;
            }
            headers.push((name.trim().to_ascii_lowercase(), value));
        }
    }

    while buffer.len() < head_end + content_length {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    }
    let body = buffer[head_end..head_end + content_length].to_vec();
    Some(CapturedRequest {
        method,
        target,
        headers,
        body,
    })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

pub fn snapshot_for(
    protocol: ProtocolFamily,
    base_url: &str,
    model: &str,
    timeout_ms: u64,
) -> auqaflow_core::ValidatedProfileSnapshot {
    ProviderProfile {
        id: format!("profile-{}", unique_suffix()),
        protocol,
        base_url: normalize_base_url(base_url).unwrap(),
        model: model.to_owned(),
        timeout_ms,
        capability_overrides: ModelCapabilityOverrides::default(),
        credential_ref: None,
        credential_base_url: None,
        revision: format!("rev-{}", unique_suffix()),
        created_at_ms: 1,
        updated_at_ms: 1,
    }
    .snapshot()
}

pub fn binding_for(
    protocol: ProtocolFamily,
    base_url: &str,
    model: &str,
    timeout_ms: u64,
    secret: Option<&str>,
) -> BoundProfileCredential {
    BoundProfileCredential::new(
        snapshot_for(protocol, base_url, model, timeout_ms),
        secret.map(Credential::new),
    )
}

pub fn sse_json(value: Value) -> String {
    format!("data: {value}\r\n\r\n")
}

pub fn sse_lf(value: Value) -> String {
    format!("data: {value}\n\n")
}

pub fn delta(text: &str) -> Value {
    serde_json::json!({
        "type": "response.output_text.delta",
        "sequence_number": 1,
        "item_id": "msg_synthetic",
        "output_index": 0,
        "content_index": 0,
        "logprobs": [],
        "delta": text,
    })
}

pub fn message_output(id: &str, text: &str) -> Value {
    serde_json::json!({
        "id": id,
        "type": "message",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": text, "annotations": []}],
    })
}

pub fn completed_output(output: Vec<Value>, input: u64, output_tokens: u64) -> Value {
    serde_json::json!({
        "type": "response.completed",
        "sequence_number": 2,
        "response": {
            "id": "resp_synthetic",
            "object": "response",
            "status": "completed",
            "output": output,
            "usage": {
                "input_tokens": input,
                "output_tokens": output_tokens,
                "total_tokens": input + output_tokens,
            }
        }
    })
}

pub fn completed_text(text: &str, input: u64, output_tokens: u64) -> Value {
    completed_output(
        vec![message_output("msg_synthetic", text)],
        input,
        output_tokens,
    )
}

pub fn done_text(text: &str) -> String {
    sse_lf(serde_json::json!({
        "type": "response.output_text.done",
        "sequence_number": 2,
        "item_id": "msg_synthetic",
        "output_index": 0,
        "content_index": 0,
        "logprobs": [],
        "text": text,
    }))
}

pub fn unique_suffix() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

pub fn short_timeout() -> Duration {
    Duration::from_secs(5)
}
