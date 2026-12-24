use std::time::Duration;

use auqaflow_protocol::{
    FrameDecoder, MAX_FRAME_BYTES, RequestId, RpcRequest, RpcResponse, encode_frame,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};

use crate::ClientError;

pub trait RpcStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> RpcStream for T {}

type BoxedStream = Box<dyn RpcStream>;

pub struct RpcConnection {
    reader: ReadHalf<BoxedStream>,
    writer: WriteHalf<BoxedStream>,
    decoder: FrameDecoder,
    max_frame_bytes: u32,
    next_request_id: u64,
    request_timeout: Duration,
    unusable: bool,
}

impl RpcConnection {
    pub fn new(
        stream: impl RpcStream + 'static,
        max_frame_bytes: u32,
        request_timeout: Duration,
    ) -> Self {
        let (reader, writer) = tokio::io::split(Box::new(stream) as BoxedStream);
        Self {
            reader,
            writer,
            decoder: FrameDecoder::new(max_frame_bytes),
            max_frame_bytes: max_frame_bytes.min(MAX_FRAME_BYTES),
            next_request_id: 1,
            request_timeout,
            unusable: false,
        }
    }

    pub async fn call<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Option<Value>,
    ) -> Result<T, ClientError> {
        self.call_with_timeout(method, params, self.request_timeout)
            .await
    }

    pub async fn call_with_timeout<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<T, ClientError> {
        if self.unusable {
            return Err(ClientError::ConnectionUnusable);
        }

        let numeric_id = self.next_request_id;
        self.next_request_id = self.next_request_id.saturating_add(1);
        let expected_id = RequestId::Number(numeric_id);
        let request = RpcRequest::new(expected_id.clone(), method, params);
        let bytes = request.to_bytes().map_err(ClientError::Encode)?;
        let frame = encode_frame(&bytes, self.max_frame_bytes)?;

        match tokio::time::timeout(timeout, self.writer.write_all(&frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                self.unusable = true;
                return Err(ClientError::Io(error));
            }
            Err(_) => {
                self.unusable = true;
                return Err(ClientError::Timeout("request write"));
            }
        }

        let deadline = tokio::time::Instant::now() + timeout;
        let mut read_buf = vec![0u8; 16 * 1024];

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                self.unusable = true;
                return Err(ClientError::Timeout("RPC response"));
            }
            let read_result =
                match tokio::time::timeout(remaining, self.reader.read(&mut read_buf)).await {
                    Ok(result) => result,
                    Err(_) => {
                        self.unusable = true;
                        return Err(ClientError::Timeout("RPC response"));
                    }
                };

            match read_result {
                Ok(0) => {
                    self.unusable = true;
                    return Err(if self.decoder.has_partial_frame() {
                        ClientError::TruncatedFrame
                    } else {
                        ClientError::Disconnected
                    });
                }
                Ok(n) => {
                    if let Err(error) = self.decoder.push(&read_buf[..n]) {
                        self.unusable = true;
                        return Err(ClientError::Frame(error));
                    }
                    loop {
                        let frame = match self.decoder.next_frame() {
                            Ok(Some(frame)) => frame,
                            Ok(None) => break,
                            Err(error) => {
                                self.unusable = true;
                                return Err(ClientError::Frame(error));
                            }
                        };
                        let response = match RpcResponse::parse(&frame) {
                            Ok(response) => response,
                            Err(error) => {
                                self.unusable = true;
                                return Err(ClientError::Protocol(error));
                            }
                        };
                        if response.id.as_ref() == Some(&expected_id) {
                            if self.decoder.buffered_bytes() != 0 {
                                self.unusable = true;
                                return Err(ClientError::TrailingResponseData);
                            }
                            return decode_response(response);
                        }
                    }
                }
                Err(error) => {
                    self.unusable = true;
                    return Err(ClientError::Io(error));
                }
            }
        }
    }

    pub async fn close(mut self) {
        self.unusable = true;
        let _ = self.writer.shutdown().await;
    }
}

fn decode_response<T: DeserializeOwned>(response: RpcResponse) -> Result<T, ClientError> {
    if let Some(error) = response.error {
        return Err(ClientError::Rpc(error));
    }
    let value = response.result.unwrap_or(Value::Null);
    serde_json::from_value(value).map_err(|error| ClientError::Decode(error.to_string()))
}
