use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::{Credential, FinishReason, ModelCapabilities, ModelRequest, ModelResponse, TokenUsage};

pub const DEFAULT_STREAM_BUFFER_CAPACITY: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderError {
    InvalidRequest(String),
    Authentication(String),
    PermissionDenied,
    RateLimited,
    Timeout,
    Unavailable(String),
    InvalidResponse(&'static str),
    UnsupportedCapability(&'static str),
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(message) => write!(f, "invalid model request: {message}"),
            Self::Authentication(message) => write!(f, "provider authentication failed: {message}"),
            Self::PermissionDenied => f.write_str("provider authorization denied"),
            Self::RateLimited => f.write_str("provider rate limit exceeded"),
            Self::Timeout => f.write_str("provider request deadline exceeded"),
            Self::Unavailable(message) => write!(f, "provider unavailable: {message}"),
            Self::InvalidResponse(message) => write!(f, "invalid provider response: {message}"),
            Self::UnsupportedCapability(capability) => {
                write!(f, "provider capability is not supported: {capability}")
            }
        }
    }
}

impl std::error::Error for ProviderError {}

#[derive(Debug, Clone)]
pub struct CancellationToken {
    tx: watch::Sender<bool>,
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        let (tx, _) = watch::channel(false);
        Self {
            tx,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.tx.send_replace(true);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let mut rx = self.tx.subscribe();
        loop {
            if *rx.borrow_and_update() || rx.changed().await.is_err() {
                return;
            }
        }
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamCompletion {
    pub finish_reason: FinishReason,
    pub usage: Option<TokenUsage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamDelta {
    TextDelta(String),
}

#[derive(Debug)]
pub struct StreamDeltaSender {
    tx: mpsc::Sender<StreamDelta>,
}

impl StreamDeltaSender {
    pub fn channel(capacity: usize) -> (Self, mpsc::Receiver<StreamDelta>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        (Self { tx }, rx)
    }

    pub async fn send(
        &self,
        delta: StreamDelta,
    ) -> Result<(), mpsc::error::SendError<StreamDelta>> {
        self.tx.send(delta).await
    }

    pub async fn send_text(
        &self,
        text: impl Into<String>,
    ) -> Result<(), mpsc::error::SendError<StreamDelta>> {
        self.send(StreamDelta::TextDelta(text.into())).await
    }

    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent {
    TextDelta(String),
    Finished(StreamCompletion),
}

pub struct ProviderStream {
    rx: mpsc::Receiver<StreamDelta>,
    terminal_rx: oneshot::Receiver<Result<StreamCompletion, ProviderError>>,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
    terminal_delivered: bool,
}

impl fmt::Debug for ProviderStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProviderStream")
            .field("cancelled", &self.cancel.is_cancelled())
            .field("terminal_delivered", &self.terminal_delivered)
            .finish()
    }
}

impl ProviderStream {
    pub fn spawn<F, Fut>(capacity: usize, producer: F) -> Self
    where
        F: FnOnce(StreamDeltaSender, CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Result<StreamCompletion, ProviderError>> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel(capacity.clamp(1, 1_024));
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            let outcome = {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => Ok(StreamCompletion {
                        finish_reason: FinishReason::Cancelled,
                        usage: None,
                    }),
                    result = producer(StreamDeltaSender { tx }, task_cancel.clone()) => result,
                }
            };
            let _ = terminal_tx.send(outcome);
        });
        Self {
            rx,
            terminal_rx,
            cancel,
            task: Some(task),
            terminal_delivered: false,
        }
    }

    pub fn immediate_error(error: ProviderError) -> Self {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let _ = terminal_tx.send(Err(error));
        Self {
            rx,
            terminal_rx,
            cancel: CancellationToken::new(),
            task: None,
            terminal_delivered: false,
        }
    }

    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    pub async fn next(&mut self) -> Option<Result<StreamEvent, ProviderError>> {
        if self.terminal_delivered {
            return None;
        }
        if let Some(delta) = self.rx.recv().await {
            let event = match delta {
                StreamDelta::TextDelta(text) => StreamEvent::TextDelta(text),
            };
            return Some(Ok(event));
        }
        let outcome = (&mut self.terminal_rx).await;
        self.terminal_delivered = true;
        Some(match outcome {
            Ok(Ok(completion)) => Ok(StreamEvent::Finished(completion)),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(ProviderError::Unavailable(
                "provider stream task stopped before terminal result".to_owned(),
            )),
        })
    }
}

impl Drop for ProviderStream {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

pub trait Provider: Send + Sync {
    fn complete(
        &self,
        request: &ModelRequest,
        credential: Option<&Credential>,
    ) -> Result<ModelResponse, ProviderError>;

    fn stream(&self, _request: ModelRequest) -> ProviderStream {
        ProviderStream::immediate_error(ProviderError::UnsupportedCapability("streaming"))
    }

    fn capabilities(&self) -> ModelCapabilities {
        ModelCapabilities::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn cancellation_token_wakes_waiters_and_stays_cancelled() {
        let token = CancellationToken::new();
        let waiter = {
            let token = token.clone();
            tokio::spawn(async move { token.cancelled().await })
        };
        tokio::task::yield_now().await;
        token.cancel();
        timeout(Duration::from_millis(200), waiter)
            .await
            .expect("waiter timed out")
            .expect("waiter task failed");
        assert!(token.is_cancelled());
        token.cancelled().await;
    }

    #[tokio::test]
    async fn provider_stream_delivers_deltas_then_exactly_one_terminal() {
        let mut stream = ProviderStream::spawn(2, |tx, _cancel| async move {
            for part in ["a", "b", "c"] {
                tx.send_text(part)
                    .await
                    .map_err(|_| ProviderError::Unavailable("consumer dropped".to_owned()))?;
            }
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 2,
                    output_tokens: 1,
                }),
            })
        });

        let mut text = String::new();
        let mut terminals = 0;
        while let Some(item) = stream.next().await {
            match item.unwrap() {
                StreamEvent::TextDelta(part) => {
                    assert_eq!(terminals, 0);
                    text.push_str(&part);
                }
                StreamEvent::Finished(completion) => {
                    terminals += 1;
                    assert_eq!(completion.finish_reason, FinishReason::Stop);
                    assert!(completion.usage.is_some());
                }
            }
        }
        assert_eq!(text, "abc");
        assert_eq!(terminals, 1);
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn cancelling_full_slow_consumer_stream_finishes_promptly_without_late_success() {
        let producer_started = Arc::new(tokio::sync::Notify::new());
        let started = producer_started.clone();
        let mut stream = ProviderStream::spawn(1, move |tx, _cancel| async move {
            started.notify_one();
            loop {
                tx.send_text("chunk".repeat(16))
                    .await
                    .map_err(|_| ProviderError::Unavailable("consumer dropped".to_owned()))?;
            }
        });
        producer_started.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        stream.cancel();

        let mut finished = None;
        let mut seen = 0;
        let drain = async {
            while let Some(item) = stream.next().await {
                match item.unwrap() {
                    StreamEvent::TextDelta(_) => seen += 1,
                    StreamEvent::Finished(completion) => finished = Some(completion),
                }
            }
        };
        timeout(Duration::from_secs(1), drain)
            .await
            .expect("cancelled stream did not close promptly");
        assert_eq!(finished.unwrap().finish_reason, FinishReason::Cancelled);
        assert!(stream.next().await.is_none());
        assert!(seen <= 2);
    }

    #[tokio::test]
    async fn interrupted_terminal_wait_preserves_terminal_for_next_call() {
        let sender_dropped = Arc::new(tokio::sync::Notify::new());
        let dropped_signal = sender_dropped.clone();
        let release = Arc::new(tokio::sync::Notify::new());
        let release_for_task = release.clone();
        let mut stream = ProviderStream::spawn(2, move |_tx, _cancel| async move {
            drop(_tx);
            dropped_signal.notify_one();
            release_for_task.notified().await;
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 4,
                    output_tokens: 2,
                }),
            })
        });

        timeout(Duration::from_secs(1), sender_dropped.notified())
            .await
            .expect("producer did not drop sender");
        assert!(
            timeout(Duration::from_millis(30), stream.next())
                .await
                .is_err()
        );
        release.notify_one();

        let item = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("terminal was lost after cancelled next()")
            .expect("stream ended without terminal");
        assert_eq!(
            item.unwrap(),
            StreamEvent::Finished(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: Some(TokenUsage {
                    input_tokens: 4,
                    output_tokens: 2,
                }),
            })
        );
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn interrupted_delta_wait_also_recovers() {
        let mut stream = ProviderStream::spawn(2, |tx, _cancel| async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            let _ = tx.send_text("later").await;
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: None,
            })
        });
        assert!(
            timeout(Duration::from_millis(5), stream.next())
                .await
                .is_err()
        );
        assert_eq!(
            timeout(Duration::from_secs(1), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            StreamEvent::TextDelta("later".to_owned())
        );
        assert_eq!(
            stream.next().await.unwrap().unwrap(),
            StreamEvent::Finished(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: None,
            })
        );
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn producer_error_and_panic_each_yield_one_terminal_then_end() {
        let mut error_stream =
            ProviderStream::spawn(2, |_tx, _cancel| async { Err(ProviderError::RateLimited) });
        assert_eq!(
            error_stream.next().await,
            Some(Err(ProviderError::RateLimited))
        );
        assert!(error_stream.next().await.is_none());

        let mut panic_stream = ProviderStream::spawn(2, |_tx, _cancel| async {
            panic!("synthetic producer panic");
        });
        let panic_item = panic_stream
            .next()
            .await
            .expect("panic closed without error item");
        assert!(matches!(panic_item, Err(ProviderError::Unavailable(_))));
        assert!(panic_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn queued_deltas_drain_in_order_before_single_cancelled_terminal() {
        let queued = Arc::new(tokio::sync::Notify::new());
        let queued_for_task = queued.clone();
        let mut stream = ProviderStream::spawn(8, move |tx, _cancel| async move {
            for text in ["one", "two", "three"] {
                tx.send_text(text)
                    .await
                    .map_err(|_| ProviderError::Unavailable("consumer dropped".to_owned()))?;
            }
            queued_for_task.notify_one();
            std::future::pending::<()>().await;
            Ok(StreamCompletion {
                finish_reason: FinishReason::Stop,
                usage: None,
            })
        });
        timeout(Duration::from_secs(1), queued.notified())
            .await
            .expect("producer did not enqueue deltas");
        stream.cancel();

        let mut texts = Vec::new();
        let mut completions = Vec::new();
        let drain = async {
            while let Some(item) = stream.next().await {
                match item.unwrap() {
                    StreamEvent::TextDelta(text) => texts.push(text),
                    StreamEvent::Finished(completion) => completions.push(completion),
                }
            }
        };
        timeout(Duration::from_secs(1), drain).await.unwrap();
        assert_eq!(texts, vec!["one", "two", "three"]);
        assert_eq!(completions.len(), 1);
        assert_eq!(completions[0].finish_reason, FinishReason::Cancelled);
        assert!(stream.next().await.is_none());
    }
}
