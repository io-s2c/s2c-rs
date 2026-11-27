use crate::config::S2cOptions;
use crate::context::Context;
use crate::network::error::{ClientError, NetworkError};
use crate::network::message_rw::{S2cMessageReader, write_bytes};
use crate::proto::s2c::NodeIdentity;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::BufWriter;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::mpsc::error::SendTimeoutError;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;

pub type MessageReader = Box<dyn S2cMessageReader + 'static + Send + Sync>;

struct PayloadResult(Bytes, oneshot::Sender<Result<(), ClientError>>);

pub struct S2cClient {
    s2c_options: &'static S2cOptions,
    throttle: Arc<AtomicBool>,
    sender: Arc<Sender<PayloadResult>>,
    receiver: Option<Receiver<PayloadResult>>,
    join_set: JoinSet<Receiver<PayloadResult>>,
    cancellation_token: CancellationToken,
    connected: bool,
}

impl S2cClient {
    pub fn new(s2c_options: &'static S2cOptions, context: &'static Context) -> Self {
        let (sender, receiver) = channel(s2c_options.network.client_buffer_size as usize);
        Self {
            s2c_options,
            throttle: Arc::new(AtomicBool::new(false)),
            sender: Arc::new(sender),
            receiver: Some(receiver),
            join_set: JoinSet::new(),
            connected: false,
            cancellation_token: CancellationToken::new(),
        }
    }

    pub async fn connect(&mut self, server_node_id: &NodeIdentity) -> Result<(), ClientError> {
        let addr = format!("{}:{}", server_node_id.address, server_node_id.port);
        let tcp_stream = tokio::time::timeout(
            Duration::from_millis(self.s2c_options.network.connect_timeout_ms as u64),
            TcpStream::connect(addr),
        )
        .await
        .map_err(|_| ClientError::ConnectTimeout)?
        .map_err(|e| ClientError::NetworkError {
            err: NetworkError::Io { err: Arc::from(e) },
        })?;

        let (_, writer) = tcp_stream.into_split();

        let buf_writer = BufWriter::new(writer);

        let throttle = self.throttle.clone();
        let s2c_options = self.s2c_options;
        let cancelation_token = self.cancellation_token.clone();
        let receiver = self.receiver.take().ok_or_else(|| ClientError::NotClosed)?;
        self.join_set.spawn(async move {
            Self::drain_out(
                buf_writer,
                receiver,
                throttle,
                s2c_options,
                cancelation_token,
            )
            .await
        });
        self.connected = true;
        Ok(())
    }

    pub async fn send(&self, payload: Bytes, timeout: usize) -> Result<(), ClientError> {
        if !self.connected {
            return Err(ClientError::NotConnected);
        }
        let (tx, rx) = oneshot::channel();
        match self
            .sender
            .send_timeout(
                PayloadResult(payload, tx),
                Duration::from_millis(timeout as u64),
            )
            .await
        {
            Ok(_) => rx
                .await
                .map_or_else(|_| Err(ClientError::NotConnected), |re| re),
            Err(SendTimeoutError::Closed(_)) => Err(ClientError::NotConnected),
            Err(SendTimeoutError::Timeout(_)) => Err(ClientError::BufferFull),
        }
    }

    async fn drain_out(
        mut writer: BufWriter<OwnedWriteHalf>,
        mut receiver: Receiver<PayloadResult>,
        throttle: Arc<AtomicBool>,
        s2c_options: &S2cOptions,
        cancellation_token: CancellationToken,
    ) -> Receiver<PayloadResult> {
        loop {
            if throttle.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(
                    s2c_options.network.throttle_delay_ms as u64,
                ))
                .await;
                throttle.store(false, Ordering::Release);
            }
            tokio::select! {
                _ = cancellation_token.cancelled() => break,
                out_msg = receiver.recv() => match out_msg {
                    Some(out_msg) => {
                        if let Err(e) = write_bytes(&mut writer, out_msg.0.clone()).await {
                            let err = Arc::from(e);
                            out_msg.1.send(Err(ClientError::NetworkError {
                                err: NetworkError::Io { err: err.clone() },
                            }));
                            while let Ok(next) = receiver.try_recv() {
                                next.1.send(Err(ClientError::NetworkError {
                                    err: NetworkError::Io { err: err.clone() },
                                }));
                            }
                        } else {
                            out_msg.1.send(Ok(()));
                        }
                    }
                    _ => break,
                }
            }
        }
        while let Ok(next) = receiver.try_recv() {
            next.1.send(Err(ClientError::NotConnected));
        }
        receiver
    }

    pub async fn close(&mut self) {
        self.connected = false;
        self.cancellation_token.cancel();
        while let Some(Ok(rx)) = self.join_set.join_next().await {
            self.receiver = Some(rx);
        }
        self.cancellation_token = CancellationToken::new();
    }
}
