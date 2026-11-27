use crate::backoff::BackoffCounter;
use crate::config::{S2cOptions, S2cRetryOptions};
use crate::context::Context;
use crate::log::S2cLog;
use crate::network::client::S2cClient;
use crate::network::error::ClientError;
use crate::proto::s2c::s2c_message::Body;
use crate::proto::s2c::{
    FollowerTooFarBehindError, LogEntry, NodeIdentity, ReplicateRequest, S2cMessage,
};
use prost::Message;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::watch::{self, Receiver};
use tokio::task::JoinSet;
use tokio_util::bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error};
use uuid::Uuid;

pub struct Replicator {
    s2c_client: Option<S2cClient>,
    follower_node_identity: NodeIdentity,
    s2c_log: Arc<S2cLog>,
    s2c_options: &'static S2cOptions,
    cancellation_token: CancellationToken,
    follower_idx_tx: watch::Sender<u64>,
    follower_idx_rx: watch::Receiver<u64>,
    commit_index_rx: Option<watch::Receiver<u64>>,
    join_set: JoinSet<()>,
}

impl Replicator {
    pub fn new(
        s2c_log: Arc<S2cLog>,
        follower_node_identity: NodeIdentity,
        s2c_options: &'static S2cOptions,
        context: &'static Context,
        leader_index_rx: watch::Receiver<u64>,
    ) -> Self {
        let (follower_idx_tx, _) = watch::channel(0);
        Self {
            s2c_log,
            follower_node_identity,
            s2c_client: Some(S2cClient::new(s2c_options, context)),
            s2c_options,
            cancellation_token: CancellationToken::new(),
            commit_index_rx: Some(leader_index_rx),
            follower_idx_rx: follower_idx_tx.subscribe(),
            follower_idx_tx,
            join_set: JoinSet::new(),
        }
    }

    pub fn update_follower_idx(&self, apply_index: u64) {
        self.follower_idx_tx.send_replace(apply_index);
    }

    pub fn follower_node_identity(&self) -> &NodeIdentity {
        &self.follower_node_identity
    }
    // Replicators are fire and forget and don't have return type.
    pub async fn start(&mut self) {
        let s2c_client = self.s2c_client.take().expect("Already taken");
        let s2c_log = self.s2c_log.clone();
        let node_id = self.follower_node_identity.clone();
        let s2c_options = self.s2c_options;
        let leader_index_rx = self
            .commit_index_rx
            .take()
            .expect("leader_index_rx already taken");
        let cancellation_token = self.cancellation_token.clone();
        self.join_set.spawn(async move {
            match Self::connect(
                s2c_client,
                &node_id,
                &s2c_options.retry,
                cancellation_token.clone(),
            )
            .await
            {
                Err(e) => {
                    error!("Couldn't connect to client {}", e);
                    return;
                }
                Ok(client) => {
                    Self::replicate(
                        client,
                        s2c_log,
                        s2c_options,
                        leader_index_rx,
                        cancellation_token,
                        &node_id,
                    )
                    .await;
                }
            }
        });
    }

    pub async fn close(&mut self) {
        self.cancellation_token.cancel();
        while let Some(_) = self.join_set.join_next().await {}
    }

    async fn connect(
        mut s2c_client: S2cClient,
        node_identity: &NodeIdentity,
        s2c_retry_options: &S2cRetryOptions,
        cancellation_token: CancellationToken,
    ) -> Result<S2cClient, ClientError> {
        let mut backoff = BackoffCounter::new(s2c_retry_options);
        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    s2c_client.close().await;
                    return Err(ClientError::NotConnected);
                },
                con = s2c_client.connect(node_identity) =>
                    match con {
                        Ok(_) => return Ok(s2c_client),
                        Err(e) => {
                            debug!("Error while connecting..");
                            if backoff.can_attempt() {
                                backoff.await_attempt().await;
                            } else {
                                return Err(e);
                            }
                        }
                    }

            };
        }
    }

    async fn replicate(
        mut s2c_client: S2cClient,
        s2c_log: Arc<S2cLog>,
        s2c_options: &S2cOptions,
        mut leader_index_rx: watch::Receiver<u64>,
        cancellation_token: CancellationToken,
        node_identity: &NodeIdentity,
    ) {
        leader_index_rx.changed().await;
        let follower_idx = *leader_index_rx.borrow_and_update();

        loop {
            tokio::select! {
                _ = cancellation_token.cancelled() => {
                    s2c_client.close().await;
                    return;
                },
                c = leader_index_rx.changed() => match c {
                    Ok(_) => {
                        let mut backoff = BackoffCounter::new(&s2c_options.retry);
                        let next_index = follower_idx + 1;
                        loop {
                            let bytes = match s2c_log.get_at(next_index).await {
                                Ok(bytes) => bytes,
                                Err(e) => {
                                    error!("Error while reading log entry {:?}. Ending replicator", e);
                                    return;
                                }
                            };
                            let msg = match bytes {
                                Some(bytes) => S2cMessage {
                                    correlation_id: Uuid::new_v4().to_string(),
                                    body: Some(Body::ReplicateRequest(ReplicateRequest {
                                        log_entry: bytes.clone(),
                                        follower_too_far_behind_error: None,
                                    })),
                                    error: None,
                                },
                                None => S2cMessage {
                                    correlation_id: Uuid::new_v4().to_string(),
                                    body: Some(Body::ReplicateRequest(ReplicateRequest {
                                        log_entry: Bytes::default(),
                                        follower_too_far_behind_error: Some(
                                            FollowerTooFarBehindError {},
                                        ),
                                    })),
                                    error: None,
                                },
                            };

                            match s2c_client
                                .send(
                                    msg.encode_to_vec().into(),
                                    s2c_options.request_timeout_ms as usize,
                                )
                                .await
                            {
                                Ok(()) => {}
                                Err(e) => {
                                    error!("Error while replicating {:?}", e);
                                    if backoff.can_attempt() {
                                        backoff.await_attempt().await;
                                    } else {
                                        match Self::connect(
                                            s2c_client,
                                            node_identity,
                                            &s2c_options.retry,
                                            cancellation_token.clone(),
                                        )
                                        .await
                                        {
                                            Err(e) => {
                                                error!("Couldn't connect to client {}", e);
                                                return;
                                            }
                                            Ok(client) => {
                                                s2c_client = client
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }

                    Err(_) => {
                        // channel closed
                    }
                }
            }
        }
    }
}

pub struct ReplicateQueue {
    queue: VecDeque<LogEntry>,
    size: usize,
    last_received_index: u64,
}
