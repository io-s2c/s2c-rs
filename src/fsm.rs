use crate::backoff::BackoffCounter;
use crate::config::S2cOptions;
use crate::context::Context;
use crate::error::S2cError;
use crate::fsm::FsmState::{Leader, Stopped};
use crate::fsm::Source::{External, Local};
use crate::log::S2cLog;
use crate::network::client::{MessageReader, S2cClient};
use crate::network::error::ClientError;
use crate::network::group_server::S2cMessageEnvelope;
use crate::network::server::S2cServer;
use crate::object_read_write::ObjectReadWrite;
use crate::paths::KeysResolver;
use crate::proto::s2c::s2c_message::Body::Follow;
use crate::proto::s2c::{self, s2c_message};
use crate::{
    proto::s2c::{
        Batch, BatchEntry, FollowResponse, LeaderState, LogEntry, NodeIdentity, ReplicateResponse,
        S2cMessage,
    },
    replicator::Replicator,
};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::Error;
use object_store::path::Path;
use prost::{Message, bytes::BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{Receiver, Sender, UnboundedReceiver, UnboundedSender};
use tokio::time::{Instant, timeout};
use tokio_util::bytes::Bytes;
use tracing::{debug, error};
use uuid::Uuid;

enum Source {
    External,
    Local,
}

enum FsmState {
    NotJoined,
    Follower,
    Leader,
    Stopped, // End state
}

enum S2cEvent {
    SnapshotReady {
        payload: (BoxStream<'static, Result<Bytes, S2cError>>, u64),
        commit_index: u64,
    },
    LogEntryCommitted {
        entry: LogEntry,
    },
    CommitIndexResponse {
        idx: u64,
    },
}

pub type MessageReaderFactory = Arc<dyn Fn() -> MessageReader + Send + Sync>;

struct Fsm {
    state: Arc<FsmState>,
    s2c_options: &'static S2cOptions,
    server: S2cServer,
    client: S2cClient,
    local_requests_tx: UnboundedSender<S2cMessageEnvelope>,
    local_requests_tr: UnboundedReceiver<S2cMessageEnvelope>,
    requests_tx: Sender<S2cMessageEnvelope>,
    requests_tr: Receiver<S2cMessageEnvelope>,
    bucket: String,
    group: String,
    node_identity_arc: Arc<NodeIdentity>,
    node_identity: NodeIdentity,
    message_reader_factory: MessageReaderFactory,
    s2c_log: Arc<S2cLog>,
    keys_resolver: Arc<KeysResolver>,
    object_read_write: Arc<ObjectReadWrite>,
    missed_heartbeats: u32,
    commit_index: u64,
    apply_index: u64,
    epoch: u64,
    context: &'static Context,
    replicators: HashMap<NodeIdentity, Replicator>,
    commit_index_tx: tokio::sync::watch::Sender<u64>,
    commands_tx: Sender<S2cEvent>,
    commands_rx: Receiver<S2cEvent>,
}

impl Fsm {
    pub fn new(
        group: String,
        server: S2cServer,
        client: S2cClient,
        local_tx: UnboundedSender<S2cMessageEnvelope>,
        local_tr: UnboundedReceiver<S2cMessageEnvelope>,
        tx: Sender<S2cMessageEnvelope>,
        tr: Receiver<S2cMessageEnvelope>,
        s2c_options: &'static S2cOptions,
        node_identity: NodeIdentity,
        object_read_write: Arc<ObjectReadWrite>,
        bucket: String,
        message_reader_factory: MessageReaderFactory,
        context: &'static Context,
    ) -> Self {
        let (commit_index_tx, _) = tokio::sync::watch::channel(0);
        let s2c_log = S2cLog::new(object_read_write.clone(), group.clone(), s2c_options);

        let (commands_tx, commands_rx) =
            tokio::sync::mpsc::channel(s2c_options.max_pending_commands);
        Self {
            bucket,
            state: Arc::from(FsmState::NotJoined),
            server,
            client,
            local_requests_tx: local_tx,
            local_requests_tr: local_tr,
            requests_tx: tx,
            requests_tr: tr,
            s2c_options,
            object_read_write,
            group: group.clone(),
            s2c_log: s2c_log.into(),
            keys_resolver: KeysResolver::new(group).into(),
            node_identity_arc: node_identity.clone().into(),
            node_identity,
            message_reader_factory,
            missed_heartbeats: 0,
            commit_index: 0,
            apply_index: 0,
            epoch: 0,
            context,
            replicators: HashMap::new(),
            commit_index_tx,
            commands_rx,
            commands_tx,
        }
    }

    pub async fn start(&mut self) -> Result<(), S2cError> {
        loop {
            match *self.state {
                FsmState::NotJoined => self.join().await?,
                FsmState::Follower => self.follower_loop().await?,
                FsmState::Leader => self.leader_loop().await?,
                FsmState::Stopped => return Ok(()),
            }
        }
    }

    async fn follower_loop(&mut self) -> Result<(), S2cError> {
        tokio::select! {

            re = Self::load_snapshot(
                    &self.object_read_write,
                    &self.keys_resolver,
                    &self.commands_tx,
                    self.apply_index,
                    self.epoch
                ) => {
                self.apply_index = re?;
            },

            re = Self::drain_node_not_ready(
                        &mut self.requests_tr,
                        &mut self.local_requests_tr,
                        &self.requests_tx,
                        self.node_identity_arc.clone(),
                        self.apply_index,
                        &self.state
                    ) => re?

        }

        loop {
            match timeout(
                Duration::from_millis(self.s2c_options.leader_heartbeat_timeout_ms),
                Self::next_req(&mut self.requests_tr, &mut self.local_requests_tr),
            )
            .await
            {
                Err(_) => {
                    self.missed_heartbeats += 1;
                    if self.missed_heartbeats >= self.s2c_options.max_missed_heartbeats {
                        self.state = FsmState::NotJoined.into();
                        return Ok(());
                    }
                }
                Ok((Some(mut msg), source)) => {
                    let mut s2c_message: Option<S2cMessage> = None;
                    match msg.s2c_message.body.take() {
                        Some(s2c_message::Body::ReplicateRequest(replicate)) => {
                            self.missed_heartbeats = 0;
                            let log_entry = LogEntry::decode(Bytes::from(replicate.log_entry))?;

                            let entry_commit_index = log_entry
                                .leader_state
                                .as_ref()
                                .ok_or_else(|| S2cError::InvalidProtobuf {
                                    protobuf_str: format!("{:?}", log_entry),
                                })?
                                .commit_index;

                            if entry_commit_index == self.apply_index + 1 {
                                match self
                                    .commands_tx
                                    .try_send(S2cEvent::LogEntryCommitted { entry: log_entry })
                                {
                                    Ok(_) => {
                                        self.apply_index = entry_commit_index;
                                    }
                                    Err(err) => match err {
                                        TrySendError::Closed(_) => {
                                            self.state = Stopped.into();
                                            return Ok(());
                                        }
                                        TrySendError::Full(_) => {
                                            // Ignore
                                        }
                                    },
                                }
                            }
                            s2c_message = Some(S2cMessage {
                                correlation_id: msg.s2c_message.correlation_id,
                                body: Some(s2c_message::Body::ReplicateResponse(
                                    ReplicateResponse {
                                        apply_index: self.apply_index,
                                    },
                                )),
                                error: None,
                            });
                        }
                        Some(
                            s2c_message::Body::StateRequest { .. }
                            | s2c_message::Body::ReadIndexRequest { .. },
                        ) => match source {
                            External => {
                                s2c_message = Some(S2cMessage {
                                    correlation_id: msg.s2c_message.correlation_id,
                                    body: None,
                                    error: Some(
                                        crate::proto::s2c::s2c_message::Error::NotLeaderError(
                                            s2c::NotLeaderError {},
                                        ),
                                    ),
                                });
                            }
                            Local => s2c_message = Some(msg.s2c_message),
                        },
                        Some(s2c_message::Body::Follow { .. }) => match source {
                            External => {
                                s2c_message = Some(S2cMessage {
                                    correlation_id: msg.s2c_message.correlation_id,
                                    body: None,
                                    error: Some(
                                        crate::proto::s2c::s2c_message::Error::NotLeaderError(
                                            s2c::NotLeaderError {},
                                        ),
                                    ),
                                });
                            }
                            Local => {
                                // May never happen
                            }
                        },
                        Some(_) => {
                            // ignore
                        }
                        None => {
                            error!("Message has no body {:?}", msg.s2c_message);
                        }
                    }
                    if let Some(out_message) = s2c_message {
                        // match self
                        //     .client
                        //     .send(out_message.encode(buf))
                        //     .await
                        // {
                        //     Ok(_) => {}
                        //     Err(_) => {
                        //         error!("failed sending response")
                        //     }
                        // }
                    }
                }
                Ok((None, _)) => {
                    debug!("In channel was closed. Ending FSM.");
                    return Ok(());
                }
            }
        }
    }

    async fn leader_loop(&mut self) -> Result<(), S2cError> {
        tokio::select! {
            re = Self::drain_node_not_ready(
                        &mut self.requests_tr,
                        &mut self.local_requests_tr,
                        &self.requests_tx,
                        self.node_identity_arc.clone(),
                        self.apply_index,
                        &self.state
                    ) => re?,

            apply_index = Self::catch_up(&self.object_read_write,
            &self.keys_resolver,
            self.apply_index,
            self.epoch,
            &self.s2c_log,
            &self.commands_tx,

            ) => {self.apply_index = apply_index?}
        };

        // Lease configs should also be later loaded from the log
        let leader_timeout =
            self.s2c_options.lease_timeout + self.s2c_options.clock_drift_bound as u64 * 2;
        if self.s2c_options.leader_lease {
            if leader_timeout
                > self.s2c_options.leader_heartbeat_timeout_ms
                    * self.s2c_options.max_missed_heartbeats as u64
            {
                return Err(S2cError::InvalidLeaseTimeout);
            }
        }

        let mut batch_entries = Vec::new();
        let flush_interval_nanos = Duration::from_millis(self.s2c_options.flush_interval_ms);
        let mut start = Instant::now();
        let batch_min_size = self.s2c_options.batch_min_count as usize;

        let mut elapsed = start.elapsed();
        let mut remaining = flush_interval_nanos
            .checked_sub(elapsed)
            .unwrap_or(Duration::ZERO);

        let mut buf = BytesMut::with_capacity(1024 * 1024);
        loop {
            start = Instant::now();
            match timeout(
                remaining,
                Self::next_req(&mut self.requests_tr, &mut self.local_requests_tr),
            )
            .await
            {
                Ok((Some(envelope), source)) => {
                    self.handle_message_as_leader(envelope, &mut batch_entries)
                        .await?;
                }
                Ok((None, _)) => {
                    return Ok(());
                }
                Err(_) => {}
            }
            elapsed = start.elapsed();
            // Drain remainings
            while let Some(envelope) = self.try_next() {
                self.handle_message_as_leader(envelope, &mut batch_entries)
                    .await?;
            }
            if start.elapsed().gt(&flush_interval_nanos) || batch_entries.len() > batch_min_size {
                if !batch_entries.is_empty() {
                    let batch = Batch {
                        entries: std::mem::take(&mut batch_entries),
                    };
                    let commit_index = self.commit_index + 1;
                    let log_entry = LogEntry {
                        batch: Some(batch),
                        leader_state: Some(LeaderState {
                            epoch: self.epoch,
                            commit_index,
                            node_identity: Some(self.node_identity.clone()),
                        }),
                    };

                    log_entry.encode(&mut buf)?;
                    match self
                        .s2c_log
                        .append(commit_index, buf.split().freeze())
                        .await
                    {
                        Ok(_) => {
                            // Also updates replicators
                            self.set_commit_index(commit_index);
                            return Ok(());
                        }
                        Err(Error::AlreadyExists { .. }) => {
                            // Another node took over leadership.
                            self.state = FsmState::NotJoined.into();
                            return Ok(());
                        }
                        Err(e) => {
                            error!("Failed appending log entry. Stopping node. {:?}", e);
                            self.state = Stopped.into();
                            return Err(S2cError::ObjectStoreError(e.into()));
                        }
                    }
                }

                remaining = flush_interval_nanos
                    .checked_sub(elapsed)
                    .unwrap_or(Duration::ZERO);
            }
        }
    }

    async fn next_req(
        requests_tr: &mut Receiver<S2cMessageEnvelope>,
        local_requests_tr: &mut UnboundedReceiver<S2cMessageEnvelope>,
    ) -> (Option<S2cMessageEnvelope>, Source) {
        let received = tokio::select! {
            m = local_requests_tr.recv() => (m, Local),
            m = requests_tr.recv() => (m, External),
        };
        received
    }

    fn try_next(&mut self) -> Option<S2cMessageEnvelope> {
        self.local_requests_tr
            .try_recv()
            .map_or_else(|_| self.requests_tr.try_recv(), |m| Ok(m))
            .ok()
    }

    async fn follow_leader(&mut self, leader_identity: &NodeIdentity) -> Result<(), ClientError> {
        self.client.close().await;
        self.connect(&leader_identity).await?;
        self.follow().await
    }

    async fn join(&mut self) -> Result<(), S2cError> {
        while matches!(*self.state, FsmState::NotJoined) {
            match self.discover_leader_state().await {
                Ok(Some(mut leader_state)) => {
                    let leader_identity = leader_state.node_identity.take().ok_or_else(|| {
                        S2cError::InvalidProtobuf {
                            protobuf_str: format!("{:?}", leader_state),
                        }
                    })?;
                    match self.follow_leader(&leader_identity).await {
                        Ok(_) => {
                            self.state = FsmState::Follower.into();
                            self.commit_index = leader_state.commit_index;
                            self.epoch = leader_state.epoch;
                            return Ok(());
                        }
                        Err(e @ ClientError::NotConnected { .. }) => {
                            return Err(e.into());
                        }
                        Err(e) => {
                            debug!("Couldn't follow leader because of client error {:?}", e)
                        }
                    }
                    self.attempt_leadership().await.map_err(Arc::from)?;
                }
                Ok(None) => {
                    self.attempt_leadership().await.map_err(Arc::from)?;
                }
                Err(e) => {
                    self.state = Stopped.into();
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    // async fn catch_up(&self) -> Result<(), S2cError> {
    //
    // }

    async fn attempt_leadership(&mut self) -> Result<(), object_store::Error> {
        let (commit_index, epoch) = if self.commit_index > 0 {
            (self.commit_index + 1, self.epoch + 1)
        } else {
            (1, 1)
        };
        let log_entry = LogEntry {
            batch: Some(Batch { entries: vec![] }),
            leader_state: Some(LeaderState {
                commit_index,
                node_identity: Some(self.node_identity.clone()),
                epoch,
            }),
        };

        let payload = Bytes::from(LogEntry::encode_to_vec(&log_entry));
        match self.s2c_log.append(commit_index, payload).await {
            Ok(_) => {
                self.state = FsmState::Leader.into();
                self.set_commit_index(commit_index);
                self.epoch = epoch;
                Ok(())
            }
            Err(Error::AlreadyExists { .. }) => Ok(()),
            Err(e) => {
                return Err(e);
            }
        }
    }

    async fn connect(&mut self, leader_identity: &NodeIdentity) -> Result<(), ClientError> {
        let mut connect_backoff = BackoffCounter::new(&self.s2c_options.retry);
        loop {
            match self.client.connect(&leader_identity).await {
                Ok(_) => {
                    return Ok(());
                }
                Err(e) => {
                    if connect_backoff.can_attempt() {
                        connect_backoff.await_attempt().await
                    } else {
                        return Err(e);
                    }
                }
            }
        }
    }

    async fn follow(&self) -> Result<(), ClientError> {
        let mut send_backoff = BackoffCounter::new(&self.s2c_options.retry);
        loop {
            let correlation_id = Uuid::new_v4().to_string();
            let payload = Bytes::from(
                S2cMessage {
                    correlation_id: correlation_id.clone(),
                    body: Some(Follow(crate::proto::s2c::Follow {
                        node_identity: Some(self.node_identity.clone()),
                        apply_index: self.apply_index,
                        group_id: self.group.clone(),
                    })),
                    error: None,
                }
                .encode_to_vec(),
            );
            match self
                .client
                .send(payload, self.s2c_options.network.connect_timeout_ms)
                .await
            {
                // We ignore the response here, but usually it can be used to get the NodeSequenceNumber
                Ok(_) => return Ok(()),
                Err(e @ ClientError::NetworkError { .. }) => {
                    if send_backoff.can_attempt() {
                        send_backoff.await_attempt().await
                    } else {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn discover_leader_state(&self) -> Result<Option<LeaderState>, S2cError> {
        match self.s2c_log.get_head().await {
            Ok(Some(head)) => match self.s2c_log.get_at(head).await {
                Ok(Some(bytes)) => parse_leader_state(bytes).map(Option::Some),
                Ok(None) => Err(S2cError::LeaderFenceNotFound),
                Err(e) => Err(S2cError::ObjectStoreError(e)),
            },
            Ok(None) => Ok(None),
            Err(e) => Err(S2cError::ObjectStoreError(e.into())),
        }
    }

    fn set_commit_index(&mut self, commit_index: u64) {
        self.commit_index = commit_index;
        // Ignore channel closed error
        let _ = self.commit_index_tx.send(commit_index);
    }

    async fn handle_message_as_leader(
        &mut self,
        mut envelope: S2cMessageEnvelope,
        batch_entires: &mut Vec<BatchEntry>,
    ) -> Result<(), S2cError> {
        let body = envelope
            .s2c_message
            .body
            .take()
            .ok_or_else(|| S2cError::InvalidProtobuf {
                protobuf_str: format!("{:?}", envelope.s2c_message),
            })?;
        match body {
            s2c_message::Body::Follow(follow) => {
                let follower_id =
                    follow
                        .node_identity
                        .as_ref()
                        .ok_or_else(|| S2cError::InvalidProtobuf {
                            protobuf_str: format!("{:?}", follow),
                        })?;
                let mut replicator = Replicator::new(
                    self.s2c_log.clone(),
                    follower_id.clone(),
                    self.s2c_options,
                    self.context,
                    self.commit_index_tx.subscribe(),
                );
                self.set_commit_index(self.commit_index);
                replicator.update_follower_idx(follow.apply_index);
                replicator.start().await;
                self.replicators.insert(follower_id.clone(), replicator);
                if let Err(_) = self
                    .requests_tx
                    .send(S2cMessageEnvelope {
                        s2c_message: S2cMessage {
                            correlation_id: envelope.s2c_message.correlation_id,
                            body: Some(s2c_message::Body::FollowResponse(FollowResponse {})),
                            error: None,
                        },
                        node_identity: self.node_identity_arc.clone(),
                    })
                    .await
                {
                    debug!("Failed sending follow response")
                }
            }
            s2c_message::Body::StateRequest(state_request) => {
                batch_entires.push(BatchEntry {
                    body: state_request.body,
                    request_id: state_request.request_id,
                    internal: state_request.internal,
                });
            }

            s2c_message::Body::ReadIndexRequest(_) => if self.s2c_options.leader_lease {},

            s2c_message::Body::ReplicateResponse(replicate_response) => {
                match self.replicators.get(&envelope.node_identity) {
                    Some(replicator) => {
                        replicator.update_follower_idx(replicate_response.apply_index)
                    }
                    None => {
                        debug!(
                            "Ignoring ReplicateResponse from unknown follower {:?}",
                            envelope.s2c_message
                        )
                    }
                }
            }

            _ => {
                // Irrelevant - ignore
            }
        }
        Ok(())
    }

    async fn discover_snapshot_index(
        object_read_write: &ObjectReadWrite,
        keys_resolver: &KeysResolver,
    ) -> Result<Option<u64>, S2cError> {
        let mut ls = object_read_write
            .list(&Path::from(keys_resolver.snapshot_prefix()))
            .await?;
        ls.sort();
        match ls.pop() {
            Some(path) => {
                let idx = path
                    .filename()
                    .ok_or_else(|| S2cError::InvalidPath(path.clone()))?
                    .split("_")
                    .nth(1)
                    .ok_or_else(|| S2cError::InvalidPath(path.clone()))?;
                return Ok(Some(idx.parse()?));
            }
            None => Ok(None),
        }
    }

    async fn load_snapshot(
        object_read_write: &ObjectReadWrite,
        keys_resolver: &KeysResolver,
        commands_tx: &Sender<S2cEvent>,
        apply_index: u64,
        epoch: u64,
    ) -> Result<u64, S2cError> {
        loop {
            if let Some(snapshot_index) =
                Self::discover_snapshot_index(&object_read_write, &keys_resolver).await?
            {
                if snapshot_index <= apply_index {
                    return Ok(apply_index);
                }
                match object_read_write
                    .get_as_stream(keys_resolver.snapshot(snapshot_index, epoch).into())
                    .await
                {
                    Ok((stream, size)) => {
                        if commands_tx
                            .send(S2cEvent::SnapshotReady {
                                payload: (
                                    stream
                                        .map_err(|e| S2cError::ObjectStoreError(e.into()))
                                        .boxed(),
                                    size,
                                ),
                                commit_index: snapshot_index,
                            })
                            .await
                            .is_ok()
                        {
                            return Ok(snapshot_index);
                        }

                        return Ok(apply_index);
                    }
                    // Snapshot was just comapcted. We try to find a new one
                    Err(Error::NotFound { .. }) => continue,
                    Err(e) => return Err(S2cError::ObjectStoreError(e.into())),
                }
            }
            return Ok(apply_index);
        }
    }

    async fn catch_up(
        object_read_write: &ObjectReadWrite,
        keys_resolver: &KeysResolver,
        apply_index: u64,
        epoch: u64,
        s2c_log: &S2cLog,
        commands_tx: &Sender<S2cEvent>,
    ) -> Result<u64, S2cError> {
        let mut apply_index = Self::load_snapshot(
            object_read_write,
            keys_resolver,
            commands_tx,
            apply_index,
            epoch,
        )
        .await?;

        let mut replay = s2c_log.new_replay(apply_index + 1).await?;
        replay.start();

        while let Some(next) = replay.next().await.transpose()? {
            let log_entry = LogEntry::decode(next)?;
            apply_index = Self::send_log_entry(log_entry, commands_tx).await?;
        }

        Ok(apply_index)
    }

    async fn send_log_entry(log_entry: LogEntry, tx: &Sender<S2cEvent>) -> Result<u64, S2cError> {
        let commit_index = log_entry
            .leader_state
            .as_ref()
            .ok_or_else(|| S2cError::InvalidProtobuf {
                protobuf_str: format!("{:?}", log_entry),
            })?
            .commit_index;
        if let Err(_) = tx
            .send(S2cEvent::LogEntryCommitted { entry: log_entry })
            .await
        {
            return Err(S2cError::Interrupted);
        }
        return Ok(commit_index);
    }

    async fn drain_node_not_ready(
        requests_tr: &mut Receiver<S2cMessageEnvelope>,
        local_requests_tr: &mut UnboundedReceiver<S2cMessageEnvelope>,
        requests_tx: &Sender<S2cMessageEnvelope>,
        node_identity: Arc<NodeIdentity>,
        apply_index: u64,
        state: &FsmState,
    ) -> Result<(), S2cError> {
        while let (Some(msg), _) = Self::next_req(requests_tr, local_requests_tr).await {
            let mut envelope: Option<S2cMessageEnvelope> = None;
            if matches!(state, Leader) {
                envelope = Some(S2cMessageEnvelope {
                    s2c_message: S2cMessage {
                        correlation_id: msg.s2c_message.correlation_id,
                        body: None,
                        error: Some(s2c::s2c_message::Error::LeaderStartingError(
                            s2c::LeaderStartingError {},
                        )),
                    },
                    node_identity: node_identity.clone(),
                })
            } else if let Some(s2c_message::Body::ReplicateRequest(_)) = msg.s2c_message.body {
                envelope = Some(S2cMessageEnvelope {
                    s2c_message: S2cMessage {
                        correlation_id: msg.s2c_message.correlation_id,
                        body: Some(s2c_message::Body::ReplicateResponse(ReplicateResponse {
                            apply_index,
                        })),
                        error: None,
                    },
                    node_identity: Arc::from(node_identity.clone()),
                });
            }
            if let Some(out) = envelope {
                requests_tx
                    .send(out)
                    .await
                    .or_else(|_| Err(S2cError::Interrupted))?;
            }
        }
        Ok(())
    }
}

fn parse_leader_state(bytes: Bytes) -> Result<LeaderState, S2cError> {
    let mut entry = LogEntry::decode(bytes)?;
    entry
        .leader_state
        .take()
        .ok_or_else(|| S2cError::InvalidProtobuf {
            protobuf_str: format!("{:?}", entry),
        })
}
