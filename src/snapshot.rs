use crate::context::Context;
use crate::log::S2cLog;
use crate::object_read_write::ObjectReadWrite;
use crate::paths::KeysResolver;
use crate::{config::S2cOptions, error::S2cError};
use object_store::Error;
use object_store::path::Path;
use prost::Message;
use std::sync::Arc;
use tokio::sync::watch::Receiver;
use tokio_util::bytes::Bytes;
use tokio_util::task::TaskTracker;

pub struct Snapshotter {
    s2c_log: Arc<S2cLog>,
    context: &'static Context,
    object_read_write: Arc<ObjectReadWrite>,
    task_tracker: TaskTracker,
    s2c_options: &'static S2cOptions,
    commit_index_rx: Option<Receiver<u64>>,
    commit_index: u64,
    start_index: u64,
    snapshot_provider: Arc<dyn Sync + Send + Fn(u64) -> Bytes>,
    epoch: u64,
}

impl Snapshotter {
    pub fn new(
        s2c_log: Arc<S2cLog>,
        object_read_write: Arc<ObjectReadWrite>,
        s2c_options: &'static S2cOptions,
        context: &'static Context,
        commit_index_rx: Receiver<u64>,
        start_index: u64,
        snapshot_provider: Box<dyn Sync + Send + Fn(u64) -> Bytes>,
        snapshot_etag: Option<String>,
        epoch: u64,
    ) -> Self {
        Self {
            s2c_log,
            object_read_write,
            task_tracker: TaskTracker::new(),
            s2c_options,
            context,
            commit_index_rx: Some(commit_index_rx),
            start_index,
            snapshot_provider: snapshot_provider.into(),
            epoch,
            commit_index: 0,
        }
    }

    pub async fn start(&mut self) -> Result<(), S2cError> {
        let mut commit_index_rx = self.commit_index_rx.take().expect("Already taken");
        let threshold = self.s2c_options.snapshotting_threshold;
        let group_id = self.context.s2c_group_id();
        let epoch = self.epoch;
        let key_resolver = KeysResolver::new(group_id.into());
        loop {
            if self.log_size() >= threshold as u64 {
                let snapshot_index = self.commit_index - 1;
                let payload: Bytes = (self.snapshot_provider)(snapshot_index);
                let path = Path::from(key_resolver.snapshot(snapshot_index, epoch));
                match self.object_read_write.put_if_absent(path, payload).await {
                    Ok(_) => {
                        tracing::info!(apply_idex = snapshot_index, "Snapshot persited");
                    }
                    Err(e @ Error::Precondition { .. } | e @ Error::AlreadyExists { .. }) => {
                        return Err(S2cError::ConcurrentLeaders(e));
                    }
                    Err(e) => return Err(S2cError::ObjectStoreError(Arc::from(e))),
                }
                // TODO: call compactor
                self.start_index = self.commit_index;
            }
            match commit_index_rx.changed().await {
                Ok(_) => {
                    self.commit_index = *commit_index_rx.borrow_and_update();
                }
                Err(_) => {
                    return Ok(());
                }
            }
        }
    }

    fn log_size(&self) -> u64 {
        // We don't consider current commitIndex
        (self.commit_index - 1) - self.start_index
    }
}
