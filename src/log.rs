use crate::config::S2cOptions;
use crate::object_read_write::ObjectReadWrite;
use crate::paths::KeysResolver;

use moka::future::Cache;
use moka::policy::EvictionPolicy;
use object_store::path::Path;
use object_store::{Error, PutResult};
use prost::bytes::{Bytes, BytesMut};
use std::sync::Arc;
use tokio::io;
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::task::JoinHandle;

use futures::{StreamExt, TryStreamExt};

pub struct S2cLog {
    object_read_write: Arc<ObjectReadWrite>,
    key_resolver: KeysResolver,
    cache: Cache<u64, Bytes>,
}

impl S2cLog {
    pub fn new(
        object_read_write: Arc<ObjectReadWrite>,
        group_id: String,
        s2c_options: &'static S2cOptions,
    ) -> Self {
        Self {
            object_read_write,
            key_resolver: KeysResolver::new(group_id),
            cache: Cache::builder()
                .eviction_policy(EvictionPolicy::lru())
                .max_capacity(s2c_options.log_lru_cache_size as u64)
                .build(),
        }
    }

    pub async fn append(&self, index: u64, payload: Bytes) -> Result<PutResult, Error> {
        let path = Path::from(self.key_resolver.log_entry(index));
        let result = self
            .object_read_write
            .put_if_absent(path, payload.clone())
            .await?;
        self.cache.insert(index, payload).await;
        Ok(result)
    }

    pub async fn get_head(&self) -> Result<Option<u64>, Error> {
        let prefix = Path::from(self.key_resolver.log_prefix());
        let mut paths = self.object_read_write.list(&prefix).await?;
        paths.sort();
        // Smallest (most recent) is first
        if let Some(head) = paths.iter().take(1).collect::<Vec<_>>().pop() {
            return head
                .filename()
                .map(String::from)
                .ok_or_else(|| object_store::Error::Generic {
                    store: "",
                    source: Box::from(io::Error::new(
                        std::io::ErrorKind::InvalidFilename,
                        format!("invalid path: {:?}", head),
                    )),
                })?
                .parse::<u64>()
                .map_or_else(
                    |err| {
                        Err(object_store::Error::Generic {
                            store: "",
                            source: err.into(),
                        })
                    },
                    |num| Ok(Some(num)),
                );
        }

        Ok(None)
    }

    pub async fn get_at(&self, index: u64) -> Result<Option<Bytes>, Arc<Error>> {
        match self.cache.try_get_with(index, self._get_at(index)).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) => match *e {
                Error::NotFound { .. } => Ok(None),
                _ => Err(e),
            },
        }
    }

    pub async fn delete_range(&self, start: u64, end: u64) -> Result<(), Error> {
        let paths: Vec<Path> = (start..end)
            .map(|n: u64| self.key_resolver.log_entry(n).into())
            .collect();
        self.object_read_write.delete(paths).await
    }

    pub async fn new_replay(&self, start: u64) -> Result<LogReplay, object_store::Error> {
        match self
            .object_read_write
            .list(&Path::from(self.key_resolver.log_prefix()))
            .await
        {
            Ok(mut v) => {
                v.sort_by(|a, b| a.cmp(b).reverse());
                let start_path = Path::from(self.key_resolver.log_entry(start));
                let paths = v
                    .into_iter()
                    .skip_while(|p| !p.eq(&start_path))
                    .skip(1)
                    .collect::<Vec<Path>>();
                Ok(LogReplay::new(paths, self.object_read_write.clone()))
            }
            Err(e) => Err(e),
        }
    }

    async fn _get_at(&self, index: u64) -> Result<Bytes, Error> {
        let path = Path::from(self.key_resolver.log_entry(index));
        self.object_read_write.get_bytes(path).await
    }
}

pub struct LogReplay {
    paths: Vec<Path>,
    next_rx: Receiver<Result<Bytes, object_store::Error>>,
    next_tx: Option<Sender<Result<Bytes, object_store::Error>>>,
    object_read_write: Arc<ObjectReadWrite>,
}

impl LogReplay {
    pub fn new(paths: Vec<Path>, object_read_write: Arc<ObjectReadWrite>) -> Self {
        let (next_tx, next_rx) = mpsc::channel(100);
        Self {
            paths,
            next_rx,
            next_tx: Some(next_tx),
            object_read_write,
        }
    }

    pub fn start(&mut self) {
        match self.next_tx.take() {
            Some(tx) => {
                let mut paths: Vec<Path> = std::mem::take(&mut self.paths);
                let obj_rw = self.object_read_write.clone();
                tokio::spawn(async move {
                    loop {
                        let remaining = paths.len().min(10);
                        let chunk = paths.drain(..remaining);
                        let chunk_len = chunk.len();
                        if chunk_len == 0 {
                            break;
                        }

                        tokio_stream::iter(chunk)
                            .map(|p| async { obj_rw.get_bytes(p).await })
                            .buffered(chunk_len)
                            .for_each(|re| async {
                                let _ = tx.send(re).await;
                            })
                            .await;
                    }
                });
            }
            None => {}
        }
    }

    pub async fn next(&mut self) -> Option<Result<Bytes, object_store::Error>> {
        self.next_rx.recv().await
    }
}
