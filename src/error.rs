use std::{num::ParseIntError, sync::Arc};

use object_store::{Error, path::Path};
use prost::{DecodeError, EncodeError};
use thiserror::Error;

use crate::{
    network::error::{ClientError, ServerError},
    proto::s2c::LeaderState,
};

#[derive(Error, Debug)]
pub enum S2cError {
    #[error("Io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Server error: {0}")]
    ServerError(#[from] ServerError),
    #[error("Client error: {0}")]
    ClientError(#[from] ClientError),
    #[error("Object store error: {0}")]
    ObjectStoreError(#[from] Arc<object_store::Error>),
    #[error(
        "Operation couldn't be completed because there is another leader with a newer epoch. Current: {:?}, other: {:?}",
        current_leader_state,
        other_leader_state
    )]
    StaleEpoch {
        current_leader_state: LeaderState,
        other_leader_state: LeaderState,
    },
    #[error("Violation: There is another leader with an identical epoch: {0}")]
    ConcurrentLeaders(#[from] object_store::Error),
    #[error("Violation: Leader fence was compacted")]
    LeaderFenceNotFound,
    #[error("Invalid protobuf {:?}", protobuf_str)]
    InvalidProtobuf { protobuf_str: String },
    #[error("Decode error: {0}")]
    DecodeError(#[from] DecodeError),
    #[error("Encode error: {0}")]
    EncodeError(#[from] EncodeError),
    #[error("Parse error: {0}")]
    ParseIntError(#[from] ParseIntError),
    #[error("Snapshot missing commit_index attribute")]
    MissingAtribute,
    #[error("Invalid path {0}")]
    InvalidPath(Path),
    #[error("Node Interrupted")]
    Interrupted,
    #[error(
        "Lease timeout * 2 * clock_drift_bound cannot exceed leadership timeout which is heartbeat_timeout * max_missed_heartbeats"
    )]
    InvalidLeaseTimeout,
}

pub fn is_transient(error: &Error) -> bool {
    match error {
        Error::Generic { source, store } => {
            let err_msg = source.to_string().to_lowercase();
            err_msg.contains("slowdown")
                || err_msg.contains("503")
                || err_msg.contains("timeout")
                || err_msg.contains("requesttimeout")
                || err_msg.contains("internalerror")
                || err_msg.contains("serviceunavailable")
                || err_msg.contains("skewed")
        }
        _ => false,
    }
}
