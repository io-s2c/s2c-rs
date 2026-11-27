use std::sync::Arc;

pub struct KeysResolver {
    group_prefix: String,
    log_prefix: String,
    snapshot_prefix: String,
}

impl KeysResolver {
    pub fn new(group_id: String) -> Self {
        let group_prefix = format!("s2c/{}/", group_id);
        let log_prefix = format!("{}log/", group_prefix);
        let snapshot_prefix = format!("{}/snapshot/", group_prefix);

        Self {
            group_prefix,
            log_prefix,
            snapshot_prefix,
        }
    }

    pub fn group_prefix(&self) -> String {
        self.group_prefix.clone()
    }
    pub fn log_prefix(&self) -> String {
        self.group_prefix.clone()
    }

    pub fn snapshot_prefix(&self) -> String {
        self.snapshot_prefix.clone()
    }

    pub fn log_entry(&self, index: u64) -> String {
        format!("{0}{1:020}", self.log_prefix(), Self::invert(index))
    }

    pub fn snapshot(&self, commit_idx: u64, epoch: u64) -> String {
        format!(
            "{}snapshot_{commit_idx:020}_{epoch:020}",
            self.group_prefix()
        )
    }

    fn invert(index: u64) -> u64 {
        u64::MAX - index
    }
}
