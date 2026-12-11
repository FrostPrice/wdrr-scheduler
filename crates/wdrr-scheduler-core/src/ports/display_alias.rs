use crate::{ActorId, DisplayAlias, EffectiveUserId, ErrorCode, PartitionKey, PolicyControlFuture};

/// An exact provider partition or effective-user queue and its audit context.
#[derive(Debug, Clone)]
pub struct DisplayAliasCommand {
    pub partition: PartitionKey,
    pub user: Option<EffectiveUserId>,
    pub actor: ActorId,
    pub reason: ErrorCode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisplayAliasUpdate {
    Missing,
    Unchanged,
    Updated,
}

pub trait DisplayAliasRepository: Send + Sync {
    /// Apply a desired alias, with `None` clearing an existing value.
    fn set_display_alias<'a>(
        &'a self,
        command: &'a DisplayAliasCommand,
        alias: Option<&'a DisplayAlias>,
    ) -> PolicyControlFuture<'a, DisplayAliasUpdate>;
}
