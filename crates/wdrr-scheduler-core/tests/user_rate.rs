//! Applications address the shared key directly without a storage dependency.
use std::{
    task::{Context, Poll, Waker},
    time::Duration,
};
use wdrr_scheduler_core::{
    ActorId, EffectiveUserId, ErrorCode, InspectionFuture, NamespaceId, PartitionKey, ProviderId,
    TenantId, UserRateCommand, UserRateFuture, UserRateInspectionRepository, UserRateKey,
    UserRateLimit, UserRateOutcome, UserRateRepository, UserRateScope, UserRateSnapshot,
};

struct Adapter;
impl UserRateRepository for Adapter {
    fn set_user_rate<'a>(&'a self, command: &'a UserRateCommand) -> UserRateFuture<'a> {
        Box::pin(async move {
            Ok(UserRateOutcome::AlreadyInRequestedState(UserRateSnapshot {
                rate: command.rate,
                version: 2,
                last_authorized_start_at: None,
                next_slot_at: None,
            }))
        })
    }
}
impl UserRateInspectionRepository for Adapter {
    fn user_rate<'a>(
        &'a self,
        _: &'a UserRateKey,
    ) -> InspectionFuture<'a, Option<UserRateSnapshot>> {
        Box::pin(async { Ok(None) })
    }
}

#[test]
fn object_safe_ports_accept_all_shared_targets_without_partition_surrogates() {
    let partition = PartitionKey::new(
        NamespaceId::new("sample").unwrap(),
        TenantId::new("tenant").unwrap(),
        ProviderId::new("provider").unwrap(),
    );
    let user = EffectiveUserId::new("user").unwrap();
    let writer: &dyn UserRateRepository = &Adapter;
    let reader: &dyn UserRateInspectionRepository = &Adapter;
    let mut cx = Context::from_waker(Waker::noop());
    for scope in [
        UserRateScope::ProviderOnly,
        UserRateScope::TenantGlobal,
        UserRateScope::NamespaceGlobal,
    ] {
        let command = UserRateCommand {
            key: scope.key(&partition, &user),
            actor: ActorId::new("operator").unwrap(),
            reason: ErrorCode::new("policy-change").unwrap(),
            rate: UserRateLimit::new(Duration::from_nanos(1001)).unwrap(),
        };
        let Poll::Ready(Ok(UserRateOutcome::AlreadyInRequestedState(snapshot))) =
            writer.set_user_rate(&command).as_mut().poll(&mut cx)
        else {
            panic!("expected ready desired-state receipt");
        };
        assert_eq!(snapshot.rate.start_interval(), Duration::from_micros(2));
        assert_eq!(snapshot.version, 2);
        assert_eq!(
            reader.user_rate(&command.key).as_mut().poll(&mut cx),
            Poll::Ready(Ok(None))
        );
    }
}
