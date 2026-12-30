//! Verifies that refreshes consume their own causes and preserve concurrent work.

use super::*;
use opentelemetry::trace::TracerProvider;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use pretty_assertions::assert_eq;
use tracing_subscriber::prelude::*;

#[test]
fn login_with_reapplied_config_still_reloads_workers() {
    let refresh = McpRefresh::new();
    refresh.invalidate(McpRefreshReason::McpConfigReapplied);
    refresh.invalidate(McpRefreshReason::AccountPluginCacheChanged);
    assert!(!refresh.permits_worker_retry(/*interrupted*/ false));
    refresh.invalidate(McpRefreshReason::AccountLoginCompleted);
    assert!(refresh.permits_worker_retry(/*interrupted*/ false));
    let mut claimed = refresh.claim(ThreadId::new()).expect("pending login");
    assert!(claimed.reloads_admitted_workers());
    claimed.mark_published();
    drop(claimed);
    assert!(!refresh.permits_worker_retry(/*interrupted*/ false));
}

#[test]
fn directory_updates_cannot_erase_concurrent_mcp_refusals() {
    let inventory = McpRefresh::new();
    inventory.invalidate(McpRefreshReason::ExecutorCapabilityInventoryChanged);
    assert!(inventory.blocks_workspace_recheck());
    assert!(inventory.permits_inventory_retry());
    assert!(!inventory.permits_worker_retry(true));
    inventory.invalidate(McpRefreshReason::UserConfigReapplied);
    assert!(inventory.permits_inventory_retry());
    inventory.invalidate(McpRefreshReason::McpConfigReloaded);
    assert!(!inventory.permits_inventory_retry());
    let mut claim = inventory.claim(ThreadId::new()).unwrap();
    assert!(!inventory.is_pending());
    assert!(!inventory.permits_worker_retry(true));
    inventory.invalidate(McpRefreshReason::ExecutorCapabilityInventoryChanged);
    assert!(!inventory.permits_inventory_retry());
    claim.mark_published();
    drop(claim);
    assert!(inventory.permits_inventory_retry());

    let refresh = McpRefresh::new();
    refresh.invalidate(McpRefreshReason::CurrentEnvironmentsChanged);
    refresh.invalidate(McpRefreshReason::EnvironmentBindingsChanged);
    assert!(!refresh.blocks_workspace_recheck());
    assert!(!refresh.permits_worker_retry(false));
    refresh.invalidate(McpRefreshReason::McpConfigReapplied);
    assert!(refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::AccountLoginCompleted);
    assert!(!refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::McpConfigReloaded);
    assert!(refresh.blocks_workspace_recheck());
}

#[test]
fn unchanged_user_reload_preserves_only_fresh_worker_verification() {
    let refresh = McpRefresh::new();
    refresh.invalidate(McpRefreshReason::UserConfigReapplied);
    assert!(refresh.permits_worker_retry(false));
    assert!(refresh.permits_worker_retry(true));
    assert!(!refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::RequestedWorkerVerified);
    assert!(refresh.permits_worker_retry(false));
    assert!(!refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::McpConfigReapplied);
    assert!(!refresh.permits_worker_retry(false));
    assert!(refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::RuntimeAuthChanged);
    assert!(refresh.permits_worker_retry(false));
    assert!(!refresh.blocks_workspace_recheck());

    for cause in [
        McpRefreshReason::UserConfigReloaded,
        McpRefreshReason::UserConfigFilesReloaded,
        McpRefreshReason::McpConfigReloaded,
        McpRefreshReason::EnvironmentBindingsChanged,
        McpRefreshReason::SessionPermissionsGranted,
        McpRefreshReason::AccountLoggedOut,
        McpRefreshReason::PreviousRefreshUnpublished,
    ] {
        let mixed = McpRefresh::new();
        mixed.invalidate(McpRefreshReason::UserConfigReapplied);
        mixed.invalidate(McpRefreshReason::RequestedWorkerVerified);
        mixed.invalidate(cause);
        assert!(!mixed.permits_worker_retry(false));
        assert!(!mixed.permits_worker_retry(true));
    }
}

#[test]
fn worker_verification_never_masks_a_pending_policy_change() {
    for (extra, retry) in [
        (None, true),
        (Some(McpRefreshReason::McpConfigReloaded), false),
        (Some(McpRefreshReason::CurrentEnvironmentsChanged), false),
        (Some(McpRefreshReason::PreviousRefreshUnpublished), false),
        (Some(McpRefreshReason::AccountLoggedOut), false),
    ] {
        let refresh = McpRefresh::new();
        refresh.invalidate(McpRefreshReason::RequestedWorkerVerified);
        refresh.invalidate(McpRefreshReason::EnvironmentBindingsChanged);
        refresh.invalidate(McpRefreshReason::ExecutorCapabilityInventoryChanged);
        if let Some(reason) = extra {
            refresh.invalidate(reason);
        }
        assert!(!refresh.permits_worker_retry(true));
        let claim = refresh.claim(ThreadId::new()).unwrap();
        assert_eq!(refresh.permits_worker_retry(true), retry);
        refresh.invalidate(McpRefreshReason::ExecutorCapabilityInventoryChanged);
        assert!(!refresh.permits_worker_retry(true));
        refresh.invalidate(McpRefreshReason::EnvironmentBindingsChanged);
        assert!(!refresh.permits_worker_retry(true));
        drop(claim);
        assert!(!refresh.permits_worker_retry(true));
    }

    let refresh = McpRefresh::new();
    refresh.invalidate(McpRefreshReason::RequestedWorkerVerified);
    assert!(refresh.permits_worker_retry(/*interrupted*/ false));
    assert!(refresh.permits_worker_retry(/*interrupted*/ true));
    assert!(!refresh.blocks_workspace_recheck());
    refresh.invalidate(McpRefreshReason::McpConfigReapplied);
    assert!(!refresh.permits_worker_retry(/*interrupted*/ false));
    refresh.invalidate(McpRefreshReason::AccountAuthReloaded);
    assert!(refresh.permits_worker_retry(/*interrupted*/ false));
    refresh.invalidate(McpRefreshReason::CurrentEnvironmentsChanged);
    assert!(!refresh.permits_worker_retry(/*interrupted*/ false));
    assert!(!refresh.permits_worker_retry(/*interrupted*/ true));
}

#[test]
fn credential_refresh_never_masks_a_pending_policy_change() {
    let refresh = McpRefresh::new();
    assert!(!refresh.permits_worker_retry(/*interrupted*/ false));
    assert!(refresh.permits_worker_retry(/*interrupted*/ true));
    for cause in [
        McpRefreshReason::AccountAuthReloaded,
        McpRefreshReason::AccountLoginCompleted,
        McpRefreshReason::AuthChangeNotification,
        McpRefreshReason::RuntimeAuthChanged,
    ] {
        refresh.invalidate(cause);
        assert!(refresh.permits_worker_retry(/*interrupted*/ false));
        assert!(refresh.permits_worker_retry(/*interrupted*/ true));
    }
    for cause in [
        McpRefreshReason::AccountLoggedOut,
        McpRefreshReason::AccountWorkspaceSwitched,
        McpRefreshReason::McpConfigReloaded,
        McpRefreshReason::EnvironmentBindingsChanged,
        McpRefreshReason::SessionPermissionsGranted,
        McpRefreshReason::ServerStartupFailed,
        McpRefreshReason::PreviousRefreshUnpublished,
    ] {
        let mixed = McpRefresh::new();
        mixed.invalidate(McpRefreshReason::RuntimeAuthChanged);
        mixed.invalidate(cause);
        assert!(!mixed.permits_worker_retry(/*interrupted*/ false));
        assert!(!mixed.permits_worker_retry(/*interrupted*/ true));
    }
}

#[test]
fn next_turn_reprojection_is_not_claimed_by_prewarm() {
    let refresh = McpRefresh::new();
    let thread_id = ThreadId::new();
    refresh.request_for_next_turn();
    refresh.request_for_next_turn();
    assert!(refresh.claim(thread_id).is_none());
    refresh.invalidate(McpRefreshReason::McpConfigReloaded);
    let mut prewarm = refresh.claim(thread_id).expect("unrelated refresh");
    prewarm.published = true;
    drop(prewarm);
    assert!(refresh.claim_for_turn_start());
    assert!(!refresh.claim_for_turn_start());
}

#[test]
fn refresh_keeps_concurrent_invalidations_and_restores_unpublished_causes() {
    let thread_id = ThreadId::new();
    let refresh = McpRefresh::new();
    refresh.invalidate(McpRefreshReason::McpConfigReloaded);
    let claimed = refresh.claim(thread_id).expect("pending");
    refresh.invalidate(McpRefreshReason::RuntimeAuthChanged);
    drop(claimed);

    let mut retry = refresh.claim(thread_id).expect("retry");
    assert_eq!(
        retry.reasons,
        BTreeSet::from([
            McpRefreshReason::RuntimeAuthChanged,
            McpRefreshReason::McpConfigReloaded,
            McpRefreshReason::PreviousRefreshUnpublished
        ])
    );
    refresh.invalidate(McpRefreshReason::RuntimeAuthChanged);
    retry.published = true;
    drop(retry);

    let mut next = refresh.claim(thread_id).expect("new invalidation");
    assert_eq!(
        next.reasons,
        BTreeSet::from([McpRefreshReason::RuntimeAuthChanged])
    );
    next.published = true;
    drop(next);
    assert!(refresh.claim(thread_id).is_none());
}

#[tokio::test]
async fn wait_overlaps_hold_on_same_gate() -> anyhow::Result<()> {
    let exported = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exported.clone())
        .build();
    let subscriber = tracing_subscriber::registry().with(
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("mcp-refresh-test"))
            .with_filter(tracing_subscriber::filter::filter_fn(
                codex_otel::OtelProvider::trace_export_filter,
            )),
    );
    let _interest_cache_guard =
        tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let _subscriber_guard = tracing::subscriber::set_default(subscriber);
    let refresh = McpRefresh::new();

    let owner = refresh.acquire("background").await?;
    let mut waiter = Box::pin(refresh.acquire("turn"));
    assert!(futures::poll!(waiter.as_mut()).is_pending());
    drop(owner);
    drop(waiter.await?);

    let spans = exported.get_finished_spans()?;
    let gate = opentelemetry::KeyValue::new("mcp.refresh.gate_id", refresh.gate_id.to_string());
    let span = |name: &str, operation: &'static str| {
        let op = opentelemetry::KeyValue::new("mcp.refresh.operation", operation);
        spans
            .iter()
            .find(|s| s.name == name && s.attributes.contains(&op) && s.attributes.contains(&gate))
            .expect("exported permit span")
    };
    let hold = span("mcp.runtime.refresh_hold", "background");
    let wait = span("mcp.runtime.refresh_wait", "turn");
    let next = span("mcp.runtime.refresh_hold", "turn");
    assert!(hold.start_time <= wait.start_time);
    assert!(wait.start_time <= hold.end_time);
    assert!(hold.end_time <= wait.end_time);
    assert!(wait.end_time <= next.start_time);
    Ok(())
}
