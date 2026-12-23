use super::*;
use pretty_assertions::assert_eq;

#[tokio::test]
async fn sqlite_only_native_mail_blocks_evicted_ownership_transfer() -> anyhow::Result<()> {
    let (harness, control, parent, child) = evicted_v2_child().await;
    let id = child.thread_id;
    control.ensure_no_ownership_transfer_mail(id).await?;
    control
        .send(SendRequest {
            caller: parent,
            target: AgentTarget::Id(id),
            resume_config: harness.config.clone(),
            input: AgentInput::Message {
                message: AgentMessage::Plaintext("original owner only".into()),
                mode: MessageDeliveryMode::QueueOnly,
                source_tool_call_id: Some("before-restart".into()),
                source_response_id: None,
            },
            start_options: Default::default(),
        })
        .await?;

    // A coordinator restart loses the runtime mailbox, not the accepted receipt.
    control.runtime.mailboxes.remove(id);
    assert_thread_not_loaded(&harness.manager, id).await;
    let db = harness.state_db.as_ref().unwrap();
    let queue = db.thread_queue();
    let pending = queue.pending_native_mail(id).await?;
    assert_eq!(pending.len(), 1);
    let error = control
        .ensure_no_ownership_transfer_mail(id)
        .await
        .expect_err("unread mail must stay with its original owner");
    assert!(error.to_string().contains("unread native mail"));
    assert_eq!(queue.pending_native_mail(id).await?, pending);
    assert_thread_not_loaded(&harness.manager, id).await;

    // A retired receipt still deduplicates retries but must not block a transfer.
    queue.confirm_native_mail(id, &pending[0].0).await?;
    control.ensure_no_ownership_transfer_mail(id).await?;
    Ok(())
}
