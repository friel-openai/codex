//! `thread/delete` request handling.

use super::thread_processor::unsupported_thread_store_operation;
use super::*;
use codex_protocol::protocol::ThreadSource;

impl ThreadRequestProcessor {
    pub(crate) async fn thread_delete(
        &self,
        request_id: ConnectionRequestId,
        params: ThreadDeleteParams,
    ) -> Result<Option<ClientResponsePayload>, JSONRPCErrorError> {
        let mut deleted_thread_ids = Vec::new();
        let result = {
            let _thread_list_state_permit = self.acquire_thread_list_state_permit().await?;
            self.thread_delete_response(params, &mut deleted_thread_ids)
                .await
        };
        match result {
            Ok(response) => {
                self.outgoing
                    .send_response(request_id.clone(), response)
                    .await;
                self.send_thread_deleted_notifications(deleted_thread_ids)
                    .await;
                Ok(None)
            }
            Err(error) => {
                self.send_thread_deleted_notifications(deleted_thread_ids)
                    .await;
                Err(error)
            }
        }
    }

    async fn thread_delete_response(
        &self,
        params: ThreadDeleteParams,
        deleted_thread_ids: &mut Vec<String>,
    ) -> Result<ThreadDeleteResponse, JSONRPCErrorError> {
        let thread_id = ThreadId::from_string(&params.thread_id)
            .map_err(|err| invalid_request(format!("invalid thread id: {err}")))?;

        let current_agent_membership = self
            .thread_manager
            .prepare_current_agent_membership_eviction(thread_id)
            .await
            .map_err(|err| {
                internal_error(format!(
                    "failed to prepare thread subtree {thread_id} for delete: {err}"
                ))
            })?;
        let mut thread_ids = current_agent_membership.candidate_thread_ids().to_vec();

        // A saved side chat has its own registry. The parent handle deliberately
        // excludes identities outside the parent's spawn tree, even if attached.
        let mut memberships = vec![current_agent_membership];
        let local_store = self.local_store();
        let includes_saved_side_chats = params
            .saved_side_chat_ids
            .as_ref()
            .is_some_and(|children| !children.is_empty());
        for child in params.saved_side_chat_ids.into_iter().flatten() {
            if local_store.is_none() {
                return Err(invalid_request(
                    "saved side chat deletion requires a local thread store",
                ));
            }
            let child = ThreadId::from_string(&child)
                .map_err(|err| invalid_request(format!("invalid saved side chat id: {err}")))?;
            let saved = self
                .thread_store
                .read_thread(StoreReadThreadParams {
                    thread_id: child,
                    include_archived: true,
                    include_history: false,
                })
                .await
                .map_err(thread_store_delete_error)?;
            if saved.attached_to_thread_id != Some(thread_id)
                || saved.forked_from_id != Some(thread_id)
                || !matches!(
                    saved.thread_source.as_ref(),
                    Some(ThreadSource::Feature(source)) if source == ThreadSource::TUI_SIDE_CHAT
                )
            {
                return Err(invalid_request(format!(
                    "Thread {child} is an attachment outside the TUI sidebar for {thread_id}. Remove it before deleting the conversation."
                )));
            }
            if thread_ids.contains(&child) {
                continue;
            }
            let membership = self
                .thread_manager
                .prepare_current_agent_membership_eviction(child)
                .await
                .map_err(|err| {
                    internal_error(format!(
                        "failed to prepare side chat {child} for delete: {err}"
                    ))
                })?;
            thread_ids.extend_from_slice(membership.candidate_thread_ids());
            memberships.push(membership);
        }
        let mut captured = Vec::new();
        let mut seen = HashSet::new();
        for membership in &memberships {
            for id in membership
                .current_ids_with_current_only_descendants(membership.candidate_thread_ids())
            {
                if !seen.insert(id) {
                    return Err(invalid_request(format!(
                        "overlapping thread ownership for {id}"
                    )));
                }
                captured.push((id, membership));
            }
        }
        // After a failed batch cleanup the only remaining evidence of the root may
        // be a saved side chat. Count it only after verifying its parent and source.
        self.validate_root_thread_delete(thread_id, thread_ids.len() > 1)
            .await?;
        let captured_thread_ids = captured.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        if let Some(store) = local_store {
            store
                .preflight_delete_threads(&captured_thread_ids, includes_saved_side_chats)
                .await
                .map_err(thread_store_delete_error)?;
        }
        for (thread_id_to_delete, membership) in captured {
            let identity_preserved = membership
                .unload_candidate_runtime_preserving_identity(thread_id_to_delete)
                .await
                .map_err(|err| {
                    internal_error(format!(
                        "failed to prepare thread {thread_id_to_delete} for delete: {err}"
                    ))
                })?;
            if identity_preserved {
                self.finalize_thread_teardown(thread_id_to_delete).await;
                if let Some(log_db) = self.log_db.as_ref() {
                    log_db.flush().await;
                }
            } else {
                self.prepare_thread_for_delete(thread_id_to_delete).await?;
            }
        }

        let candidate_thread_id_set = thread_ids.iter().copied().collect::<HashSet<_>>();
        let mut delete_order: Vec<_> = thread_ids.iter().skip(1).rev().copied().collect();
        delete_order.push(thread_id);
        // Missing rollouts can still own host data. Include every captured identity, but append
        // current-only descendants so they do not become independent partial successes before
        // their persisted ancestors are deleted.
        delete_order.extend(
            captured_thread_ids
                .iter()
                .filter(|thread_id| !candidate_thread_id_set.contains(thread_id))
                .copied(),
        );

        let delete_outcome = self
            .thread_store
            .delete_threads_with_outcome(StoreDeleteThreadsParams {
                thread_ids: delete_order,
            })
            .await
            .map_err(thread_store_delete_error)?;

        let reconciliation_seeds = if delete_outcome.failure.is_none() {
            thread_ids.as_slice()
        } else {
            delete_outcome.deleted_thread_ids.as_slice()
        };
        let mut reconciled_thread_ids = Vec::new();
        for membership in memberships {
            let ids = membership.current_ids_with_current_only_descendants(reconciliation_seeds);
            if let Err(err) = membership.evict_exact(&ids).await {
                warn!(
                    "deleted thread {thread_id} and retired its current identities, but runtime shutdown reported an error: {err}"
                );
            }
            reconciled_thread_ids.extend(ids);
        }

        deleted_thread_ids.extend(
            reconciled_thread_ids
                .iter()
                .filter(|thread_id| !candidate_thread_id_set.contains(thread_id))
                .map(ToString::to_string),
        );
        let reconciled_thread_ids = reconciled_thread_ids.into_iter().collect::<HashSet<_>>();
        deleted_thread_ids.extend(
            thread_ids[1..]
                .iter()
                .rev()
                .chain(thread_ids.first())
                .filter(|thread_id| reconciled_thread_ids.contains(thread_id))
                .map(ToString::to_string),
        );

        if let Some(failure) = delete_outcome.failure {
            return Err(thread_store_delete_error(failure.error));
        }

        Ok(ThreadDeleteResponse {})
    }

    async fn send_thread_deleted_notifications(&self, deleted_thread_ids: Vec<String>) {
        for thread_id in deleted_thread_ids {
            self.outgoing
                .send_server_notification(ServerNotification::ThreadDeleted(
                    ThreadDeletedNotification { thread_id },
                ))
                .await;
        }
    }

    async fn validate_root_thread_delete(
        &self,
        thread_id: ThreadId,
        has_descendants: bool,
    ) -> Result<(), JSONRPCErrorError> {
        if let Ok(thread) = self.thread_manager.get_thread(thread_id).await {
            if !thread.config_snapshot().await.ephemeral {
                return Ok(());
            }
            return Err(invalid_request(format!(
                "thread is not persisted and cannot be deleted: {thread_id}"
            )));
        }
        match self
            .thread_store
            .read_thread(StoreReadThreadParams {
                thread_id,
                include_archived: true,
                include_history: false,
            })
            .await
        {
            Ok(_) => Ok(()),
            Err(error)
                if matches!(&error, ThreadStoreError::ThreadNotFound { .. })
                    || matches!(
                        &error,
                        ThreadStoreError::InvalidRequest { message }
                            if message == &format!("no rollout found for thread id {thread_id}")
                    ) =>
            {
                if has_descendants {
                    return Ok(());
                }
                if let Some(state_db) = self.state_db.as_ref()
                    && state_db
                        .has_thread_deletion_state(thread_id)
                        .await
                        .map_err(|err| {
                            internal_error(format!(
                                "failed to read app-server state for {thread_id}: {err}"
                            ))
                        })?
                {
                    return Ok(());
                }

                if let Some(local_store) = self.local_store()
                    && local_store
                        .has_owned_thread_images(thread_id)
                        .await
                        .map_err(|error| {
                            internal_error(format!(
                                "failed to inspect thread image owners: {error}"
                            ))
                        })?
                {
                    return Ok(());
                }

                Err(thread_store_delete_error(error))
            }
            Err(err) => Err(thread_store_delete_error(err)),
        }
    }

    async fn prepare_thread_for_delete(
        &self,
        thread_id: ThreadId,
    ) -> Result<(), JSONRPCErrorError> {
        self.prepare_thread_for_removal(thread_id, "delete").await?;
        if let Some(log_db) = self.log_db.as_ref() {
            log_db.flush().await;
        }
        Ok(())
    }
}

fn thread_store_delete_error(err: ThreadStoreError) -> JSONRPCErrorError {
    match err {
        ThreadStoreError::ThreadNotFound { thread_id } => {
            invalid_request(format!("thread not found: {thread_id}"))
        }
        ThreadStoreError::InvalidRequest { message } | ThreadStoreError::Conflict { message } => {
            invalid_request(message)
        }
        ThreadStoreError::Unsupported { operation } => {
            unsupported_thread_store_operation(operation)
        }
        err => internal_error(format!("failed to delete thread: {err}")),
    }
}
