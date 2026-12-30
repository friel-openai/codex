//! Restores image payloads in a selected history page using each item's physical rollout.

use std::collections::BTreeMap;

use codex_app_server_protocol::DynamicToolCallOutputContentItem;
use codex_app_server_protocol::GeneratedImageRef;
use codex_app_server_protocol::ImageReference;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::UserInput;
use codex_rollout::RolloutImageFields;
use codex_rollout::UNAVAILABLE_IMAGE_TEXT;

use super::super::LocalThreadStore;
use super::super::rollout_image_hydration::hydrate_source;
use super::super::rollout_lineage::HistoryPageWalk;
use super::super::rollout_lineage::RolloutLineage;
use super::super::rollout_lineage::WalkStep;
use super::thread_history_error;
use crate::StoredThreadItem;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

/// Controls image loading for a local history read.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum ImageHydration {
    /// Resolve all private references before returning items.
    #[default]
    Eager,
    /// Leave user and generated images for projection into client-facing image references.
    DeferDisplay,
    /// Resolve only this content index, preserving the positions of missing siblings.
    Single(usize),
}

impl ImageHydration {
    /// Resolve display images now unless the caller will project public image references.
    pub fn for_display(defer_images: bool) -> Self {
        if defer_images {
            Self::DeferDisplay
        } else {
            Self::Eager
        }
    }
}

/// A later update can replace an item's payload after rotation. Its images
/// belong to the source of that update, not to the turn's opening segment.
pub(super) async fn hydrate_stored_items<'a>(
    store: &LocalThreadStore,
    lineage: &RolloutLineage,
    items: impl IntoIterator<Item = &'a mut StoredThreadItem>,
    images: ImageHydration,
) -> ThreadStoreResult<()> {
    let payloads = items
        .into_iter()
        .map(|item| (Some(item.updated_at_ordinal), &mut item.payload))
        .collect::<Vec<_>>();
    hydrate_projected_payloads(store, lineage, payloads, images).await
}

/// Batches typed references by segment so each distinct blob is read once per source.
pub(super) async fn hydrate_projected_payloads<'a>(
    store: &LocalThreadStore,
    lineage: &RolloutLineage,
    items: impl IntoIterator<Item = (Option<u64>, &'a mut ThreadItemPayload)>,
    images: ImageHydration,
) -> ThreadStoreResult<()> {
    let mut references = Vec::new();
    for (ordinal, item) in items {
        let defer = images == ImageHydration::DeferDisplay
            && matches!(
                item,
                ThreadItemPayload::UserMessage { .. } | ThreadItemPayload::ImageGeneration(_)
            );
        let mut fields = Vec::new();
        visit_projected_images(item, images, &mut RolloutImageFields::Collect(&mut fields));
        if defer {
            // Reject malformed private references even when the bytes will be read later.
            for field in fields {
                field.digest().map_err(thread_history_error)?;
            }
            continue;
        }
        if fields.iter().any(|field| field.is_reference()) {
            references.push((ordinal, item));
        }
    }
    if references.is_empty() {
        return Ok(());
    }

    // A certified projection represents every physical range by one synthetic
    // root. Resolve only through the oldest requested image before reading blobs.
    let resolved;
    let lineage = if let [root] = lineage.segments()
        && root.physical_size.is_none()
        && root.start_ordinal() == 0
        && let Some(oldest) = references.iter().filter_map(|(ordinal, _)| *ordinal).min()
    {
        let mut walk = HistoryPageWalk::new(store, root.thread_id()).await?;
        if walk.root_rollout_id() != lineage.root_rollout_id()
            || walk.root_path() != lineage.leaf_path()
        {
            return Err(ThreadStoreError::Conflict {
                message: "selected rollout changed while loading images".to_string(),
            });
        }
        resolved = loop {
            match walk.next_older().await? {
                WalkStep::FullResolution => break walk.resolve_full().await?,
                WalkStep::End => break walk.into_lineage(),
                WalkStep::Segment if walk.current().start_ordinal() <= oldest => {
                    break walk.into_lineage();
                }
                WalkStep::Segment => {}
            }
        };
        &resolved
    } else {
        lineage
    };
    let mut groups = BTreeMap::<_, Vec<_>>::new();
    for (ordinal, item) in references {
        let segment = ordinal.and_then(|ordinal| lineage.segment_index_for_ordinal(ordinal));
        groups.entry(segment).or_default().push(item);
    }

    for (segment, mut payloads) in groups {
        let mut fields = Vec::new();
        for item in &mut payloads {
            visit_projected_images(item, images, &mut RolloutImageFields::Collect(&mut fields));
        }
        let path = segment
            .and_then(|index| lineage.segments().get(index))
            .map(|segment| segment.rollout_path.as_path());
        let unavailable =
            hydrate_source(&store.config.codex_home, path, &lineage.reads, fields).await?;
        if !unavailable.is_empty() {
            for item in payloads {
                visit_projected_images(
                    item,
                    images,
                    &mut RolloutImageFields::Unavailable(&unavailable),
                );
            }
        }
    }
    Ok(())
}

/// Visits projected images in their enclosing parts so an unavailable image can become text.
fn visit_projected_images<'a>(
    item: &'a mut ThreadItemPayload,
    images: ImageHydration,
    fields: &mut RolloutImageFields<'a, '_>,
) {
    match item {
        ThreadItemPayload::UserMessage { content, .. } => {
            let parts = match images {
                ImageHydration::Single(index) => content.get_mut(index..=index).unwrap_or_default(),
                _ => content.as_mut_slice(),
            };
            fields.data_urls(
                parts,
                |part| match part {
                    UserInput::Image {
                        image: ImageReference::Inline { url },
                        ..
                    } => Some(url),
                    _ => None,
                },
                || UserInput::Text {
                    text: String::from(UNAVAILABLE_IMAGE_TEXT),
                    text_elements: Vec::new(),
                },
            );
        }
        ThreadItemPayload::ImageGeneration(item) => {
            if !matches!(images, ImageHydration::Single(index) if index != 0)
                && let GeneratedImageRef::Inline { result } = &mut item.image
            {
                fields.base64(result);
            }
        }
        _ if matches!(images, ImageHydration::Single(_)) => {}
        ThreadItemPayload::FunctionCallOutput { output, .. } => fields.function_output(output),
        ThreadItemPayload::DynamicToolCall {
            content_items: Some(content),
            ..
        } => {
            fields.data_urls(
                content,
                |part| match part {
                    DynamicToolCallOutputContentItem::InputImage { image_url } => Some(image_url),
                    _ => None,
                },
                || DynamicToolCallOutputContentItem::InputText {
                    text: String::from(UNAVAILABLE_IMAGE_TEXT),
                },
            );
        }
        _ => {}
    }
}
