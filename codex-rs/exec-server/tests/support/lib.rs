use codex_exec_server::EnvironmentManager;
use codex_http_client::HttpClientFactory;
use codex_http_client::OutboundProxyPolicy;
use futures::SinkExt;
use futures::StreamExt;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

pub mod relay;

/// Builds a manager without environments using the legacy outbound HTTP policy.
pub fn environment_manager_without_environments() -> EnvironmentManager {
    EnvironmentManager::without_environments(HttpClientFactory::new(
        OutboundProxyPolicy::ReqwestDefault,
    ))
}

/// A local executor fixture that records process starts after the initialize handshake.
pub async fn counting_executor() -> anyhow::Result<(String, Arc<AtomicUsize>, JoinHandle<()>)> {
    counting_executor_inner(false).await
}

/// Returns a synthetic executor whose metadata RPC reports an I/O failure.
pub async fn counting_executor_with_metadata_error()
-> anyhow::Result<(String, Arc<AtomicUsize>, JoinHandle<()>)> {
    counting_executor_inner(true).await
}

async fn counting_executor_inner(
    metadata_error: bool,
) -> anyhow::Result<(String, Arc<AtomicUsize>, JoinHandle<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("ws://{}", listener.local_addr()?);
    let starts = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&starts);
    let task = tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut websocket) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        while let Some(Ok(Message::Text(text))) = websocket.next().await {
            let Ok(request) = serde_json::from_str::<serde_json::Value>(&text) else {
                continue;
            };
            let Some(id) = request.get("id") else {
                continue;
            };
            if metadata_error && request["method"] == "fs/getMetadata" {
                let response = serde_json::json!({
                    "id": id,
                    "error": {"code": -32000, "message": "synthetic I/O failure: /private/file"},
                });
                if websocket
                    .send(Message::Text(response.to_string().into()))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
            let result = match request["method"].as_str() {
                Some("initialize") => serde_json::json!({"sessionId": "counting-executor"}),
                Some("environment/info") => {
                    serde_json::json!({"shell": {"name": "bash", "path": "/bin/bash"}, "capabilities": {"environmentConfigRead": true}})
                }
                Some("process/start") => {
                    observed.fetch_add(1, Ordering::SeqCst);
                    serde_json::json!({"processId": request["params"]["processId"], "sandboxType": "none"})
                }
                _ => serde_json::json!({}),
            };
            let response = serde_json::json!({"id": id, "result": result});
            if websocket
                .send(Message::Text(response.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    Ok((url, starts, task))
}
