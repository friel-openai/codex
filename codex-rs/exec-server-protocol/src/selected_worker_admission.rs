//! Reserved wire types for a separately negotiated selected-worker admission.

use std::collections::HashMap;
use std::fmt;

use codex_file_system::FileSystemSandboxContext;
use codex_network_proxy::ManagedNetworkSandboxContext;
use codex_network_proxy::RemoteNetworkProxyLaunchConfig;
use codex_utils_path_uri::PathUri;
use serde::Deserialize;
use serde::Serialize;

use crate::ExecEnvPolicy;
use crate::ExecMetadata;
use crate::ExecParams;
use crate::ProcessId;
use crate::ShellSnapshotRequest;

pub const SELECTED_WORKER_PREPARE_METHOD: &str = "selectedWorkerAdmission/prepare";
pub const SELECTED_WORKER_START_METHOD: &str = "selectedWorkerAdmission/start";

/// A bearer token issued by one executor session; it must not be logged.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectedWorkerAdmissionToken {
    nonce: String,
    generation: u64,
}

impl SelectedWorkerAdmissionToken {
    pub fn new(nonce: String, generation: u64) -> Self {
        Self { nonce, generation }
    }

    pub fn nonce(&self) -> &str {
        &self.nonce
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }
}

impl fmt::Debug for SelectedWorkerAdmissionToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SelectedWorkerAdmissionToken([redacted])")
    }
}

/// The entire operation submitted to the peer, including its sandbox and environment.
///
/// Unknown top-level operation fields are rejected; nested schemas need their own validation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectedWorkerOperation {
    pub process_id: ProcessId,
    pub metadata: Option<ExecMetadata>,
    pub argv: Vec<String>,
    pub cwd: PathUri,
    pub env_policy: Option<ExecEnvPolicy>,
    pub shell_snapshot: Option<ShellSnapshotRequest>,
    pub env: HashMap<String, String>,
    pub tty: bool,
    pub pipe_stdin: bool,
    pub arg0: Option<String>,
    pub sandbox: Option<FileSystemSandboxContext>,
    pub enforce_managed_network: bool,
    pub managed_network: Option<ManagedNetworkSandboxContext>,
    pub network_proxy: Option<RemoteNetworkProxyLaunchConfig>,
}

impl fmt::Debug for SelectedWorkerOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SelectedWorkerOperation([redacted])")
    }
}

impl From<ExecParams> for SelectedWorkerOperation {
    fn from(value: ExecParams) -> Self {
        let ExecParams {
            process_id,
            metadata,
            argv,
            cwd,
            env_policy,
            shell_snapshot,
            env,
            tty,
            pipe_stdin,
            arg0,
            sandbox,
            enforce_managed_network,
            managed_network,
            network_proxy,
        } = value;
        Self {
            process_id,
            metadata,
            argv,
            cwd,
            env_policy,
            shell_snapshot,
            env,
            tty,
            pipe_stdin,
            arg0,
            sandbox,
            enforce_managed_network,
            managed_network,
            network_proxy,
        }
    }
}

impl From<SelectedWorkerOperation> for ExecParams {
    fn from(value: SelectedWorkerOperation) -> Self {
        let SelectedWorkerOperation {
            process_id,
            metadata,
            argv,
            cwd,
            env_policy,
            shell_snapshot,
            env,
            tty,
            pipe_stdin,
            arg0,
            sandbox,
            enforce_managed_network,
            managed_network,
            network_proxy,
        } = value;
        Self {
            process_id,
            metadata,
            argv,
            cwd,
            env_policy,
            shell_snapshot,
            env,
            tty,
            pipe_stdin,
            arg0,
            sandbox,
            enforce_managed_network,
            managed_network,
            network_proxy,
        }
    }
}

/// Requests a token for one exact selected-worker operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectedWorkerPrepareParams {
    pub operation: SelectedWorkerOperation,
}

/// A short-lived token; validity never implies a process has started or exited.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectedWorkerPrepareResponse {
    pub token: SelectedWorkerAdmissionToken,
    pub valid_for_ms: u64,
}

/// Requests one start using the exact operation bound to the token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectedWorkerStartParams {
    pub token: SelectedWorkerAdmissionToken,
    pub operation: SelectedWorkerOperation,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EnvironmentCapabilities;

    fn operation() -> SelectedWorkerOperation {
        ExecParams {
            process_id: ProcessId::from("selected-worker-test"),
            metadata: None,
            argv: vec!["echo".into(), "approved".into()],
            cwd: PathUri::from_host_native_path(std::env::current_dir().expect("cwd"))
                .expect("absolute cwd"),
            env_policy: None,
            shell_snapshot: None,
            env: HashMap::from([("TEST_SECRET".into(), "private".into())]),
            tty: false,
            pipe_stdin: false,
            arg0: None,
            sandbox: None,
            enforce_managed_network: false,
            managed_network: None,
            network_proxy: None,
        }
        .into()
    }

    #[test]
    fn legacy_capabilities_do_not_advertise_selected_worker_admission() {
        let capabilities: EnvironmentCapabilities =
            serde_json::from_value(serde_json::json!({})).expect("legacy capabilities");
        assert!(!capabilities.selected_worker_admission_v1);
        let encoded = serde_json::to_value(capabilities).expect("capabilities");
        assert!(encoded.get("selectedWorkerAdmissionV1").is_none());
    }

    #[test]
    fn operation_round_trip_rejects_unknown_fields_and_redacts_debug() {
        let operation = operation();
        let encoded = serde_json::to_value(&operation).expect("operation");
        let decoded: SelectedWorkerOperation =
            serde_json::from_value(encoded.clone()).expect("operation round trip");
        assert_eq!(decoded, operation);
        let mut changed = encoded;
        changed
            .as_object_mut()
            .expect("object")
            .insert("futureEnforcement".into(), serde_json::json!(true));
        assert!(serde_json::from_value::<SelectedWorkerOperation>(changed).is_err());
        assert!(!format!("{operation:?}").contains("private"));
        let token = SelectedWorkerAdmissionToken::new("private-token".into(), 1);
        assert!(!format!("{token:?}").contains("private-token"));
    }
}
