use codex_exec_server_protocol::EnvironmentInfo;

/// A peer capability observation is not an admission proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SelectedWorkerAdmissionError {
    #[error("selected-worker admission capability is unknown")]
    Unknown,
    #[error("executor does not support selected-worker admission")]
    UnsupportedAdmission,
    #[error("selected-worker admission is not implemented")]
    AdmissionNotImplemented,
}

/// Rejects unproven admission without starting an RPC or treating unknown as empty.
///
/// A future implementation must retain the bound registration and its admission through
/// required MCP verification and execution dispatch. Advertising the bit is not proof.
pub fn require_selected_worker_admission(
    info: Option<&EnvironmentInfo>,
) -> Result<(), SelectedWorkerAdmissionError> {
    let Some(info) = info else {
        return Err(SelectedWorkerAdmissionError::Unknown);
    };
    if !info.capabilities.selected_worker_admission_v1 {
        return Err(SelectedWorkerAdmissionError::UnsupportedAdmission);
    }
    Err(SelectedWorkerAdmissionError::AdmissionNotImplemented)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_unsupported_and_advertised_peers_do_not_grant_admission() {
        assert_eq!(
            require_selected_worker_admission(None),
            Err(SelectedWorkerAdmissionError::Unknown)
        );
        let mut info = EnvironmentInfo::local();
        assert_eq!(
            require_selected_worker_admission(Some(&info)),
            Err(SelectedWorkerAdmissionError::UnsupportedAdmission)
        );
        info.capabilities.selected_worker_admission_v1 = true;
        assert_eq!(
            require_selected_worker_admission(Some(&info)),
            Err(SelectedWorkerAdmissionError::AdmissionNotImplemented)
        );
    }
}
