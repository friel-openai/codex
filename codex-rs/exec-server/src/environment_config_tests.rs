use super::*;
use pretty_assertions::assert_eq;
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::sleep;

fn mcp_response(config: &[&str], requirements: &[&str]) -> EnvironmentConfigReadResponse {
    let cwd = PathUri::from_abs_path(&AbsolutePathBuf::current_dir().expect("cwd"));
    let stack = |layers: &[&str]| EnvironmentConfigLayerStack {
        layers: layers
            .iter()
            .map(|toml| EnvironmentConfigLayer {
                source: "test".into(),
                base_dir: cwd.clone(),
                toml: (*toml).to_string(),
            })
            .collect(),
        cloud_insertion_index: layers.len(),
    };
    EnvironmentConfigReadResponse {
        user_home_dir: None,
        codex_home_dir: cwd.clone(),
        hostname: Some("test-host".into()),
        config: stack(config),
        requirements: stack(requirements),
    }
}

#[test]
fn strict_empty_mcp_read_rejects_all_declarations_and_invalid_layers() {
    assert!(require_empty_executor_mcp_response(mcp_response(&[], &[])).is_ok());
    assert!(require_empty_executor_mcp_response(mcp_response(&["[mcp_servers]"], &[])).is_ok());
    for config in [
        "[mcp_servers.required]\nurl='http://127.0.0.1:9'\nrequired=true",
        "[mcp_servers.disabled]\ncommand='ignored'\nrequired=true\nenabled=false",
        "[mcp_servers.optional]\ncommand='ignored'\nrequired=false",
        "mcp_servers='invalid'",
        "[mcp_servers",
    ] {
        assert!(require_empty_executor_mcp_response(mcp_response(&[config], &[])).is_err());
    }
    assert!(require_empty_executor_mcp_response(mcp_response(&[], &["[mcp_servers"])).is_err());
    let oversized = format!("value='{}'", "x".repeat(1024 * 1024));
    assert!(require_empty_executor_mcp_response(mcp_response(&[&oversized], &[])).is_err());
}

#[test]
fn http_projection_is_reusable_but_not_empty_with_optional_worker_stdio() {
    for enabled in [true, false] {
        let config = format!("[worker]\ncommand='local-only'\nenabled={enabled}");
        let mut only = toml::from_str::<toml::Value>(&config).unwrap();
        assert!(retain_supported_http_servers(&mut only, false));
        assert!(only.as_table().unwrap().is_empty());
        let declared = format!("[mcp_servers.worker]\ncommand='local-only'\nenabled={enabled}");
        assert!(require_empty_executor_mcp_response(mcp_response(&[&declared], &[])).is_err());

        let mut mixed: toml::Value =
            toml::from_str(&format!("{config}\n[http]\nurl='http://127.0.0.1:9'")).unwrap();
        assert!(retain_supported_http_servers(&mut mixed, false));
        assert_eq!(mixed.as_table().unwrap().len(), 1);
        assert!(mixed.get("http").is_some());
    }
}

#[test]
fn http_discovery_is_incomplete_if_a_filtered_server_could_require_authority() {
    for value in [
        "[required]\ncommand='server'\nrequired=true",
        "[required]\ncommand='server'\nenabled=false\nrequired=true",
        "[bad]\ncommand=false",
        "[other]\ncommand='server'\nenvironment_id='other'",
        "[host]\ncommand='server'\nenv_vars=[{name='X', source='local'}]",
        "[host]\ncommand='server'\nauth='chatgpt'",
        "[codex_apps]\ncommand='server'",
        "[optional]\ncommand='server'\n[required]\ncommand='other'\nrequired=true",
        "[http]\nurl='http://127.0.0.1:9'\nbearer_token_env_var='TOKEN'",
    ] {
        let mut servers = toml::from_str::<toml::Value>(value).expect("config");
        assert!(!retain_supported_http_servers(&mut servers, false));
    }
    let mut supported: toml::Value = toml::from_str("[http]\nurl='http://127.0.0.1:9'").unwrap();
    assert!(retain_supported_http_servers(&mut supported, false));
}

#[test]
fn selected_optional_mcp_read_preserves_stdio_and_denies_required_or_invalid() {
    let servers = parse_selected_optional_mcp_response(
        mcp_response(
            &["[mcp_servers.enabled]\ncommand='optional'\nrequired=false\n[mcp_servers.disabled]\ncommand='disabled'\nenabled=false\nrequired=false"],
            &[],
        ),
        false,
    )
    .expect("optional declarations");
    assert_eq!(servers.len(), 2);
    assert!(
        servers
            .iter()
            .any(|(name, server)| name == "enabled" && server.enabled && !server.required)
    );
    let worker_env = parse_selected_optional_mcp_response(
        mcp_response(&["[mcp_servers.env]\ncommand='optional'\nenv_vars=['PATH', { name='TOKEN', source='remote' }]"], &[]),
        false,
    ).expect("worker environment variables");
    let codex_config::McpServerTransportConfig::Stdio { env_vars, .. } = &worker_env[0].1.transport
    else {
        panic!("stdio server");
    };
    assert!(env_vars.iter().all(|variable| variable.is_remote_source()));
    assert!(parse_selected_optional_mcp_response(
        mcp_response(&["[mcp_servers.env]\ncommand='optional'\nenv_vars=[{ name='TOKEN', source='local' }]"], &[]),
        false,
    ).is_err());
    assert!(
        servers
            .iter()
            .any(|(name, server)| name == "disabled" && !server.enabled && !server.required)
    );
    let http = parse_selected_optional_mcp_response(
        mcp_response(
            &["[mcp_servers.http]\nurl='http://127.0.0.1:9/mcp'\nrequired=false"],
            &[],
        ),
        false,
    )
    .expect("optional HTTP declaration");
    assert_eq!(http.len(), 1);
    assert!(http[0].1.enabled);
    assert!(
        parse_selected_optional_mcp_response(
            mcp_response(
                &["[mcp_servers.http]\nurl='http://127.0.0.1:9/mcp'\nbearer_token_env_var='TOKEN'"],
                &[]
            ),
            false,
        )
        .is_err()
    );
    for config in [
        "[mcp_servers.required]\ncommand='required'\nrequired=true",
        "[mcp_servers.disabled_required]\ncommand='required'\nenabled=false\nrequired=true",
        "[mcp_servers.foreign]\ncommand='foreign'\nenvironment_id='another'",
        "[mcp_servers.host_auth]\nurl='http://127.0.0.1:9'\nauth='chatgpt'",
        "[mcp_servers.host_auth]\nurl='http://127.0.0.1:9'\nauth='ema_auth'",
        "mcp_servers='invalid'",
        "[mcp_servers",
    ] {
        assert!(parse_selected_optional_mcp_response(mcp_response(&[config], &[]), false).is_err());
    }
    assert!(
        parse_selected_optional_mcp_response(mcp_response(&[], &["[mcp_servers"]), false).is_err()
    );
    let oversized = format!("value='{}'", "x".repeat(1024 * 1024));
    assert!(parse_selected_optional_mcp_response(mcp_response(&[&oversized], &[]), false).is_err());
}

/// Legacy file and MDM values must still win after a CLI preference is projected.
#[test]
fn startup_preference_stays_below_both_managed_layers() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let cwd = AbsolutePathBuf::from_absolute_path(temp.path())?;
    let project = ConfigLayerSource::Project {
        dot_codex_folder: cwd.join(".codex"),
    };
    let file = ConfigLayerSource::LegacyManagedConfigTomlFromFile {
        file: cwd.join("managed_config.toml"),
    };
    for managed in [file, ConfigLayerSource::LegacyManagedConfigTomlFromMdm] {
        let mut layers = LocalConfigLayers {
            config: LocalTomlLayerStack {
                layers: vec![project.clone(), managed.clone()]
                    .into_iter()
                    .map(|source| LocalTomlLayer {
                        source,
                        base_dir: cwd.clone(),
                        toml: toml::Value::Table(toml::toml! { [features] prefer_mxc = false }),
                    })
                    .collect(),
                cloud_insertion_index: 0,
            },
            requirements: LocalTomlLayerStack {
                layers: Vec::new(),
                cloud_insertion_index: 0,
            },
        };
        include_startup_preference(&mut layers, &cwd, Some(true));
        let projected = layers.project(&[vec!["features".into(), "prefer_mxc".into()]], &[]);
        assert_eq!(
            projected
                .config
                .layers
                .iter()
                .map(|l| &l.source)
                .collect::<Vec<_>>(),
            [&project, &ConfigLayerSource::SessionFlags, &managed],
        );
        let mut effective = toml::Value::Table(toml::map::Map::new());
        for layer in projected.config.layers {
            codex_config::merge_toml_values(&mut effective, &layer.toml);
        }
        assert_eq!(effective["features"]["prefer_mxc"].as_bool(), Some(false));
        assert_eq!(projected.config.cloud_insertion_index, 0);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn config_queued_behind_discovery_keeps_its_original_timeout() {
    // The executor handles discovery first, then finishes the pending config request.
    let queued_config = async {
        sleep(Duration::from_secs(14)).await;
        Ok(())
    };
    let discovery = sleep(Duration::from_secs(12));
    mcp_discovery_with_timeout(queued_config, discovery)
        .await
        .expect("a 2-second config read after discovery should finish");

    let start = Instant::now();
    let hung_config = std::future::pending::<Result<(), crate::ExecServerError>>();
    let discovery = sleep(Duration::from_secs(12));
    let error = mcp_discovery_with_timeout(hung_config, discovery)
        .await
        .expect_err("a stalled config read must time out");
    assert!(
        error
            .to_string()
            .contains("executor MCP discovery timed out")
    );
    assert_eq!(start.elapsed(), Duration::from_secs(22));
}
