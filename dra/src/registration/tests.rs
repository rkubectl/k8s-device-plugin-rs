use camino_tempfile::Utf8TempDir;
use tracing::Level;

use k8s_device_plugin_test::capture::CapturedEvents;
use k8s_device_plugin_test::dra_registration::MockRegistrationClient;

use super::*;

fn make_server() -> (DraRegistrationServer, Utf8TempDir) {
    let dir = Utf8TempDir::new().expect("create temp dir for registration socket");
    let socket_path = dir.path().join("plugin-reg.sock");
    let server = DraRegistrationServer::for_test(
        &"example.com".parse().unwrap(),
        "/var/lib/kubelet/plugins/example.com/plugin.sock",
        socket_path,
    );
    (server, dir)
}

#[test]
fn repeated_health_activation_advertises_each_version_once() {
    let (server, _dir) = make_server();
    assert_eq!(
        server
            .with_resource_health()
            .with_resource_health()
            .plugin_info
            .supported_versions,
        [
            "v1.DRAPlugin",
            "v1.DRAResourceHealth",
            "v1alpha1.DRAResourceHealth"
        ]
    );
}

#[tokio::test]
async fn get_info_returns_configured_plugin_info() {
    let (server, _dir) = make_server();
    let socket_path = server.socket_path().to_path_buf();
    let handle = server.spawn().await.expect("spawn registration server");

    let mut client = MockRegistrationClient::connect(&socket_path)
        .await
        .expect("connect to registration socket");
    let info = client.get_info().await.expect("get_info call");

    assert_eq!(info.r#type, "DRAPlugin");
    assert_eq!(info.name, "example.com");
    assert_eq!(
        info.endpoint,
        "/var/lib/kubelet/plugins/example.com/plugin.sock"
    );
    assert_eq!(
        info.supported_versions,
        vec![dra::DRA_PLUGIN_SERVICE.to_string()]
    );

    handle.abort();
}

#[tokio::test]
async fn spawn_refuses_an_active_registration_socket() {
    let (server, _dir) = make_server();
    let socket_path = server.socket_path().to_path_buf();
    let active = server
        .spawn()
        .await
        .expect("spawn active registration server");

    let error = match server.spawn().await {
        Ok(_) => panic!("must refuse active registration server"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);

    let mut client = MockRegistrationClient::connect(&socket_path)
        .await
        .expect("active registration server remains reachable");
    client
        .get_info()
        .await
        .expect("active server answers requests");
    active.abort();
}

#[tokio::test]
async fn notify_registration_status_success_does_not_error() {
    let (server, _dir) = make_server();
    let socket_path = server.socket_path().to_path_buf();
    let handle = server.spawn().await.expect("spawn registration server");

    let mut client = MockRegistrationClient::connect(&socket_path)
        .await
        .expect("connect to registration socket");
    client
        .notify_registration_status(true, "")
        .await
        .expect("notify call should not error on success");

    handle.abort();
}

#[tokio::test]
async fn notify_registration_status_failure_logs_error() {
    let captured = CapturedEvents::default();
    let _guard = captured.install();

    let (server, _dir) = make_server();
    let socket_path = server.socket_path().to_path_buf();
    let handle = server.spawn().await.expect("spawn registration server");

    let mut client = MockRegistrationClient::connect(&socket_path)
        .await
        .expect("connect to registration socket");
    client
        .notify_registration_status(false, "boom")
        .await
        .expect("notify call should not error even when plugin_registered is false");

    let events = captured.events();
    assert!(
        events
            .iter()
            .any(|(level, msg)| *level == Level::ERROR && msg.contains("boom")),
        "expected an ERROR event mentioning \"boom\", got: {events:?}"
    );

    handle.abort();
}
