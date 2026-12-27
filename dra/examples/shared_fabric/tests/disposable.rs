//! Preflight shared by the destructive shared-fabric and NATS acceptance tests.
use k8s_device_plugin_dra_controller::OptionExt as _;

use super::*;

fn is_disposable_context(context: &str, current: Option<&str>) -> bool {
    current == Some(context)
        && context.strip_prefix("dra-fab-").is_some_and(|suffix| {
            suffix.len() == 10
                && suffix
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn verified_workers(context: &str, nodes: &[corev1::Node]) -> Option<BTreeSet<String>> {
    if nodes.len() != 3 {
        return None;
    }
    let workers = BTreeSet::from([format!("{context}-worker-1"), format!("{context}-worker-2")]);
    let mut expected = BTreeSet::from([context]);
    expected.extend(workers.iter().map(String::as_str));
    for node in nodes {
        let name = node.metadata().name.as_deref()?;
        let info = node.status.as_ref()?.node_info.as_ref()?;
        let control_plane = node
            .labels()
            .contains_key("node-role.kubernetes.io/control-plane");
        if !expected.remove(name)
            || control_plane != (name == context)
            || info.architecture != "arm64"
            || info.kubelet_version != "v1.37.0"
        {
            return None;
        }
    }
    Some(workers)
}

pub(super) async fn connect() -> (String, kube::Client, BTreeSet<String>) {
    let context = env::var("FABRIC_TEST_CONTEXT").unwrap();
    let path = env::var("KUBECONFIG").unwrap();
    assert!(Utf8Path::new(&path).is_absolute() && !path.contains(':'));
    let file = kube::config::Kubeconfig::read_from(path).unwrap();
    assert!(
        is_disposable_context(&context, file.current_context.as_deref()),
        "select the disposable dra-fab-<10 lowercase hex digits> context in the private kubeconfig"
    );
    let config = kube::Config::from_custom_kubeconfig(file, &default())
        .await
        .unwrap();
    let client = kube::Client::try_from(config).unwrap();
    let nodes = client.nodes().list(&default()).await.unwrap();
    assert!(nodes.metadata.continue_.is_none_or_empty());
    let workers = verified_workers(&context, &nodes.items)
        .expect("expected the disposable arm64 v1.37.0 control plane and its two workers");
    (context, client, workers)
}

#[test]
fn only_the_selected_disposable_context_is_accepted() {
    let context = "dra-fab-012345abcd";
    assert!(is_disposable_context(context, Some(context)));
    assert!(!is_disposable_context(context, None));
    assert!(!is_disposable_context(context, Some("dra-fab-012345abce")));
    for name in [
        "production",
        "dra-fab-012345abc",
        "dra-fab-012345abcD",
        "dra-fab-012345abcg",
    ] {
        assert!(!is_disposable_context(name, Some(name)));
    }
}

#[test]
fn only_the_expected_control_plane_and_two_workers_are_accepted() {
    let context = "dra-fab-012345abcd";
    let node = |name: &str, arch: &str, version: &str| {
        let mut node = corev1::Node::default();
        node.metadata_mut().name = Some(name.into());
        node.status = Some(corev1::NodeStatus {
            node_info: Some(corev1::NodeSystemInfo {
                architecture: arch.into(),
                kubelet_version: version.into(),
                ..default()
            }),
            ..default()
        });
        node
    };
    let second = "dra-fab-012345abcd-worker-2";
    let mut nodes = [
        node(context, "arm64", "v1.37.0"),
        node("dra-fab-012345abcd-worker-1", "arm64", "v1.37.0"),
        node(second, "arm64", "v1.37.0"),
    ];
    assert!(verified_workers(context, &nodes).is_none());
    nodes[0].labels_mut().insert(
        "node-role.kubernetes.io/control-plane".into(),
        String::new(),
    );
    assert!(verified_workers(context, &nodes).is_some());
    assert!(verified_workers(context, &nodes[..2]).is_none());
    for invalid in [
        node("other", "arm64", "v1.37.0"),
        nodes[1].clone(),
        node(second, "amd64", "v1.37.0"),
        node(second, "arm64", "v1.36.4"),
    ] {
        nodes[2] = invalid;
        assert!(verified_workers(context, &nodes).is_none());
    }
}
