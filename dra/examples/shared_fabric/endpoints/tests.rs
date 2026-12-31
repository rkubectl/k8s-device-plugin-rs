use k8s_device_plugin_test::kube_mock::mock_kube_client;

use super::*;

#[tokio::test]
async fn a_node_cannot_advertise_the_island_or_another_workers_pool() {
    let (client, _) = mock_kube_client();
    let mut local = Local::new("worker-b").unwrap();
    assert!(
        Local::new("worker-a")
            .unwrap()
            .publisher(client.clone(), "worker-b")
            .is_err()
    );
    local.0.insert(POOL.parse().unwrap(), vec![]);
    assert!(local.publisher(client, "worker-b").is_err());
}
