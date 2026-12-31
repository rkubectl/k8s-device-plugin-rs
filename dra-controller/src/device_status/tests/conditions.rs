use k8s_device_plugin_test::kube_mock::respond;

use super::*;

fn condition(name: &str) -> metav1::Condition {
    metav1::Condition {
        type_: name.into(),
        ..attached_condition()
    }
}

fn full_list() -> Vec<metav1::Condition> {
    (0..8).map(|i| condition(&format!("Link{i}"))).collect()
}

// Check the entire devices array on the wire, including entries we don't own.
async fn edit(
    devices: json::Value,
    upsert: &[metav1::Condition],
    remove: &[&str],
    expected: Option<json::Value>,
) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceConditionError> {
    let (client, mut handle) = mock_kube_client();
    let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
    let responder = tokio::spawn(async move {
        let (get, send) = handle.next_request().await.unwrap();
        assert_eq!(get.method(), http::Method::GET);
        send.send_response(response(200, allocated_claim(devices)));
        if let Some(expected) = expected {
            let (request, send) = handle.next_request().await.unwrap();
            let patch = read_patch(request).await;
            assert_eq!(patch["metadata"]["uid"], "claim-uid");
            assert_eq!(patch["metadata"]["resourceVersion"], "1");
            assert_eq!(patch["status"]["devices"], expected);
            send.send_response(response(200, allocated_claim(expected)));
        }
    });
    let result = publisher
        .publish_conditions(&claim_ref(), &status().key(), upsert, remove)
        .await;
    drop(publisher);
    responder.await.unwrap();
    result
}

#[tokio::test]
async fn inserts_only_for_upserts_and_converges_after_last_removal() {
    let link = condition("Link");
    let initial = json::json!([{
        "driver": DRIVER,
        "pool": "widget-pool",
        "device": "widget-0",
        "conditions": [link]
    }]);
    assert_eq!(
        edit(json::Value::Null, &[], &["Link"], None).await.unwrap(),
        ClaimDeviceStatusPublishOutcome::Unchanged
    );
    assert_eq!(
        edit(json::Value::Null, &[link], &[], Some(initial.clone()))
            .await
            .unwrap(),
        ClaimDeviceStatusPublishOutcome::Updated
    );
    let mut cleared = initial.clone();
    cleared[0]["conditions"] = json::json!([]);
    edit(initial, &[], &["Link"], Some(cleared.clone()))
        .await
        .unwrap();
    assert_eq!(
        edit(cleared, &[], &["Link"], None).await.unwrap(),
        ClaimDeviceStatusPublishOutcome::Unchanged
    );
}

#[tokio::test]
async fn replaces_in_place_and_preserves_unrelated_status() {
    let mut current = ready_device_status();
    current["conditions"] = json::json!([
        condition("Link"),
        attached_condition(),
        condition("Failed"),
        condition("Other")
    ]);
    let mut foreign = current.clone();
    foreign["driver"] = json::json!("foreign.example.com");
    let mut shared = current.clone();
    shared["shareID"] = json::json!("other-share");
    let devices = json::json!([foreign, shared, current]);
    let mut attached = attached_condition();
    attached.message = "reprogrammed".into();
    let mut expected = devices.clone();
    expected[2]["conditions"] = json::json!([
        condition("Link"),
        attached,
        condition("Other"),
        condition("Ready")
    ]);
    let upsert = [condition("Ready"), attached];
    edit(devices, &upsert, &["Failed"], Some(expected.clone()))
        .await
        .unwrap();
    assert_eq!(
        edit(expected, &upsert, &["Failed"], None).await.unwrap(),
        ClaimDeviceStatusPublishOutcome::Unchanged
    );
}

#[tokio::test]
async fn checks_the_final_count_after_removals() {
    let mut current = ready_device_status();
    current["conditions"] = json::json!(full_list());
    let devices = json::json!([current]);
    let ready = condition("Ready");
    assert!(matches!(
        edit(devices.clone(), std::slice::from_ref(&ready), &[], None).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::TooManyConditions(_)
        ))
    ));
    let mut changed = condition("Link3");
    changed.status = "False".into();
    let mut replaced = devices.clone();
    replaced[0]["conditions"][3] = json::json!(changed);
    edit(devices.clone(), &[changed], &[], Some(replaced))
        .await
        .unwrap();
    let mut expected = devices.clone();
    expected[0]["conditions"][7] = json::json!(ready);
    edit(devices, &[ready], &["Link7"], Some(expected))
        .await
        .unwrap();
}

#[tokio::test]
async fn rejects_ambiguous_edits_before_reading() {
    let (client, handle) = mock_kube_client();
    drop(handle);
    let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
    let claim = claim_ref();
    let key = status().key();
    let pair = [condition("Link"), condition("Link")];
    for (upsert, remove) in [
        (&pair[..], &[][..]),
        (&pair[..1], &["Link"][..]),
        (&[][..], &["Link", "Link"][..]),
    ] {
        assert!(matches!(
            publisher.publish_conditions(&claim, &key, upsert, remove).await,
            Err(ClaimDeviceConditionError::DuplicateType(name)) if name == "Link"
        ));
    }
    assert_eq!(
        publisher
            .publish_conditions(&claim, &key, &[], &[])
            .await
            .unwrap(),
        ClaimDeviceStatusPublishOutcome::Unchanged
    );
}

#[tokio::test]
async fn rejects_ambiguous_stored_status_before_writing() {
    let mut current = ready_device_status();
    assert!(matches!(
        edit(json::json!([current, current]), &[], &["Link"], None).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::DuplicateDeviceStatus(_)
        ))
    ));
    current["conditions"] = json::json!([condition("Link"), condition("Link")]);
    assert!(matches!(
        edit(json::json!([current]), &[], &["Link"], None).await,
        Err(ClaimDeviceConditionError::DuplicateType(name)) if name == "Link"
    ));
}

#[tokio::test]
async fn conflict_preserves_the_other_writers_latest_condition_in_both_directions() {
    for (owned, peer) in [("Programmed", "Link"), ("Link", "Programmed")] {
        let (client, mut handle) = mock_kube_client();
        let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
        let responder = tokio::spawn(async move {
            for version in ["1", "2"] {
                let mut current = ready_device_status();
                let mut other = condition(peer);
                if version == "2" {
                    other.status = "False".into();
                    other.reason = "Disconnected".into();
                }
                current["conditions"] = json::json!([other, condition("Old")]);
                current["data"]["revision"] = json::json!(version);
                let mut claim = allocated_claim(json::json!([current]));
                claim["metadata"]["resourceVersion"] = json::json!(version);
                let (get, send) = handle.next_request().await.unwrap();
                assert_eq!(get.method(), http::Method::GET);
                send.send_response(response(200, &claim));
                let (request, send) = handle.next_request().await.unwrap();
                let patch = read_patch(request).await;
                assert_eq!(patch["metadata"]["resourceVersion"], version);
                current["conditions"] = json::json!([other, condition(owned)]);
                assert_eq!(patch["status"]["devices"], json::json!([current]));
                if version == "1" {
                    send.send_response(conflict_response());
                } else {
                    claim["status"] = patch["status"].clone();
                    send.send_response(response(200, claim));
                }
            }
        });
        let outcome = publisher
            .publish_conditions(&claim_ref(), &status().key(), &[condition(owned)], &["Old"])
            .await
            .unwrap();
        assert_eq!(outcome, ClaimDeviceStatusPublishOutcome::Updated);
        responder.await.unwrap();
    }
}

async fn retry_after_conflict(
    latest: json::Value,
) -> Result<ClaimDeviceStatusPublishOutcome, ClaimDeviceConditionError> {
    let (client, mut handle) = mock_kube_client();
    let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
    let responder = tokio::spawn(async move {
        let (_, send) = handle.next_request().await.unwrap();
        send.send_response(response(200, allocated_claim(json::Value::Null)));
        let (request, send) = handle.next_request().await.unwrap();
        read_patch(request).await;
        send.send_response(conflict_response());
        let (get, send) = handle.next_request().await.unwrap();
        assert_eq!(get.method(), http::Method::GET);
        send.send_response(response(200, latest));
    });
    let result = publisher
        .publish_conditions(&claim_ref(), &status().key(), &[attached_condition()], &[])
        .await;
    drop(publisher);
    responder.await.unwrap();
    result
}

#[tokio::test]
async fn conflict_rechecks_identity_and_exact_allocation_even_if_already_current() {
    let current = allocated_claim(json::json!([ready_device_status()]));
    let mut replaced = current.clone();
    replaced["metadata"]["uid"] = json::json!("replacement");
    assert!(matches!(
        retry_after_conflict(replaced).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::ClaimIdentityMismatch { .. }
        ))
    ));
    let mut released = current.clone();
    released["status"]["allocation"] = json::Value::Null;
    assert!(matches!(
        retry_after_conflict(released).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::DriverNotAllocated { .. }
        ))
    ));
    let mut shared = current.clone();
    shared["status"]["allocation"]["devices"]["results"][0]["shareID"] = json::json!("other");
    assert!(matches!(
        retry_after_conflict(shared).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::DeviceNotAllocated { .. }
        ))
    ));
    assert_eq!(
        retry_after_conflict(current).await.unwrap(),
        ClaimDeviceStatusPublishOutcome::Unchanged
    );
}

#[tokio::test]
async fn conflict_rejects_a_ninth_condition() {
    let mut current = ready_device_status();
    current["conditions"] = json::json!(full_list());
    assert!(matches!(
        retry_after_conflict(allocated_claim(json::json!([current]))).await,
        Err(ClaimDeviceConditionError::Status(
            ClaimDeviceStatusError::TooManyConditions(_)
        ))
    ));
}

#[tokio::test]
async fn stops_after_three_conflicts() {
    let (client, mut handle) = mock_kube_client();
    let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
    let responder = tokio::spawn(async move {
        for _ in 0..3 {
            let (_, send) = handle.next_request().await.unwrap();
            send.send_response(response(200, allocated_claim(json::Value::Null)));
            let (request, send) = handle.next_request().await.unwrap();
            read_patch(request).await;
            send.send_response(conflict_response());
        }
    });
    assert!(matches!(
        publisher.publish_conditions(&claim_ref(), &status().key(), &[attached_condition()], &[]).await,
        Err(ClaimDeviceConditionError::Status(ClaimDeviceStatusError::Kubernetes(kube::Error::Api(error)))) if error.code == 409
    ));
    responder.await.unwrap();
}

#[tokio::test]
async fn stale_plan_cannot_retry_against_the_same_uid_and_device() {
    let (client, mut handle) = mock_kube_client();
    let publisher = ClaimDeviceStatusPublisher::new(client, DRIVER.parse().unwrap());
    let responder = tokio::spawn(async move {
        let mut claim = allocated_claim(json::Value::Null);
        respond(&mut handle, 200, &claim).await;
        let (request, send) = handle.next_request().await.unwrap();
        assert_eq!(
            read_patch(request).await["metadata"]["resourceVersion"],
            "1"
        );
        send.send_response(conflict_response());
        claim["metadata"]["resourceVersion"] = json::json!("3");
        respond(&mut handle, 200, &claim).await;
    });
    let result = publisher
        .publish_conditions_at_version(
            &claim_ref(),
            "1",
            &status().key(),
            &[condition("Programmed")],
            &[],
        )
        .await;
    assert!(matches!(
        result,
        Err(ClaimDeviceConditionError::RevisionChanged)
    ));
    responder.await.unwrap();
}
