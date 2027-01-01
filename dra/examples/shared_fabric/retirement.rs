//! Disposable, single-API-server fixture. The operator installs and probes the
//! admission barrier, drains demand and pins the observed revisions in the Job.
//! Only the operator can change these objects or start the retirement Job.
use k8s_openapi::api::admissionregistration::v1 as admissionv1;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;

use super::*;

const BARRIER: &str = "fabric-retirement";

fn verify(metadata: &metav1::ObjectMeta, expected: &str) -> io::Result<()> {
    if expected.is_empty()
        || metadata.resource_version.as_deref() != Some(expected)
        || metadata.deletion_timestamp.is_some()
    {
        return Err(io::Error::other("allocation barrier changed"));
    }
    Ok(())
}

pub(super) async fn retire(client: &kube::Client, layout: &Layout) -> io::Result<()> {
    let policy = env::var("POLICY_REVISION").map_err(io::Error::other)?;
    let binding = env::var("BINDING_REVISION").map_err(io::Error::other)?;
    let policies = client.cluster_k::<admissionv1::ValidatingAdmissionPolicy>();
    let bindings = client.cluster_k::<admissionv1::ValidatingAdmissionPolicyBinding>();
    let check = async || {
        let current = policies
            .get_metadata(BARRIER)
            .await
            .map_err(io::Error::other)?;
        verify(&current.metadata, &policy)?;
        let current = bindings
            .get_metadata(BARRIER)
            .await
            .map_err(io::Error::other)?;
        verify(&current.metadata, &binding)
    };
    retire_under(client, layout, check).await
}

pub(super) async fn retire_under(
    client: &kube::Client,
    layout: &Layout,
    check: impl AsyncFnMut() -> io::Result<()>,
) -> io::Result<()> {
    let mut original = BTreeMap::new();
    layout
        .pool
        .retire_all_namespaces(client, layout.writer, check, async || {
            let records = layout.verified(client).await?;
            for (device, record) in &records {
                let uid = record
                    .uid()
                    .ok_or_else(|| io::Error::other("missing backend UID"))?;
                if original
                    .entry(device.clone())
                    .or_insert_with(|| uid.to_owned())
                    != uid
                {
                    return Err(io::Error::other("backend replaced during withdrawal"));
                }
            }
            Ok(records)
        })
        .await
}
