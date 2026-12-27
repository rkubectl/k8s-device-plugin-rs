use k8s_device_plugin_dra_core::PrepareError;
use k8s_device_plugin_dra_core::ResolvedClaim;

use super::*;

/// A read-only observation of an active device. The backend must authenticate
/// this binding independently of the requested claim. An epoch is public.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FabricAttachment {
    pub driver: DriverName,
    pub pool: PoolName,
    pub device: DeviceName,
    pub owner: Owner,
    pub epoch: String,
}

impl FabricSlot {
    /// Device selected from this pool, for looking up its backend record.
    #[must_use]
    pub fn device(&self) -> &DeviceName {
        &self.device
    }
}

impl FabricPool {
    /// Check a resolved claim before preparing a local endpoint.
    ///
    /// Supply a bounded, read-only lookup of the selected slot. Return an
    /// error for missing, inactive or untrusted records. The lookup runs
    /// between two claim reads. Fence the actual local operation against
    /// the returned owner and epoch, since either can change after the check.
    ///
    /// # Errors
    /// Rejects controller-only pools, ambiguous or stale allocations, failed
    /// reads, and any mismatch between the backend and the Ready claim.
    pub async fn validate_attachment<'a, F>(
        &'a self,
        client: &kube::Client,
        resolved: &ResolvedClaim,
        read_active: impl FnOnce(&'a FabricSlot) -> F,
    ) -> Result<FabricAttachment, PrepareError>
    where
        F: Future<Output = io::Result<FabricAttachment>>,
    {
        let unavailable =
            || PrepareError::DeviceUnavailable("no ready fabric for this claim".into());
        let [device] = resolved.devices.as_slice() else {
            return Err(unavailable());
        };
        let slot = self.slot(&device.device_name).ok_or_else(unavailable)?;
        let claim = &resolved.claim;
        if slot.operations != NodeOperations::Required
            || !slot.permits(&claim.namespace)
            || claim.name.is_empty()
            || claim.uid.is_empty()
            || device.pool_name != slot.pool
            || device.admin_access()
            || device.request_name.as_deref() != Some(&slot.request)
        {
            return Err(unavailable());
        }

        let claims = client.resource_claims(claim);
        let read = || async {
            claims
                .get(&claim.name)
                .await
                .map_err(|error| PrepareError::ResolutionFailed(error.to_string()))
        };
        let current = read().await?;
        let metadata = current.metadata();
        if metadata.namespace.as_ref() != Some(&claim.namespace)
            || metadata.uid.as_ref() != Some(&claim.uid)
            || metadata.name.as_ref() != Some(&claim.name)
            || metadata.deletion_timestamp.is_some()
            || !slot.allocated(&current)
        {
            return Err(unavailable());
        }
        let active = read_active(slot).await.map_err(|_| unavailable())?;
        let ready = |object| {
            slot.ready_for(object, &active.owner, &active.epoch)
                .map_err(|_| unavailable())
        };
        if active.driver != slot.driver
            || active.pool != slot.pool
            || active.device != slot.device
            || !ready(&current)?
        {
            return Err(unavailable());
        }
        let latest = read().await?;
        if latest.allocation() != current.allocation() || !ready(&latest)? {
            return Err(unavailable());
        }
        Ok(active)
    }
}
