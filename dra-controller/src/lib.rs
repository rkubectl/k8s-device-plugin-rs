#![doc = include_str!("../README.md")]

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use k8s_openapi::Metadata as _;
use k8s_openapi::api::core::v1 as corev1;
use k8s_openapi::api::resource::v1 as resourcev1;
use k8s_openapi::api::resource::v1alpha3 as resourcev1alpha3;
use k8s_openapi::apimachinery::pkg::api::resource as apiresource;
use k8s_openapi::apimachinery::pkg::apis::meta::v1 as metav1;
use kube::ResourceExt as _;
use kube::api;
use serde_json as json;
use tokio::task;

use k8s_device_plugin_dra_core::ClaimRef;
use k8s_device_plugin_dra_core::DeviceName;
use k8s_device_plugin_dra_core::DriverName;
use k8s_device_plugin_dra_core::InventoryDevice;
use k8s_device_plugin_dra_core::NodeName;
use k8s_device_plugin_dra_core::PoolDevice;
use k8s_device_plugin_dra_core::PoolInventory;
use k8s_device_plugin_dra_core::PoolName;
use k8s_device_plugin_dra_core::ResourcePool;
use k8s_quantity::Quantity;

pub use device_status::ClaimDeviceConditionError;
pub use device_status::ClaimDeviceStatus;
pub use device_status::ClaimDeviceStatusError;
pub use device_status::ClaimDeviceStatusKey;
pub use device_status::ClaimDeviceStatusPublishOutcome;
pub use device_status::ClaimDeviceStatusPublisher;
pub use ext::KubeClientExt;
pub use ext::NamespaceArg;
pub use ext::OptionExt;
pub use ext::ResourceClaimExt;
pub use ext::TimeExt;
pub use pool_status::PoolStatusClient;
pub use pool_status::PoolStatusError;
pub use pool_status::PoolStatusQuery;
pub use resourceslice::ClusterAccess;
pub use resourceslice::NodeOperations;
pub use resourceslice::ResourceSlicePublishTrigger;
pub use resourceslice::ResourceSlicePublisher;

mod device_status;
mod ext;
mod pool_status;
mod resourceslice;

fn default<T: Default>() -> T {
    T::default()
}
