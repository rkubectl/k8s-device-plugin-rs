use std::sync::Arc;

use camino::Utf8Path;
use camino::Utf8PathBuf;
use camino_tempfile::Utf8TempDir;
use hyper_util::rt::TokioIo;
use tokio::net;
// Public mock state exposes async lock acquisition to consumer test tasks.
use tokio::sync::Mutex;
use tokio::task;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport;
use tower::service_fn;

use k8s_device_plugin_proto::v1beta1;

#[cfg(feature = "capture")]
pub mod capture;
pub mod device_plugin;
#[expect(
    clippy::expect_used,
    reason = "published test helper, compiled outside cfg(test) for downstream tests"
)]
pub mod registration;

#[cfg(feature = "dra")]
pub mod dra_plugin;
#[cfg(feature = "dra")]
#[expect(
    clippy::expect_used,
    reason = "published test helper, compiled outside cfg(test) for downstream tests"
)]
pub mod dra_registration;
#[cfg(feature = "dra")]
#[expect(
    clippy::expect_used,
    reason = "published test fixtures, compiled outside cfg(test) for downstream tests"
)]
pub mod kube_mock;

fn default<T: Default>() -> T {
    T::default()
}
