//! Disposable device with separate ownership, forwarding and worker state.
//! Run with --features conformance --example conformance.
use std::io;

use async_trait::async_trait;
use parking_lot::Mutex;

use k8s_device_plugin_dra_controller::NodeOperations;
use k8s_device_plugin_dra_fabric::FabricAttachment;
use k8s_device_plugin_dra_fabric::FabricSlot;
use k8s_device_plugin_dra_fabric::FabricSnapshot;
use k8s_device_plugin_dra_fabric::Owner;
use k8s_device_plugin_dra_fabric::State;
use k8s_device_plugin_dra_fabric::conformance;
use k8s_device_plugin_dra_fabric::conformance::Node;

const DRIVER: &str = "fabric.example.com";
const POOL: &str = "island-a";

struct Device {
    slot: FabricSlot,
    record: Mutex<Record>,
    #[cfg(test)]
    fault: Option<tests::Fault>,
}

struct Record {
    revision: u64,
    epoch: String,
    state: State,
    forwarding: Option<FabricAttachment>,
    #[cfg(test)]
    retired: Option<FabricAttachment>,
    endpoint: Option<FabricAttachment>,
}

impl Device {
    fn new(mode: NodeOperations) -> io::Result<Self> {
        Ok(Self {
            #[cfg(test)]
            fault: None,
            slot: FabricSlot::new(
                DRIVER.parse().map_err(io::Error::other)?,
                POOL.parse().map_err(io::Error::other)?,
                "slot-0".parse().map_err(io::Error::other)?,
                "workload",
                "fabric",
                mode,
            )?,
            record: Mutex::new(Record {
                revision: 0,
                epoch: String::new(),
                state: State::Idle,
                forwarding: None,
                #[cfg(test)]
                retired: None,
                endpoint: None,
            }),
        })
    }

    fn read(&self) -> Snapshot<'_> {
        let record = self.record.lock();
        Snapshot {
            device: self,
            revision: record.revision,
            epoch: record.epoch.clone(),
            state: record.state.clone(),
        }
    }

    async fn run(&self, worker: Option<&dyn Node>) -> io::Result<()> {
        let claim = |uid: &str| Owner {
            namespace: "workload".into(),
            name: "bus".into(),
            uid: uid.into(),
        };
        conformance::check(
            &self.slot,
            [&claim("first"), &claim("second")],
            async || Ok(self.read()),
            |error| error.kind() == io::ErrorKind::InvalidInput,
            async |binding| Ok(self.record.lock().forwarding.as_ref() == Some(binding)),
            worker,
        )
        .await
    }
}

struct Snapshot<'a> {
    device: &'a Device,
    revision: u64,
    epoch: String,
    state: State,
}

fn fenced() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "stale or ambiguous operation")
}

impl Snapshot<'_> {
    fn commit(self, state: State) -> io::Result<()> {
        let mut record = self.device.record.lock();
        #[cfg(test)]
        if let Some(fault) = self.device.fault {
            fault.before_commit(&mut record, self.revision, &state)?;
        }
        if self.revision != record.revision {
            return Err(fenced());
        }
        record.revision = record
            .revision
            .checked_add(1)
            .ok_or_else(|| io::Error::other("revision exhausted"))?;
        match &state {
            State::Pending { .. } => record.epoch = record.revision.to_string(),
            State::Active(owner) => {
                record.forwarding = Some(FabricAttachment {
                    driver: DRIVER.parse().map_err(io::Error::other)?,
                    pool: POOL.parse().map_err(io::Error::other)?,
                    device: self.device.slot.device().clone(),
                    owner: owner.clone(),
                    epoch: self.epoch,
                });
            }
            #[cfg(test)]
            State::Idle if self.device.fault == Some(tests::Fault::LostRevocation) => {}
            #[cfg(test)]
            State::Idle if self.device.fault == Some(tests::Fault::RestoreRetired) => {
                if record
                    .forwarding
                    .as_ref()
                    .is_some_and(|binding| binding.owner.uid == "second")
                {
                    record.forwarding = record.retired.take();
                } else {
                    record.retired = record.forwarding.take();
                }
            }
            State::Idle => record.forwarding = None,
        }
        record.state = state;
        #[cfg(test)]
        if self.device.fault == Some(tests::Fault::ReuseEpoch) {
            record.epoch = "constant".into();
        }
        Ok(())
    }
}

#[async_trait]
impl FabricSnapshot for Snapshot<'_> {
    fn state(&self) -> &State {
        &self.state
    }

    fn epoch(&self) -> &str {
        &self.epoch
    }

    async fn reserve(self, owner: Owner, revision: String) -> io::Result<()> {
        if self.state != State::Idle {
            return Err(fenced());
        }
        self.commit(State::Pending { owner, revision })
    }

    async fn activate(self) -> io::Result<()> {
        let State::Pending { owner, .. } = &self.state else {
            return Err(fenced());
        };
        let active = State::Active(owner.clone());
        self.commit(active)
    }

    async fn release(self) -> io::Result<()> {
        if self.state == State::Idle {
            return Ok(());
        }
        self.commit(State::Idle)
    }
}

#[async_trait]
impl Node for Device {
    async fn attach(&self, binding: &FabricAttachment) -> io::Result<String> {
        let mut record = self.record.lock();
        if record.forwarding.as_ref() != Some(binding) {
            #[cfg(test)]
            if self.fault == Some(tests::Fault::StaleAttach) {
                record.endpoint = Some(binding.clone());
            }
            return Err(fenced());
        }
        let endpoint = record.endpoint.get_or_insert_with(|| binding.clone());
        if endpoint != binding {
            return Err(io::Error::other("another endpoint remains"));
        }
        Ok(endpoint.epoch.clone())
    }

    async fn endpoint(&self, binding: &FabricAttachment) -> io::Result<Option<String>> {
        let record = self.record.lock();
        Ok(record
            .endpoint
            .as_ref()
            .filter(|e| *e == binding)
            .map(|e| e.epoch.clone()))
    }

    async fn unprepare(&self, owner: &Owner) -> io::Result<()> {
        if self
            .record
            .lock()
            .endpoint
            .as_ref()
            .is_some_and(|e| &e.owner == owner)
        {
            return Err(fenced()); // UID alone cannot prove drain.
        }
        Ok(())
    }

    async fn detach(&self, binding: &FabricAttachment, endpoint: &str) -> io::Result<()> {
        let mut record = self.record.lock();
        #[cfg(test)]
        if self.fault == Some(tests::Fault::UidOnlyDetach) {
            record.endpoint.take_if(|e| e.owner == binding.owner);
        }
        if record.endpoint.as_ref() == Some(binding) && endpoint == binding.epoch {
            record.endpoint = None;
        }
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let device = Device::new(NodeOperations::Required)?;
    device.run(Some(&device)).await?;
    k8s_openapi::k8s_if_ge_1_37! {
        Device::new(NodeOperations::SkipAll)?.run(None).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Fault {
        ReuseEpoch,
        Timeout,
        StaleRelease,
        StaleAttach,
        UidOnlyDetach,
        LostRevocation,
        RestoreRetired,
    }

    impl Fault {
        pub(super) fn before_commit(
            self,
            record: &mut Record,
            revision: u64,
            next: &State,
        ) -> io::Result<()> {
            if record.revision != revision {
                match self {
                    Self::Timeout => return Err(io::ErrorKind::TimedOut.into()),
                    Self::StaleRelease if next == &State::Idle => {
                        // A failure response alone cannot prove that nothing changed.
                        record.state = State::Idle;
                    }
                    _ => {}
                }
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn successful_run_leaves_a_reusable_slot() -> io::Result<()> {
        let device = Device::new(NodeOperations::Required)?;
        for _ in 0..2 {
            device.run(Some(&device)).await?;
            let record = device.record.lock();
            assert_eq!(record.state, State::Idle);
            assert!(record.endpoint.is_none());
            assert!(record.forwarding.is_none());
        }
        Ok(())
    }

    k8s_openapi::k8s_if_ge_1_37! {
        #[tokio::test]
        async fn controller_checks_revocation_without_a_worker() -> io::Result<()> {
            let mut device = Device::new(NodeOperations::SkipAll)?;
            assert!(device.run(Some(&device)).await.is_err());
            assert_eq!(device.read().revision, 0);
            device.run(None).await?;
            device.fault = Some(Fault::LostRevocation);
            let Err(error) = device.run(None).await else {
                panic!("missed unrevoked access");
            };
            assert_eq!(error.to_string(), "release left effective access");
            Ok(())
        }
    }

    #[tokio::test]
    async fn rejects_wrong_mode_and_busy_device_before_writing() -> io::Result<()> {
        let device = Device::new(NodeOperations::Required)?;
        assert!(device.run(None).await.is_err());
        assert_eq!(device.read().revision, 0);
        let owner = Owner {
            namespace: "workload".into(),
            name: "another".into(),
            uid: "occupied".into(),
        };
        device.read().reserve(owner.clone(), "42".into()).await?;
        let pending = device.read();
        assert!(device.run(Some(&device)).await.is_err());
        assert_eq!(device.read().revision, pending.revision);
        device.read().activate().await?;
        let original = device.read();
        assert!(device.run(Some(&device)).await.is_err());
        assert_eq!(device.read().revision, original.revision);
        assert_eq!(device.read().state, State::Active(owner));
        Ok(())
    }

    #[tokio::test]
    async fn catches_faulty_backends_and_leaves_evidence() -> io::Result<()> {
        for (fault, expected) in [
            (Fault::ReuseEpoch, "reused allocation epoch"),
            (Fault::StaleRelease, "backend state or epoch changed"),
            (Fault::StaleAttach, "stale attach recreated endpoint"),
            (
                Fault::UidOnlyDetach,
                "replacement endpoint missing or changed",
            ),
            (Fault::LostRevocation, "release left effective access"),
            (Fault::RestoreRetired, "retired binding regained access"),
        ] {
            let mut device = Device::new(NodeOperations::Required)?;
            device.fault = Some(fault);
            let Err(error) = device.run(Some(&device)).await else {
                panic!("missed {fault:?}");
            };
            assert_eq!(error.to_string(), expected, "{fault:?}");
            let record = device.record.lock();
            if fault == Fault::ReuseEpoch {
                assert!(matches!(record.state, State::Pending { .. }));
            } else {
                assert!(record.forwarding.is_some());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_timeout_is_not_a_fence() -> io::Result<()> {
        let mut device = Device::new(NodeOperations::Required)?;
        device.fault = Some(Fault::Timeout);
        let Err(error) = device.run(Some(&device)).await else {
            panic!("accepted a timeout");
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        Ok(())
    }
}
