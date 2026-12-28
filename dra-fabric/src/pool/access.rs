use super::*;

/// Whether this pass may add participants after allocation reconciliation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admission {
    /// Allocation reconciliation failed or the driver has suspended grants.
    RemovalsOnly,
    /// Allow grants if every active slot is confirmed and no removal is needed.
    AllowAdditions,
}

/// One slot's access evidence. Keys are Pod UIDs and values are public,
/// backend-validated identities exclusive within the pool.
///
/// Borrow eligible candidates from [`Membership::members`]. Keep the whole
/// observation for revalidation. Never substitute an empty map for a read error.
#[derive(Debug)]
pub enum MemberAccess<'a, T> {
    /// This slot has no active allocation participating in enrollment.
    Inactive,
    /// The last request is unconfirmed. Its candidates still count for conflicts.
    Awaiting {
        /// Current candidates for this allocation.
        eligible: &'a BTreeMap<String, T>,
    },
    /// The backend confirmed the exact request against the current incarnation,
    /// owner and epoch, including termination of any removed access.
    Confirmed {
        /// Current candidates for this allocation.
        eligible: &'a BTreeMap<String, T>,
        /// Effective grants proven by that confirmation.
        current: &'a BTreeMap<String, T>,
    },
}

impl FabricPool {
    /// Plan complete replacement grant sets for changed devices only.
    ///
    /// A pass either removes access or adds it. Wait for confirmation and
    /// observe again after any change. An empty result only means no write
    /// is safe or needed now. It cannot authorize release or withdrawal.
    ///
    /// Before writing, revalidate all membership evidence, backend records
    /// and confirmations. Fence each write on the original record revision,
    /// owner and epoch. Discard the plan on conflict or uncertain completion.
    ///
    /// # Errors
    /// Rejects a device set different from the configured pool or empty Pod UIDs.
    pub fn plan_access<T: Ord + Clone>(
        &self,
        slots: &BTreeMap<DeviceName, MemberAccess<'_, T>>,
        admission: Admission,
    ) -> io::Result<BTreeMap<DeviceName, BTreeMap<String, T>>> {
        self.check_devices(slots)?;
        let mut allow = admission == Admission::AllowAdditions;
        let mut seen = BTreeSet::new();
        let mut duplicates = BTreeSet::new();
        for slot in slots.values() {
            let eligible = match slot {
                MemberAccess::Inactive => continue,
                MemberAccess::Awaiting { eligible } => {
                    allow = false;
                    eligible
                }
                MemberAccess::Confirmed { eligible, current } => {
                    if current.contains_key("") {
                        return Err(io::Error::other("missing granted Pod UID"));
                    }
                    eligible
                }
            };
            if eligible.contains_key("") {
                return Err(io::Error::other("missing eligible Pod UID"));
            }
            for identity in eligible.values() {
                if !seen.insert(identity) {
                    duplicates.insert(identity);
                }
            }
        }

        let mut changes = BTreeMap::new();
        for (device, slot) in slots {
            let MemberAccess::Confirmed { eligible, current } = slot else {
                continue;
            };
            let keep =
                |uid: &String, id: &T| eligible.get(uid) == Some(id) && !duplicates.contains(id);
            if !current.iter().all(|(uid, id)| keep(uid, id)) {
                let mut retained = (*current).clone();
                retained.retain(|uid, id| keep(uid, id));
                changes.insert(device.clone(), retained);
            }
        }
        if changes.is_empty() && allow {
            for (device, slot) in slots {
                let MemberAccess::Confirmed { eligible, current } = slot else {
                    continue;
                };
                if eligible
                    .iter()
                    .any(|(uid, id)| !duplicates.contains(id) && !current.contains_key(uid))
                {
                    let mut target = (*eligible).clone();
                    target.retain(|_, id| !duplicates.contains(id));
                    changes.insert(device.clone(), target);
                }
            }
        }
        Ok(changes)
    }
}
