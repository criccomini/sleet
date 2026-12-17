//! `sleet mirror restore` (RFC 0002 §7): a one-shot pass with a
//! chosen restore point as `L`, copying its closure to an empty
//! destination and committing it. The destination is then an ordinary
//! database at that point.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use futures::StreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions};
use slatedb::seq_tracker::FindOption;
use tracing::debug;

use super::MirrorError;
use super::copier::Copier;
use super::layout::{self, ManifestCache, ManifestObjects, object_path};
use crate::config::{CopierKind, ResolvedMirrorTarget};
use crate::services::DatabaseHandle;

/// Which restore point to restore.
#[derive(Clone, Debug)]
pub enum RestorePoint {
    /// The backup's latest manifest.
    Latest,
    /// A manifest id.
    Manifest(u64),
    /// A wall-clock time, mapped through the sequence tracker.
    Time(DateTime<Utc>),
}

impl RestorePoint {
    /// Parse `--at`: a manifest id or an RFC 3339 timestamp.
    pub fn parse(at: &str) -> Result<Self, String> {
        if let Ok(id) = at.parse::<u64>() {
            return Ok(RestorePoint::Manifest(id));
        }
        DateTime::parse_from_rfc3339(at)
            .map(|t| RestorePoint::Time(t.with_timezone(&Utc)))
            .map_err(|_| format!("--at {at:?} is neither a manifest id nor an RFC 3339 timestamp"))
    }
}

/// What one restore did.
#[derive(Clone, Copy, Debug, Default)]
pub struct RestoreOutcome {
    /// The restore point committed as the destination's head.
    pub manifest_id: u64,
    /// Manifests committed (the closure's, ascending, the point last).
    pub manifests_committed: u64,
    /// Data objects copied.
    pub copied_objects: u64,
    /// Data bytes copied.
    pub copied_bytes: u64,
}

/// Restore `backup` at `point` into the empty root `dest`.
pub async fn restore(
    backup: &DatabaseHandle,
    dest: &DatabaseHandle,
    point: RestorePoint,
) -> Result<RestoreOutcome, MirrorError> {
    // The destination must be empty; restore refuses anything else and
    // never deletes.
    let mut existing = dest.store.list(Some(&dest.path));
    if existing.next().await.transpose()?.is_some() {
        return Err(MirrorError::DestinationNotEmpty {
            url: dest.url.clone(),
        });
    }

    let manifests = layout::list_manifests(backup).await?;
    if manifests.is_empty() {
        return Err(MirrorError::NotADatabase {
            url: backup.url.clone(),
        });
    }
    let now = Utc::now();
    let resolved = resolve_point(backup, &manifests, &point, now).await?;

    // Copy the closure's data objects, then commit the manifests in
    // ascending id order, the restore point last.
    let settings = ResolvedMirrorTarget {
        copier: CopierKind::Builtin,
        ..ResolvedMirrorTarget::default()
    };
    let copier = Copier::new(&settings, None, backup, dest);
    let copied = copier.copy(&resolved.objects.rel_names()).await?;

    let mut committed = 0;
    for &id in resolved.members.keys() {
        let rel = layout::manifest_rel(id);
        let bytes = backup
            .store
            .get(&object_path(backup, &rel))
            .await?
            .bytes()
            .await?;
        dest.store
            .put_opts(
                &object_path(dest, &rel),
                bytes.into(),
                PutOptions::from(PutMode::Create),
            )
            .await?;
        committed += 1;
    }
    Ok(RestoreOutcome {
        manifest_id: resolved.manifest_id,
        manifests_committed: committed,
        copied_objects: copied.objects,
        copied_bytes: copied.bytes,
    })
}

struct ResolvedPoint {
    manifest_id: u64,
    members: BTreeMap<u64, ManifestObjects>,
    objects: ManifestObjects,
}

enum ClosureProblem {
    /// A live checkpoint pins a manifest absent from the backup.
    DanglingCheckpoint(String),
    /// A data object referenced by the manifest or its live support is
    /// missing from the backup.
    MissingDataObject(String),
}

impl ClosureProblem {
    fn into_reason(self) -> String {
        match self {
            Self::DanglingCheckpoint(reason) | Self::MissingDataObject(reason) => reason,
        }
    }
}

/// Build and verify the one-level closure of `manifest` wholly against
/// `backup`. Own data objects are checked before checkpoints so missing
/// data on a closure-support manifest is reported as damage rather than
/// masked as a dangling checkpoint.
async fn complete_closure(
    backup: &DatabaseHandle,
    manifest: &slatedb::VersionedManifest,
    now: DateTime<Utc>,
    cache: &mut ManifestCache,
) -> Result<Result<(BTreeMap<u64, ManifestObjects>, ManifestObjects), ClosureProblem>, MirrorError>
{
    let id = manifest.id();
    let own_objects = layout::manifest_objects(manifest);
    let own_misses =
        layout::head_misses(backup, own_objects.rel_names(), |rel| rel.clone()).await?;
    if let Some(missing) = own_misses.first() {
        return Ok(Err(ClosureProblem::MissingDataObject(format!(
            "manifest {id} is incomplete: data object {missing} is missing from the backup"
        ))));
    }

    let mut members: BTreeMap<u64, ManifestObjects> = BTreeMap::new();
    let mut objects = own_objects.clone();
    let mut extra_objects = ManifestObjects::default();
    members.insert(id, own_objects);

    for cp in manifest.checkpoints() {
        if !layout::checkpoint_live(cp, now) || cp.manifest_id == id {
            continue;
        }
        if members.contains_key(&cp.manifest_id) {
            continue;
        }
        match cache.read(backup, cp.manifest_id).await? {
            Some(pinned) => {
                let pinned_objects = layout::manifest_objects(pinned);
                extra_objects.extend(&pinned_objects);
                objects.extend(&pinned_objects);
                members.insert(cp.manifest_id, pinned_objects);
            }
            None => {
                return Ok(Err(ClosureProblem::DanglingCheckpoint(format!(
                    "manifest {id} is not a complete restore point: its live \
                     checkpoint pins manifest {}, which is missing from the backup",
                    cp.manifest_id
                ))));
            }
        }
    }

    let to_check = extra_objects.difference(&members[&id]);
    let extra_misses = layout::head_misses(backup, to_check.rel_names(), |rel| rel.clone()).await?;
    if let Some(missing) = extra_misses.first() {
        return Ok(Err(ClosureProblem::MissingDataObject(format!(
            "manifest {id} is incomplete: closure data object {missing} is missing from the backup"
        ))));
    }
    Ok(Ok((members, objects)))
}

/// Resolve `--at` to a valid restore point and its verified closure.
/// Restore points map to wall-clock time by the manifest's sequence
/// tracker: each candidate manifest's recorded state maps to the newest
/// tracked time at or below it, and the newest complete restore point
/// within `--at` wins.
///
/// For timestamp lookups, a non-latest manifest referenced as checkpoint
/// support by a newer manifest is skipped when its own data objects are
/// intact and only its own historical live checkpoints dangle. Missing
/// data objects and incomplete closures on non-support manifests
/// (including `latest`) fail rather than silently restoring older data.
/// The tracker samples one entry per interval (60s stock), so resolution
/// is bounded by that granularity.
async fn resolve_point(
    backup: &DatabaseHandle,
    manifests: &[(u64, object_store::ObjectMeta)],
    point: &RestorePoint,
    now: DateTime<Utc>,
) -> Result<ResolvedPoint, MirrorError> {
    let latest = manifests.last().expect("nonempty").0;
    let mut cache = ManifestCache::default();
    match point {
        RestorePoint::Latest => {
            let manifest = cache.read(backup, latest).await?.cloned().ok_or_else(|| {
                MirrorError::NoRestorePoint {
                    at: format!("{point:?}"),
                    reason: format!("manifest {latest} vanished from the backup"),
                }
            })?;
            match complete_closure(backup, &manifest, now, &mut cache).await? {
                Ok((members, objects)) => Ok(ResolvedPoint {
                    manifest_id: latest,
                    members,
                    objects,
                }),
                Err(problem) => Err(MirrorError::NoRestorePoint {
                    at: format!("{point:?}"),
                    reason: problem.into_reason(),
                }),
            }
        }
        RestorePoint::Manifest(id) => {
            if !manifests.iter().any(|(m, _)| m == id) {
                return Err(MirrorError::NoRestorePoint {
                    at: id.to_string(),
                    reason: format!("the backup has no manifest {id}"),
                });
            }
            let manifest = cache.read(backup, *id).await?.cloned().ok_or_else(|| {
                MirrorError::NoRestorePoint {
                    at: format!("{point:?}"),
                    reason: format!("manifest {id} vanished from the backup"),
                }
            })?;
            match complete_closure(backup, &manifest, now, &mut cache).await? {
                Ok((members, objects)) => Ok(ResolvedPoint {
                    manifest_id: *id,
                    members,
                    objects,
                }),
                Err(problem) => Err(MirrorError::NoRestorePoint {
                    at: format!("{point:?}"),
                    reason: problem.into_reason(),
                }),
            }
        }
        RestorePoint::Time(ts) => {
            let tracker = cache
                .read(backup, latest)
                .await?
                .ok_or_else(|| MirrorError::NotADatabase {
                    url: backup.url.clone(),
                })?
                .sequence_tracker()
                .clone();
            let mut referenced_as_support: BTreeSet<u64> = BTreeSet::new();
            let mut last_support_skip: Option<String> = None;
            for (id, _) in manifests.iter().rev() {
                let Some(m) = cache.read(backup, *id).await?.cloned() else {
                    continue;
                };
                let is_support = referenced_as_support.contains(id);
                for cp in m.checkpoints() {
                    if cp.manifest_id != *id {
                        referenced_as_support.insert(cp.manifest_id);
                    }
                }
                // A manifest whose state precedes every tracked entry
                // maps nowhere; skip it rather than guess.
                let Some(m_ts) = tracker.find_ts(m.last_l0_seq(), FindOption::RoundDown) else {
                    continue;
                };
                if m_ts > *ts {
                    continue;
                }
                match complete_closure(backup, &m, now, &mut cache).await? {
                    Ok((members, objects)) => {
                        return Ok(ResolvedPoint {
                            manifest_id: *id,
                            members,
                            objects,
                        });
                    }
                    Err(ClosureProblem::DanglingCheckpoint(reason)) if is_support => {
                        debug!(
                            manifest = *id,
                            "skipping closure-support manifest: {reason}"
                        );
                        last_support_skip = Some(reason);
                    }
                    Err(problem) => {
                        return Err(MirrorError::NoRestorePoint {
                            at: ts.to_rfc3339(),
                            reason: problem.into_reason(),
                        });
                    }
                }
            }
            Err(MirrorError::NoRestorePoint {
                at: ts.to_rfc3339(),
                reason: last_support_skip.unwrap_or_else(|| {
                    "the timestamp predates the backup's tracked history".into()
                }),
            })
        }
    }
}
