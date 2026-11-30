//! Independently authenticated, single-owner bounded lifecycle export.

use std::io::{self, Write};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    lifecycle::{Count, Registry},
    Failure,
};

pub const MAX_RESPONSE_BYTES: usize = 65536;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub version: u8,
    pub token_sha256: String,
    #[serde(default)]
    pub invocation_stages: bool,
}

impl Profile {
    pub fn checked(&self) -> Result<[u8; 32], Failure> {
        if self.version != 1 {
            return Err(Failure::new("CONFIG"));
        }
        crate::auth::decode_hash(&self.token_sha256)
    }
}

/// The permit follows the actual exported bytes, not just this method call.
pub struct Diagnostics {
    digest: [u8; 32],
    pub registry: Arc<Registry>,
    permits: Arc<Semaphore>,
}

pub(crate) struct Export {
    pub bytes: Vec<u8>,
    pub permit: OwnedSemaphorePermit,
}

impl Diagnostics {
    pub fn new(profile: &Profile) -> Result<Self, Failure> {
        let digest = profile.checked()?;
        Ok(Self {
            digest,
            registry: Arc::new(Registry::new().with_invocation_stages(profile.invocation_stages)),
            permits: Arc::new(Semaphore::new(1)),
        })
    }

    pub(crate) fn export(&self, authorization: Option<&str>) -> Result<Export, Failure> {
        self.export_using(authorization, |registry| encode(&registry.snapshot()))
    }

    pub(crate) fn export_invocation(&self, authorization: Option<&str>) -> Result<Export, Failure> {
        if !self.registry.invocation_enabled() {
            return Err(Failure::new("NOT_FOUND"));
        }
        self.export_using(authorization, |registry| {
            let snapshot = registry
                .invocation_snapshot()
                .expect("immutable enabled invocation registry");
            encode(&InvocationSnapshot::from(snapshot))
        })
    }

    fn export_using(
        &self,
        authorization: Option<&str>,
        encode: fn(&Registry) -> Result<Vec<u8>, Failure>,
    ) -> Result<Export, Failure> {
        self.authenticate(authorization)?;
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| Failure::new("BACKPRESSURE"))?;
        let bytes = encode(&self.registry)?;
        Ok(Export { bytes, permit })
    }

    fn authenticate(&self, authorization: Option<&str>) -> Result<(), Failure> {
        let token = authorization
            .and_then(|value| value.strip_prefix("Bearer "))
            .filter(|token| {
                (32..=1024).contains(&token.len())
                    && token.bytes().all(|byte| byte.is_ascii_graphic())
            })
            .ok_or_else(|| Failure::new("DENIED"))?;
        let digest: [u8; 32] = Sha256::digest(token).into();
        if !bool::from(self.digest.ct_eq(&digest)) {
            return Err(Failure::new("DENIED"));
        }
        Ok(())
    }
}

#[derive(Serialize)]
struct InvocationSnapshot {
    version: u8,
    valid: bool,
    unit: &'static str,
    histogram_upper_bounds_ns: [Count; 19],
    cohorts: [InvocationCohort; 2],
}

#[derive(Serialize)]
struct InvocationCohort {
    cohort: &'static str,
    started: Count,
    returned: Count,
    incomplete: Count,
    active: Count,
    observed_ns: Count,
    returned_ns: Count,
    buckets: [Count; 19],
    stages: [InvocationStage; 20],
}

#[derive(Serialize)]
struct InvocationStage {
    stage: &'static str,
    calls: Count,
    returned: Count,
    censored: Count,
    reached_invocations: Count,
    inclusive_ns: Count,
    returned_inclusive_ns: Count,
    exclusive_ns: Count,
    buckets: [Count; 19],
}

impl From<scap_observe::Snapshot> for InvocationSnapshot {
    fn from(snapshot: scap_observe::Snapshot) -> Self {
        Self {
            version: 1,
            valid: snapshot.valid,
            unit: "nanoseconds",
            histogram_upper_bounds_ns: scap_observe::HISTOGRAM_UPPER_BOUNDS_NS.map(Count),
            cohorts: snapshot.cohorts.map(InvocationCohort::from),
        }
    }
}

impl From<scap_observe::CohortSnapshot> for InvocationCohort {
    fn from(snapshot: scap_observe::CohortSnapshot) -> Self {
        Self {
            cohort: snapshot.cohort.name(),
            started: Count(snapshot.started),
            returned: Count(snapshot.returned),
            incomplete: Count(snapshot.incomplete),
            active: Count(snapshot.active),
            observed_ns: Count(snapshot.observed_ns),
            returned_ns: Count(snapshot.returned_ns),
            buckets: snapshot.buckets.map(Count),
            stages: snapshot.stages.map(InvocationStage::from),
        }
    }
}

impl From<scap_observe::StageSnapshot> for InvocationStage {
    fn from(snapshot: scap_observe::StageSnapshot) -> Self {
        Self {
            stage: snapshot.stage.name(),
            calls: Count(snapshot.calls),
            returned: Count(snapshot.returned),
            censored: Count(snapshot.censored),
            reached_invocations: Count(snapshot.reached_invocations),
            inclusive_ns: Count(snapshot.inclusive_ns),
            returned_inclusive_ns: Count(snapshot.returned_inclusive_ns),
            exclusive_ns: Count(snapshot.exclusive_ns),
            buckets: snapshot.buckets.map(Count),
        }
    }
}

struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RESPONSE_BYTES - self.0.len() {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, Failure> {
    let mut writer = Bounded(Vec::with_capacity(MAX_RESPONSE_BYTES));
    serde_json::to_writer(&mut writer, value).map_err(|_| Failure::new("UNAVAILABLE"))?;
    Ok(writer.0)
}

#[cfg(test)]
pub(crate) mod tests;
