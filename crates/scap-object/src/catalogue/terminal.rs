//! Current ADMIN plus an exact, durable original deletion source.
//! Only this module can produce the capability consumed by terminal sealing.

use super::*;

pub(crate) struct VerifiedDeletionSource {
    base: Snapshot,
}

#[cfg(test)]
#[path = "terminal_tests.rs"]
mod tests;

impl VerifiedDeletionSource {
    pub(crate) fn into_snapshot(self) -> Snapshot {
        self.base
    }
}

impl Catalogue {
    /// Resolve a fixed creation identity from its permanent exact descriptor,
    /// then obtain the same deletion capability as explicit named retirement.
    /// Client JSON never supplies an object key, ETag, name proof or capability.
    pub fn maintenance_retire_storage(
        &self,
        caller: Caller,
        scope: &Scope,
        reference: &crate::maintenance::IntentRef,
        deadline: Instant,
    ) -> Result<Head, CatalogueError> {
        use crate::maintenance::{OriginalWork, RetirementSource};

        Self::caller(caller)?;
        scope.validate().map_err(|_| CatalogueError::Invalid)?;
        records::valid(scope.deployment == self.deployment && scope.tenant == self.tenant)?;
        reference.validate().map_err(|_| CatalogueError::Invalid)?;
        let deadline = self.options.deadline(deadline, false);
        let database = Database::with_options(
            self.objects.clone(),
            scope.clone(),
            self.worker,
            self.options.clone(),
        )
        .map_err(core_error)?;
        let base = database.read_head(deadline).map_err(core_error)?;
        Database::permission(&base.head, caller.principal, false, false, true)
            .map_err(core_error)?;
        let intent = base
            .head
            .maintenance
            .as_ref()
            .and_then(|slot| slot.pending.as_ref())
            .filter(|intent| intent.reference == *reference)
            .ok_or(CatalogueError::Conflict)?;
        let OriginalWork::RetireStorage { source } = &intent.original.payload else {
            return Err(CatalogueError::Conflict);
        };
        match source {
            RetirementSource::Direct {} => database
                .maintenance_retire_storage(caller.principal, reference, deadline)
                .map_err(core_error),
            RetirementSource::Named { creation, .. } => {
                let descriptor = authority(self.read_descriptor(
                    creation.creator,
                    creation.operation,
                    deadline,
                ))?;
                require(descriptor.origin() == *creation && descriptor.creation.scope == *scope)?;
                let (database, source) =
                    self.terminal_source(caller, &descriptor.creation, deadline)?;
                // terminal_source rechecks current ADMIN, proof-before-HEAD and
                // original stable-name double reads. The final private method
                // rechecks this same intent on that capability's exact HEAD.
                database
                    .maintenance_retire_named(source, reference, deadline)
                    .map_err(core_error)
            }
        }
    }

    fn terminal_source(
        &self,
        caller: Caller,
        creation: &Creation,
        deadline: Instant,
    ) -> Result<(Database, VerifiedDeletionSource), CatalogueError> {
        Self::caller(caller)?;
        self.creation(creation)?;
        let source = authority(self.descriptor(creation, deadline))?;
        // view preserves proof-before-HEAD and exact stable-name double reads.
        let view = self.view(&source, deadline)?;
        let base = Self::admin(&source, &view, caller.principal)?;
        if base.head.lifecycle != Lifecycle::Deleted {
            return Err(CatalogueError::Conflict);
        }
        // This checks the actual original control/proof, including OwnDeleted
        // before/after name release and a legitimately reused name. A mark in
        // HEAD alone is insufficient; missing records are never recreated.
        self.metadata_state(&source, &view, deadline)?;
        Ok((
            self.database(&source),
            VerifiedDeletionSource { base: base.clone() },
        ))
    }

    pub fn storage_status(
        &self,
        caller: Caller,
        creation: &Creation,
        deadline: Instant,
    ) -> Result<Head, CatalogueError> {
        let deadline = self.options.deadline(deadline, false);
        let (_, source) = self.terminal_source(caller, creation, deadline)?;
        Ok(source.base.head)
    }

    pub fn retire_storage(
        &self,
        caller: Caller,
        input: &RetireNamedStorage,
        deadline: Instant,
    ) -> Result<Head, CatalogueError> {
        records::valid(input.expected_head_serial != 0)?;
        let deadline = self.options.deadline(deadline, false);
        let (database, source) = self.terminal_source(caller, &input.creation, deadline)?;
        database
            .retire_named_storage(source, input.expected_head_serial, deadline)
            .map_err(core_error)
    }
}
