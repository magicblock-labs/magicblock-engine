use solana_epoch_rewards::EpochRewards;
#[allow(deprecated)]
use solana_sysvar::fees::Fees;
#[allow(deprecated)]
use solana_sysvar::recent_blockhashes::RecentBlockhashes;
use {
    crate::invoke_context::InvokeContext,
    solana_clock::Clock,
    solana_epoch_schedule::EpochSchedule,
    solana_instruction_error::InstructionError,
    solana_last_restart_slot::LastRestartSlot,
    solana_pubkey::Pubkey,
    solana_rent::Rent,
    solana_slot_hashes::SlotHashes,
    solana_svm_type_overrides::sync::Arc,
    solana_sysvar_id::SysvarId,
    solana_transaction_context::{IndexOfAccount, instruction::InstructionContext},
    wincode::DeserializeOwned,
};

/// Serialized sysvars exposed to programs during execution.
#[derive(Default, Debug)]
pub struct SysvarCache {
    // Full account data, including any trailing zero bytes.
    clock: Option<Vec<u8>>,
    epoch_schedule: Option<Vec<u8>>,
    epoch_rewards: Option<Vec<u8>>,
    rent: Option<Vec<u8>>,
    slot_hashes: Option<Vec<u8>>,
    last_restart_slot: Option<Vec<u8>>,

    // Object representations of large sysvars used by native builtins.
    slot_hashes_obj: Option<SlotHashes>,

    #[allow(deprecated)]
    fees: Option<Fees>,
    #[allow(deprecated)]
    recent_blockhashes: Option<RecentBlockhashes>,
}

impl SysvarCache {
    /// Returns the serialized sysvar buffer for `SyscallGetSysvar`.
    pub fn sysvar_id_to_buffer(&self, sysvar_id: &Pubkey) -> &Option<Vec<u8>> {
        if Clock::check_id(sysvar_id) {
            &self.clock
        } else if EpochSchedule::check_id(sysvar_id) {
            &self.epoch_schedule
        } else if EpochRewards::check_id(sysvar_id) {
            &self.epoch_rewards
        } else if Rent::check_id(sysvar_id) {
            &self.rent
        } else if SlotHashes::check_id(sysvar_id) {
            &self.slot_hashes
        } else if LastRestartSlot::check_id(sysvar_id) {
            &self.last_restart_slot
        } else {
            &None
        }
    }

    fn get_sysvar_obj<T: DeserializeOwned<Dst = T> + SysvarId>(
        &self,
    ) -> Result<Arc<T>, InstructionError> {
        let data = self
            .sysvar_id_to_buffer(&T::id())
            .as_ref()
            .ok_or(InstructionError::UnsupportedSysvar)?;
        wincode::deserialize(data)
            .map(Arc::new)
            .map_err(|_| InstructionError::UnsupportedSysvar)
    }

    /// Stores a serialized clock sysvar.
    pub fn set_clock(&mut self, clock: &Clock) {
        let buffer = self.clock.get_or_insert_default();
        buffer.clear();
        // Fixed-width sysvars can always be serialized into a Vec.
        let _ = wincode::serialize_into(buffer, clock);
    }

    /// Returns the cached clock sysvar.
    pub fn get_clock(&self) -> Result<Arc<Clock>, InstructionError> {
        self.get_sysvar_obj()
    }

    /// Stores a serialized rent sysvar.
    pub fn set_rent(&mut self, rent: &Rent) {
        let buffer = self.rent.get_or_insert_default();
        buffer.clear();
        // Rent serialization into a Vec cannot fail.
        let _ = wincode::serialize_into(buffer, rent);
    }

    /// Returns the cached rent sysvar.
    pub fn get_rent(&self) -> Result<Arc<Rent>, InstructionError> {
        self.get_sysvar_obj()
    }

    /// Returns the cached last-restart-slot sysvar.
    pub fn get_last_restart_slot(&self) -> Result<Arc<LastRestartSlot>, InstructionError> {
        self.get_sysvar_obj()
    }

    /// Returns the cached slot hashes sysvar.
    pub fn get_slot_hashes(&self) -> Result<Arc<SlotHashes>, InstructionError> {
        self.slot_hashes_obj
            .as_ref()
            .map(|s| Arc::new(SlotHashes::new(s.slot_hashes())))
            .ok_or(InstructionError::UnsupportedSysvar)
    }

    #[deprecated]
    #[allow(deprecated)]
    /// Returns the cached recent-blockhashes sysvar.
    pub fn get_recent_blockhashes(&self) -> Result<Arc<RecentBlockhashes>, InstructionError> {
        self.recent_blockhashes
            .clone()
            .ok_or(InstructionError::UnsupportedSysvar)
            .map(Arc::new)
    }

    /// Returns the cached deprecated fees sysvar.
    #[allow(deprecated)]
    pub fn get_fees(&self) -> Result<Arc<Fees>, InstructionError> {
        self.fees.clone().map(Arc::new).ok_or(InstructionError::UnsupportedSysvar)
    }

    /// Typed epoch-schedule access is unsupported; use the serialized sysvar cache.
    pub fn get_epoch_schedule(&self) -> Result<Arc<EpochSchedule>, InstructionError> {
        Err(InstructionError::UnsupportedSysvar)
    }

    /// Typed epoch-rewards access is unsupported; use the serialized sysvar cache.
    pub fn get_epoch_rewards(&self) -> Result<Arc<EpochRewards>, InstructionError> {
        Err(InstructionError::UnsupportedSysvar)
    }

    /// Fills missing sysvars by asking the caller for serialized account data.
    pub fn fill_missing_entries<F: FnMut(&Pubkey, &mut dyn FnMut(&[u8]))>(
        &mut self,
        mut get_account_data: F,
    ) {
        fill_buffer::<Clock>(&mut self.clock, &mut get_account_data);
        fill_buffer::<EpochSchedule>(&mut self.epoch_schedule, &mut get_account_data);
        fill_buffer::<EpochRewards>(&mut self.epoch_rewards, &mut get_account_data);
        fill_buffer::<Rent>(&mut self.rent, &mut get_account_data);

        if self.slot_hashes.is_none() {
            get_account_data(&SlotHashes::id(), &mut |data: &[u8]| {
                if let Ok(obj) = wincode::deserialize::<SlotHashes>(data) {
                    self.slot_hashes = Some(data.to_vec());
                    self.slot_hashes_obj = Some(obj);
                }
            });
        }

        fill_buffer::<LastRestartSlot>(&mut self.last_restart_slot, &mut get_account_data);

        #[allow(deprecated)]
        if self.fees.is_none() {
            get_account_data(&Fees::id(), &mut |data: &[u8]| {
                if let Ok(fees) = wincode::deserialize(data) {
                    self.fees = Some(fees);
                }
            });
        }

        #[allow(deprecated)]
        if self.recent_blockhashes.is_none() {
            get_account_data(&RecentBlockhashes::id(), &mut |data: &[u8]| {
                if let Ok(recent_blockhashes) = wincode::deserialize(data) {
                    self.recent_blockhashes = Some(recent_blockhashes);
                }
            });
        }
    }

    /// Clears all cached sysvars.
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

fn fill_buffer<T: DeserializeOwned<Dst = T> + SysvarId>(
    buffer: &mut Option<Vec<u8>>,
    get_account_data: &mut impl FnMut(&Pubkey, &mut dyn FnMut(&[u8])),
) {
    if buffer.is_some() {
        return;
    }
    get_account_data(&T::id(), &mut |data| {
        // Validate the value but keep the account bytes, including padding.
        if wincode::deserialize::<T>(data).is_ok() {
            *buffer = Some(data.to_vec());
        }
    });
}

/// Sysvar accessors that also verify the instruction account matches the
/// requested sysvar id.
pub mod get_sysvar_with_account_check {
    use super::*;

    fn check_sysvar_account<S: SysvarId>(
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<(), InstructionError> {
        if !S::check_id(
            instruction_context.get_key_of_instruction_account(instruction_account_index)?,
        ) {
            return Err(InstructionError::InvalidArgument);
        }
        Ok(())
    }

    /// Returns the clock sysvar after checking the provided instruction account.
    pub fn clock(
        invoke_context: &InvokeContext,
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<Arc<Clock>, InstructionError> {
        check_sysvar_account::<Clock>(instruction_context, instruction_account_index)?;
        invoke_context.get_sysvar_cache().get_clock()
    }

    /// Returns the rent sysvar after checking the provided instruction account.
    pub fn rent(
        invoke_context: &InvokeContext,
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<Arc<Rent>, InstructionError> {
        check_sysvar_account::<Rent>(instruction_context, instruction_account_index)?;
        invoke_context.get_sysvar_cache().get_rent()
    }

    /// Returns slot hashes after checking the provided instruction account.
    pub fn slot_hashes(
        invoke_context: &InvokeContext,
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<Arc<SlotHashes>, InstructionError> {
        check_sysvar_account::<SlotHashes>(instruction_context, instruction_account_index)?;
        invoke_context.get_sysvar_cache().get_slot_hashes()
    }

    #[allow(deprecated)]
    /// Returns recent blockhashes after checking the provided instruction account.
    pub fn recent_blockhashes(
        invoke_context: &InvokeContext,
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<Arc<RecentBlockhashes>, InstructionError> {
        check_sysvar_account::<RecentBlockhashes>(instruction_context, instruction_account_index)?;
        invoke_context.get_sysvar_cache().get_recent_blockhashes()
    }

    pub fn last_restart_slot(
        invoke_context: &InvokeContext,
        instruction_context: &InstructionContext,
        instruction_account_index: IndexOfAccount,
    ) -> Result<Arc<LastRestartSlot>, InstructionError> {
        check_sysvar_account::<LastRestartSlot>(instruction_context, instruction_account_index)?;
        invoke_context.get_sysvar_cache().get_last_restart_slot()
    }
}

#[cfg(test)]
mod tests {
    use {super::*, test_case::test_case};

    // sysvar cache provides the full account data of a sysvar
    // the setters MUST NOT be changed to serialize an object representation
    // it is required that the syscall be able to access the full buffer as it exists onchain
    // this is meant to cover the cases:
    // * account data is larger than struct sysvar
    // * vector sysvar has fewer than its maximum entries
    // if at any point the data is decoded and re-encoded, the vector will shrink
    #[test_case(Clock::default(), solana_clock::SIZE; "clock")]
    #[test_case(Rent::default(), solana_rent::SIZE; "rent")]
    #[test_case(SlotHashes::default(), solana_slot_hashes::SIZE; "slot_hashes")]
    #[test_case(LastRestartSlot::default(), solana_last_restart_slot::SIZE; "last_restart_slot")]
    fn test_sysvar_cache_preserves_bytes<T: SysvarId>(_: T, size: usize) {
        let id = T::id();
        let size = size.saturating_mul(2);
        let in_buf = vec![0; size];

        let mut sysvar_cache = SysvarCache::default();
        sysvar_cache.fill_missing_entries(|pubkey, callback| {
            if *pubkey == id {
                callback(&in_buf)
            }
        });
        let sysvar_cache = sysvar_cache;

        let out_buf = sysvar_cache.sysvar_id_to_buffer(&id).clone().unwrap();

        assert_eq!(out_buf, in_buf);
    }
}
