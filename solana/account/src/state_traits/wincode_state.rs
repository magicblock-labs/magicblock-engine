use {
    crate::{AccountSharedData, ReadableAccount, WINCODE_CONFIG, WincodeConfig, WritableAccount},
    solana_instruction_error::InstructionError,
    solana_pubkey::Pubkey,
    std::sync::Arc,
    wincode::{SchemaRead, SchemaWrite, WriteResult},
};

/// Reads, writes, and creates accounts with wincode-encoded state.
pub trait StateMutWincode<T>: Sized {
    /// Decodes the account data.
    fn state(&self) -> Result<T, InstructionError>;
    /// Writes the encoded state into the existing data buffer.
    fn set_state(&mut self, state: &T) -> Result<(), InstructionError>;
    /// Creates an account sized to the encoded state.
    fn new_data(lamports: u64, state: &T, owner: &Pubkey) -> WriteResult<Self>;
    /// Creates an account with zero padding after the encoded state.
    fn new_data_with_space(
        lamports: u64,
        state: &T,
        space: usize,
        owner: &Pubkey,
    ) -> WriteResult<Self>;
}

impl<T> StateMutWincode<T> for AccountSharedData
where
    T: SchemaWrite<WincodeConfig, Src = T> + for<'de> SchemaRead<'de, WincodeConfig, Dst = T>,
{
    fn state(&self) -> Result<T, InstructionError> {
        wincode::config::deserialize(self.data(), WINCODE_CONFIG)
            .map_err(|_| InstructionError::InvalidAccountData)
    }

    fn set_state(&mut self, state: &T) -> Result<(), InstructionError> {
        // Wincode may write a prefix before finding that the buffer is too small.
        let size = wincode::config::serialized_size(state, WINCODE_CONFIG)
            .map_err(|_| InstructionError::GenericError)?;
        if size > self.data().len() as u64 {
            return Err(InstructionError::AccountDataTooSmall);
        }
        wincode::config::serialize_into(self.data_as_mut_slice(), state, WINCODE_CONFIG)
            .map_err(|_| InstructionError::GenericError)
    }

    fn new_data(lamports: u64, state: &T, owner: &Pubkey) -> WriteResult<Self> {
        let data = Arc::new(wincode::config::serialize(state, WINCODE_CONFIG)?);
        Ok(Self::create_from_existing_shared_data(
            lamports, data, *owner, false, 0,
        ))
    }

    fn new_data_with_space(
        lamports: u64,
        state: &T,
        space: usize,
        owner: &Pubkey,
    ) -> WriteResult<Self> {
        let mut account = Self::new(lamports, space, owner);
        wincode::config::serialize_into(account.data_as_mut_slice(), state, WINCODE_CONFIG)?;
        Ok(account)
    }
}
