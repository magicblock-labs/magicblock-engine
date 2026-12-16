use {
    crate::{
        Account, AccountSharedData, ReadableAccount, WINCODE_CONFIG, WincodeConfig, WritableAccount,
    },
    solana_instruction_error::InstructionError,
    solana_pubkey::Pubkey,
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

fn read_state<T>(account: &impl ReadableAccount) -> Result<T, InstructionError>
where
    T: for<'de> SchemaRead<'de, WincodeConfig, Dst = T>,
{
    wincode::config::deserialize(account.data(), WINCODE_CONFIG)
        .map_err(|_| InstructionError::InvalidAccountData)
}

fn write_state<T>(account: &mut impl WritableAccount, state: &T) -> Result<(), InstructionError>
where
    T: SchemaWrite<WincodeConfig, Src = T>,
{
    // Check capacity before writing any bytes or triggering copy-on-write.
    let size = wincode::config::serialized_size(state, WINCODE_CONFIG)
        .map_err(|_| InstructionError::GenericError)?;
    if size > account.data().len() as u64 {
        return Err(InstructionError::AccountDataTooSmall);
    }
    wincode::config::serialize_into(account.data_as_mut_slice(), state, WINCODE_CONFIG)
        .map_err(|_| InstructionError::GenericError)
}

impl<T> StateMutWincode<T> for Account
where
    T: SchemaWrite<WincodeConfig, Src = T> + for<'de> SchemaRead<'de, WincodeConfig, Dst = T>,
{
    fn state(&self) -> Result<T, InstructionError> {
        read_state(self)
    }

    fn set_state(&mut self, state: &T) -> Result<(), InstructionError> {
        write_state(self, state)
    }

    fn new_data(lamports: u64, state: &T, owner: &Pubkey) -> WriteResult<Self> {
        Ok(Self {
            lamports,
            data: wincode::config::serialize(state, WINCODE_CONFIG)?,
            owner: *owner,
            ..Self::default()
        })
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

impl<T> StateMutWincode<T> for AccountSharedData
where
    T: SchemaWrite<WincodeConfig, Src = T> + for<'de> SchemaRead<'de, WincodeConfig, Dst = T>,
{
    fn state(&self) -> Result<T, InstructionError> {
        read_state(self)
    }

    fn set_state(&mut self, state: &T) -> Result<(), InstructionError> {
        write_state(self, state)
    }

    fn new_data(lamports: u64, state: &T, owner: &Pubkey) -> WriteResult<Self> {
        <Account as StateMutWincode<T>>::new_data(lamports, state, owner).map(Self::from)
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
