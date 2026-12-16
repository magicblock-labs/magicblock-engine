use {
    crate::{Account, AccountSharedData, state_traits::StateMutWincode},
    solana_instruction_error::InstructionError,
    solana_pubkey::Pubkey,
};

#[test]
fn test_account_state() {
    let state = 42u64;
    let mut empty = AccountSharedData::default();
    assert_eq!(
        empty.set_state(&state),
        Err(InstructionError::AccountDataTooSmall)
    );
    assert_eq!(
        StateMutWincode::<u64>::state(&empty),
        Err(InstructionError::InvalidAccountData),
    );

    let mut account = AccountSharedData::new(0, size_of::<u64>(), &Pubkey::default());

    account.set_state(&state).unwrap();
    assert_eq!(account.state(), Ok(state));

    let owner = Pubkey::new_unique();
    let mut account =
        <Account as StateMutWincode<u64>>::new_data_with_space(1, &42, 12, &owner).unwrap();
    assert_eq!(StateMutWincode::<u64>::state(&account), Ok(42));
    assert_eq!(account.data, [42, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(
        StateMutWincode::set_state(&mut account, &[1_u8; 13]),
        Err(InstructionError::AccountDataTooSmall)
    );
    assert_eq!(StateMutWincode::<u64>::state(&account), Ok(42));
}
