#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

mod account;
#[cfg(feature = "bincode")]
mod codec;
mod cow;
mod mode;
mod patch;
#[cfg(any(feature = "bincode", feature = "wincode"))]
pub mod state_traits;
#[cfg(feature = "bincode")]
mod sysvar;
/// Test-only helpers for borrowed account buffers.
#[cfg(feature = "testkit")]
pub mod testkit;
mod traits;

pub use account::{Account, PROGRAM_OWNERS, create_is_signer_account_infos};
pub use cow::{
    ALIGNMENT, AccountBuilder, AccountSeqLock, AccountSharedData, BorrowedAccount, CoWAccount,
    DirtyMarkers, OwnedAccount, STORAGE_UNIT, StateFlags, StorageUnit,
};
pub use mode::{AccountMode, InvalidAccountMode};
pub use patch::{AccountFieldPatch, AccountPatchError};
#[cfg(feature = "bincode")]
pub use sysvar::{
    DUMMY_INHERITABLE_ACCOUNT_FIELDS, InheritableAccountFields, create_account_for_test,
    create_account_shared_data_for_test, create_account_shared_data_with_fields,
    create_account_with_fields, from_account, to_account,
};
pub use traits::{ReadableAccount, WritableAccount, accounts_equal};

// Matches the SDK config and the maximum on-chain account data length.
#[cfg(feature = "wincode")]
const WINCODE_PREALLOC_LIMIT: usize = 10 * 1024 * 1024;

/// Wincode configuration for typed account state.
#[cfg(feature = "wincode")]
pub type WincodeConfig = wincode::config::Configuration<true, WINCODE_PREALLOC_LIMIT>;

/// Uses the bincode-compatible wire format and permits allocations up to the account data limit.
#[cfg(feature = "wincode")]
pub const WINCODE_CONFIG: WincodeConfig = wincode::config::Configuration::default()
    .with_preallocation_size_limit::<WINCODE_PREALLOC_LIMIT>(
);

#[cfg(test)]
mod tests;
