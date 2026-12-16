//! Typed access to account data.

#[cfg(feature = "bincode")]
mod bincode_state;
#[cfg(feature = "bincode")]
pub use bincode_state::StateMut;

#[cfg(feature = "wincode")]
mod wincode_state;
#[cfg(feature = "wincode")]
pub use wincode_state::StateMutWincode;
