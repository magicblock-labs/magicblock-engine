//! Keeper error types.

use std::io;

use accountsdb::{AccountsDBError, SnapshotError};
use derive_more::From;
use flume::SendError;
use ledger::{LedgerError, LedgerRequestError, request::ReadRequest, schema::Event};
use nucleus::shutdown::Service;
use solana_instruction_error::InstructionError;
use solana_pubkey::Pubkey;

use crate::feed;

/// Errors produced while initializing, finalizing, or serving keeper state.
#[derive(Debug, thiserror::Error, From)]
pub enum KeeperError {
    /// Filesystem or archive IO failed.
    #[error("io: {0}")]
    IO(#[source] io::Error),
    /// Accounts database operation failed.
    #[error("accountsdb: {0}")]
    AccountsDB(#[source] AccountsDBError),
    /// Snapshot creation, restore, or archive operation failed.
    #[error("snapshot: {0}")]
    Snapshot(#[source] SnapshotError),
    /// Ledger initialization or append failed.
    #[error("ledger: {0}")]
    Ledger(#[source] LedgerError),
    /// A background service is no longer reachable, so the request was dropped.
    #[error("service became unavailable: {0:?}")]
    ServiceUnavailable(Service),
    /// No ledger reader is listening on the shared request queue.
    #[error("ledger reader queue closed")]
    LedgerReadersUnavailable,
    /// Ledger read request failed before a response was received.
    #[error("ledger read request: {0}")]
    LedgerRequest(#[source] LedgerRequestError),
    /// A process-lifetime unicast stream was already registered.
    #[error("subscription already registered: {0}")]
    SubscriptionRegistered(&'static str),
    /// Opening, configuring, or reading the feed failed.
    #[error("{0}")]
    Feed(#[source] feed::Error),
    /// A sysvar required by persisted non-genesis state is missing.
    #[error("missing required sysvar: {0}")]
    MissingSysvar(Pubkey),
    /// A persisted sysvar could not be decoded.
    #[error("could not decode sysvar {0}")]
    DecodeSysvar(Pubkey, #[source] wincode::ReadError),
    /// A sysvar update could not be written to the account.
    #[error("could not write sysvar {0}")]
    WriteSysvar(Pubkey, #[source] InstructionError),
    /// Reconstructed state does not match the authenticated upstream seal.
    #[error("reconstructed state does not match superblock {0}")]
    SealMismatch(u64),
    /// Reconstructed state does not match the authenticated upstream checkpoint.
    #[error("reconstructed state does not match checkpoint")]
    CheckpointMismatch,
}

impl From<SendError<Event>> for KeeperError {
    fn from(_: SendError<Event>) -> Self {
        Self::ServiceUnavailable(Service::LedgerAppender)
    }
}

impl From<SendError<ReadRequest>> for KeeperError {
    fn from(_: SendError<ReadRequest>) -> Self {
        Self::LedgerReadersUnavailable
    }
}

/// Result type used by keeper APIs.
pub type Result<T> = std::result::Result<T, KeeperError>;
