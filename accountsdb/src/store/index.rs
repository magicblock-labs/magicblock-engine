//! LMDB index for persisted accounts.
//!
//! The index maps compact pubkey tags to storage offsets and owner tags,
//! plus a freelist keyed by image size.

use std::{convert::Infallible, fs, mem, path::Path};

use heed::{
    CommitOrAbort, Database, DatabaseFlags, Env, EnvFlags, EnvOpenOptions, IntegerComparator,
    Result, RoIter, RoTxn, RwTxn, WithTls, iteration_method::MoveOnCurrentKeyDuplicates,
};
use solana_pubkey::Pubkey;

use crate::store::kv::{KeyTail, Offset, OwnerAndOffset, PubkeyBytes, U64LE};

/// LMDB map size for the index database.
#[cfg(feature = "testkit")]
const INDEX_MAP_SIZE: usize = nucleus::MB;
#[cfg(not(feature = "testkit"))]
const INDEX_MAP_SIZE: usize = nucleus::GB;
/// Subdirectory used for the LMDB index.
const INDEX_SUBDIR: &str = "index";
/// Accounts table name.
const ACCOUNTS_INDEX: &str = "accounts";
/// Program ownership table name.
const PROGRAMS_INDEX: &str = "programs";
/// Freelist table name.
const FREELIST_INDEX: &str = "freelist";

/// Iterator over all persisted accounts in pubkey order.
type RoAccountIter<'a> = RoIter<'a, PubkeyBytes, OwnerAndOffset>;
/// Duplicate iterator over program-owned persisted accounts.
type RoProgramIter<'a> = RoIter<'a, KeyTail, Offset, MoveOnCurrentKeyDuplicates>;
/// Read-only transaction using heed thread-local storage.
pub(crate) type RoTxnTls<'e> = RoTxn<'e, WithTls>;
/// Optional write transaction used by batched updates.
pub(crate) type OptRwTxn<'t, 'e> = &'t mut Option<RwTxn<'e>>;
/// Optional read transaction used by batched reads.
pub(crate) type OptRoTxn<'t, 'e> = &'t mut Option<RoTxnTls<'e>>;

/// Uses the supplied write transaction or opens one against `env` on demand.
pub(crate) fn write_txn<'t, 'e>(env: &'e Env, txn: OptRwTxn<'t, 'e>) -> Result<&'t mut RwTxn<'e>> {
    if let Some(txn) = txn {
        return Ok(txn);
    }
    Ok(txn.insert(env.write_txn()?))
}

/// Uses the supplied read transaction or opens one against `env` on demand.
pub(crate) fn read_txn<'t, 'e>(env: &'e Env, txn: OptRoTxn<'t, 'e>) -> Result<&'t RoTxnTls<'e>> {
    if let Some(txn) = txn {
        return Ok(txn);
    }
    Ok(txn.insert(env.read_txn()?))
}

/// Iterator over persisted accounts.
pub(crate) struct AccountIter<'a> {
    /// Iterator over pubkeys and their persisted offsets and owner tags.
    pub(super) inner: RoAccountIter<'a>,
    /// Keeps the read transaction alive for the iterator lifetime.
    pub(super) _txn: RoTxnTls<'a>,
}
/// Duplicate iterator over persisted accounts for one owner.
pub(crate) struct OwnerIter<'a> {
    /// Iterator over the persisted offsets indexed under one owner tag.
    pub(crate) inner: RoProgramIter<'a>,
    /// Keeps the read transaction alive for the iterator lifetime.
    pub(crate) _txn: RoTxnTls<'a>,
}

/// LMDB index over persisted account offsets and owners.
pub(crate) struct Index {
    /// LMDB environment for the on-disk index.
    pub(super) env: Env,
    /// Account pubkey -> offset + owner keytag.
    pub(super) accounts: Database<'static, PubkeyBytes, OwnerAndOffset>,
    /// Owner keytag -> multiple account offsets, stored as duplicate values.
    pub(super) programs: Database<'static, KeyTail, Offset>,
    /// Image size in storage units -> multiple free offsets, stored as duplicate values.
    pub(super) freelist: Database<'static, U64LE, Offset, IntegerComparator>,
}

impl Index {
    /// Opens or creates the index directory and databases.
    pub(crate) fn new(path: &Path) -> crate::Result<Self> {
        let path = path.join(INDEX_SUBDIR);
        fs::create_dir_all(&path)?;
        // SAFETY: this process owns the index directory for the lifetime of
        // the database, so the backing files are not mutated behind LMDB's back.
        let env = unsafe {
            EnvOpenOptions::new()
                .max_dbs(3)
                .max_readers(256)
                .map_size(INDEX_MAP_SIZE)
                .flags(EnvFlags::WRITE_MAP)
                .flags(EnvFlags::NO_READ_AHEAD)
                .flags(EnvFlags::NO_SYNC)
                .open(path)?
        };

        let txn = env.write_txn()?;
        let databases = env.create_databases_and_commit(txn, |opener, txn| -> Result<_> {
            let accounts = opener.database_options().name(ACCOUNTS_INDEX).types().create(txn)?;
            let programs = opener
                .database_options()
                .name(PROGRAMS_INDEX)
                .flags(DatabaseFlags::DUP_SORT | DatabaseFlags::DUP_FIXED)
                .types()
                .create(txn)?;
            let freelist = opener
                .database_options()
                .name(FREELIST_INDEX)
                .flags(DatabaseFlags::DUP_SORT | DatabaseFlags::DUP_FIXED)
                .key_comparator()
                .types()
                .create(txn)?;
            Ok(CommitOrAbort::<_, Infallible>::Commit((
                accounts, programs, freelist,
            )))
        })?;
        let (accounts, programs, freelist) = match databases {
            CommitOrAbort::Commit(databases) => databases,
            CommitOrAbort::Abort(never) => match never {},
        };
        Ok(Self {
            env,
            accounts,
            programs,
            freelist,
        })
    }

    /// Returns the owning heed environment.
    pub(crate) fn env(&self) -> &Env {
        &self.env
    }

    /// Flushes the index databases to durable storage.
    pub(crate) fn flush(&self) -> Result<()> {
        self.env.force_sync()
    }

    /// Returns the persisted offset for `pubkey`.
    pub(crate) fn offset(&self, key: &Pubkey, txn: &RoTxn<'_>) -> Result<Option<Offset>> {
        let entry = self.accounts.get(txn, key)?;
        Ok(entry.map(|e| e.offset))
    }

    /// Takes a freed span from the freelist when one matches `units`.
    pub(crate) fn allocate(&self, units: u64, txn: &mut RwTxn<'_>) -> Result<Option<Offset>> {
        let offset = self.freelist.get(txn, &units)?;
        if let Some(offset) = offset {
            self.freelist.delete_one_duplicate(txn, &units, &offset)?;
            Ok(Some(offset))
        } else {
            Ok(None)
        }
    }

    /// Inserts an account and its owner mapping.
    pub(crate) fn insert(
        &self,
        key: &Pubkey,
        data: OwnerAndOffset,
        txn: &mut RwTxn<'_>,
    ) -> Result<()> {
        self.accounts.put(txn, key, &data)?;
        let OwnerAndOffset { owner, offset } = data;
        self.programs.put(txn, &owner, &offset)
    }

    /// Removes an account and returns its persisted offset.
    pub(crate) fn delete(&self, key: &Pubkey, txn: &mut RwTxn<'_>) -> Result<Option<Offset>> {
        let Some(entry) = self.accounts.get(txn, key)? else {
            return Ok(None);
        };

        let OwnerAndOffset { owner, offset } = entry;
        self.accounts.delete(txn, key)?;

        self.programs.delete_one_duplicate(txn, &owner, &offset)?;
        Ok(Some(offset))
    }

    /// Returns the duplicate iterator for accounts owned by `owner`.
    pub(crate) fn program<'a>(&'a self, owner: Pubkey) -> Result<Option<OwnerIter<'a>>> {
        let owner = owner.into();
        let txn = self.env.read_txn()?;
        let Some(iter) = self.programs.get_duplicates(&txn, &owner)? else {
            return Ok(None);
        };
        // The duplicate iterator borrows `txn`; storing it in the wrapper keeps
        // the borrow alive for the iterator lifetime.
        // SAFETY: the wrapper owns `txn`, so the duplicate iterator cannot outlive it.
        let iter = unsafe { mem::transmute::<RoProgramIter<'_>, RoProgramIter<'a>>(iter) };
        Ok(Some(OwnerIter { _txn: txn, inner: iter }))
    }

    /// Returns an iterator over all accounts in pubkey order.
    pub(crate) fn accounts<'a>(&'a self) -> Result<AccountIter<'a>> {
        let txn = self.env.read_txn()?;
        let iter = self.accounts.iter(&txn)?;
        // The iterator borrows `txn`; storing it in the wrapper keeps the
        // transaction alive for the iterator lifetime.
        // SAFETY: the wrapper owns `txn`, so the iterator cannot outlive it.
        let iter = unsafe { mem::transmute::<RoAccountIter<'_>, RoAccountIter<'a>>(iter) };
        Ok(AccountIter { _txn: txn, inner: iter })
    }

    /// Moves an account entry to a new owner while preserving its offset.
    pub(crate) fn update_owner(
        &self,
        acc: &Pubkey,
        new: KeyTail,
        txn: &mut RwTxn<'_>,
    ) -> Result<()> {
        let Some(val) = self.accounts.get(txn, acc)? else {
            return Ok(());
        };
        let OwnerAndOffset { owner: old, offset } = val;
        self.programs.delete_one_duplicate(txn, &old, &offset)?;

        let data = OwnerAndOffset { owner: new, offset };
        self.accounts.put(txn, acc, &data)?;
        self.programs.put(txn, &new, &offset)
    }

    /// Moves an account entry to a new offset while preserving its owner.
    pub(crate) fn relocate(
        &self,
        key: &Pubkey,
        old: Offset,
        new: OwnerAndOffset,
        txn: &mut RwTxn<'_>,
    ) -> Result<()> {
        self.accounts.put(txn, key, &new)?;
        let OwnerAndOffset { owner, offset } = new;
        self.programs.delete_one_duplicate(txn, &owner, &old)?;
        self.programs.put(txn, &owner, &offset)
    }
}
