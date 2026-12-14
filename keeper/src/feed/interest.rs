//! Transport-neutral interest compiled once for each feed generation.

use agave_transaction_view::transaction_version::TransactionVersion;
use ahash::AHashMap;
use smallvec::SmallVec;
use solana_account::{AccountSharedData, ReadableAccount};
use solana_pubkey::Pubkey;
use solana_signature::Signature;

use super::{Error, TransactionView};

/// A predicate over the committed, unsliced account data.
pub struct Memcmp {
    /// Byte offset into the image.
    pub offset: usize,
    /// Exact bytes to compare.
    pub bytes: Vec<u8>,
}

/// An account filter scoped to an adapter ID. Values in a key or owner list
/// are alternatives; the populated fields and data predicates must all match.
pub struct AccountSelector {
    /// Opaque ID. The adapter assigns a unique ID to each selector in the table.
    pub id: u64,
    /// Account keys that can match.
    pub accounts: Vec<Pubkey>,
    /// Owners that can match.
    pub owners: Vec<Pubkey>,
    /// Exact size, if constrained.
    pub data_size: Option<usize>,
    /// Comparisons that must all match.
    pub memcmp: Vec<Memcmp>,
}

/// Aggregate interest for the whole feed. The adapter owns client labels and
/// fanout; an empty account list subscribes to no account writes.
#[derive(Default)]
pub struct Interest {
    /// Account selectors, each anchored by account key or owner.
    pub accounts: Vec<AccountSelector>,
    /// Coarse gates for public transactions.
    pub transactions: TransactionInterest,
    /// Whether to publish slot boundaries.
    pub slots: bool,
}

/// Necessary conditions for downstream interest, split by execution outcome.
#[derive(Default)]
pub struct TransactionInterest {
    /// Candidates with successful execution.
    pub succeeded: TransactionCandidates,
    /// Candidates with failed loading or execution.
    pub failed: TransactionCandidates,
}

impl TransactionInterest {
    /// Publish all standard transactions, regardless of outcome.
    pub const ALL: Self = Self {
        succeeded: TransactionCandidates::All,
        failed: TransactionCandidates::All,
    };

    pub(super) fn candidates(&self, succeeded: bool) -> Option<&TransactionCandidates> {
        let candidates = if succeeded { &self.succeeded } else { &self.failed };
        (!matches!(candidates, TransactionCandidates::None)).then_some(candidates)
    }

    fn normalize(&mut self) {
        for candidates in [&mut self.succeeded, &mut self.failed] {
            let TransactionCandidates::Any { signatures, accounts } = candidates else {
                continue;
            };
            signatures.sort_unstable();
            signatures.dedup();
            accounts.sort_unstable();
            accounts.dedup();
            if signatures.is_empty() && accounts.is_empty() {
                *candidates = TransactionCandidates::None;
            }
        }
    }
}

/// An adapter's conservative union of possible matches for one outcome.
/// This gate may admit false positives; the adapter applies the exact filters.
#[derive(Default)]
pub enum TransactionCandidates {
    /// No transaction of this outcome is interesting.
    #[default]
    None,
    /// At least one selector has no positive key or signature constraint.
    All,
    /// Match the first signature or any static account key.
    Any {
        /// Candidate first signatures.
        signatures: Vec<Signature>,
        /// Candidate static account keys.
        accounts: Vec<Pubkey>,
    },
}

impl TransactionCandidates {
    pub(super) fn matches(&self, view: &TransactionView) -> bool {
        if matches!(view.version(), TransactionVersion::Magicblock) {
            return false;
        }
        let Self::Any { signatures, accounts } = self else {
            return matches!(self, Self::All);
        };

        let signature_matches =
            !signatures.is_empty() && signatures.binary_search(&view.signatures()[0]).is_ok();
        if signature_matches {
            return true;
        }

        match accounts.as_slice() {
            [] => false,
            [only] => view.static_account_keys().contains(only),
            _ => view.static_account_keys().iter().any(|key| accounts.binary_search(key).is_ok()),
        }
    }
}

pub(super) struct CompiledInterest {
    pub(super) accounts: AccountMatcher,
    pub(super) transactions: TransactionInterest,
    pub(super) slots: bool,
}

impl CompiledInterest {
    pub(super) fn compile(mut interest: Interest) -> Result<Self, Error> {
        let accounts = AccountMatcher::compile(interest.accounts)?;
        interest.transactions.normalize();
        Ok(Self {
            accounts,
            transactions: interest.transactions,
            slots: interest.slots,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        let no_transactions = matches!(
            (&self.transactions.succeeded, &self.transactions.failed),
            (TransactionCandidates::None, TransactionCandidates::None)
        );
        self.accounts.is_empty() && no_transactions && !self.slots
    }
}

pub(super) struct AccountMatcher {
    selectors: Vec<CompiledSelector>,
    routes: AccountRoutes,
}

type AccountBuckets = AHashMap<Pubkey, Vec<usize>>;
// For one or two anchors, direct key comparison is cheaper than a hash lookup.
type InlineAnchors = SmallVec<[(Anchor, usize); 2]>;

enum AccountRoutes {
    Inline(InlineAnchors),
    Indexed { accounts: AccountBuckets, owners: AccountBuckets },
}

enum Anchor {
    Account(Pubkey),
    Owner(Pubkey),
}

struct CompiledSelector {
    id: u64,
    owners: Vec<Pubkey>,
    data_size: Option<usize>,
    memcmp: Vec<Memcmp>,
}

impl AccountMatcher {
    pub(super) fn is_empty(&self) -> bool {
        self.selectors.is_empty()
    }

    fn compile(selectors: Vec<AccountSelector>) -> Result<Self, Error> {
        let mut compiled = Vec::with_capacity(selectors.len());
        let mut anchors = InlineAnchors::new();
        for AccountSelector {
            id,
            accounts,
            owners,
            data_size,
            memcmp,
        } in selectors
        {
            let by_owner = accounts.is_empty();
            if by_owner && owners.is_empty() {
                return Err(Error::UnkeyedSelector(id));
            }
            // Use one anchor family per selector so it can't match twice.
            // When anchored by account, the owner list stays in the selector.
            let (mut anchor_keys, mut owners) =
                if by_owner { (owners, Vec::new()) } else { (accounts, owners) };
            anchor_keys.sort_unstable();
            anchor_keys.dedup();
            owners.sort_unstable();
            let index = compiled.len();
            for key in anchor_keys {
                let anchor = if by_owner { Anchor::Owner(key) } else { Anchor::Account(key) };
                anchors.push((anchor, index));
            }
            compiled.push(CompiledSelector { id, owners, data_size, memcmp });
        }
        if !anchors.spilled() {
            // Keep pubkey matches before owner matches in either representation.
            anchors.sort_by_key(|(anchor, _)| matches!(anchor, Anchor::Owner(_)));
            let routes = AccountRoutes::Inline(anchors);
            return Ok(Self { selectors: compiled, routes });
        }

        let mut accounts = AccountBuckets::default();
        let mut owners = AccountBuckets::default();
        for (anchor, selector) in anchors {
            match anchor {
                Anchor::Account(key) => accounts.entry(key).or_default().push(selector),
                Anchor::Owner(owner) => owners.entry(owner).or_default().push(selector),
            }
        }
        let routes = AccountRoutes::Indexed { accounts, owners };
        Ok(Self { selectors: compiled, routes })
    }

    /// Returns each selector ID that matches this committed image.
    pub(super) fn matching_ids(
        &self,
        key: &Pubkey,
        account: &AccountSharedData,
    ) -> SmallVec<[u64; 1]> {
        let mut matches = SmallVec::new();
        let mut consider = |index: usize| {
            let selector = &self.selectors[index];
            if selector.matches(account) {
                matches.push(selector.id);
            }
        };
        match &self.routes {
            AccountRoutes::Inline(anchors) => {
                for (anchor, index) in anchors {
                    let matched = match anchor {
                        Anchor::Account(candidate) => candidate == key,
                        Anchor::Owner(candidate) => candidate == account.owner(),
                    };
                    if matched {
                        consider(*index);
                    }
                }
            }
            AccountRoutes::Indexed { accounts, owners } => {
                let by_owner = if owners.is_empty() { None } else { owners.get(account.owner()) };
                for &index in accounts.get(key).into_iter().chain(by_owner).flatten() {
                    consider(index);
                }
            }
        }
        matches
    }
}

impl CompiledSelector {
    fn matches(&self, account: &AccountSharedData) -> bool {
        let owner_matches =
            self.owners.is_empty() || self.owners.binary_search(account.owner()).is_ok();
        if !owner_matches {
            return false;
        }

        let size_matches = self.data_size.is_none_or(|size| size == account.data().len());
        if !size_matches {
            return false;
        }

        self.memcmp.iter().all(|comparison| {
            let suffix = account.data().get(comparison.offset..);
            suffix.is_some_and(|suffix| suffix.starts_with(&comparison.bytes))
        })
    }
}
