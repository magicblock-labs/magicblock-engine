# Agave 4.5.0 port

Agave baseline: `v4.2.2` (`c9c6f3287e26`) to `v4.5.0` (`889c59a6add6`).
The independent baselines are SDK account 5.1.1 and transaction-view 10.1.0.
All five runtime patches still resolve to Engine-owned crates.

The graph uses one wincode version (0.6.3). SDK 3.x instruction types remain
behind the independently versioned CPI and compute-budget interfaces; Engine
uses the 4.x SDK instruction type at its runtime boundaries.

## Port disposition

| Upstream change | Engine disposition |
| --- | --- |
| SBPF 0.27.0 host buffers and mutable translation | Adopt the new mapping interface for serialization, VM stores, CPI, and the unchanged-copy fallback. Check growth bounds before marking an account touched; retain the Magic-account resize restriction and canonical pointer checks. |
| Message dispatch and compute meter ownership | Move dispatch to `InvokeContext` and the meter to `TransactionContext`. Read program indices from the message, as Agave does. Keep preparing top-level frames one at a time because Engine reserves trace slots for the remaining instructions. |
| SDK account and sysvar codecs | Use the SDK's `WINCODE_CONFIG` for typed account state, including its 10 MiB allocation guard. Preserve stored sysvar bytes and padding, the ledger schema, and the optional legacy account APIs. |
| Transaction views and V1 account limit | Adapt the message and transaction traits; always allow up to 96 account keys for standard V1 (SIMD-0596). Retain the checked frame parser, version 127, signing range, and Engine's lookup-table policy. |
| CPI nesting, account infos, and cost | Engine always allows eight nested CPIs. Like Agave 4.5, it allows 255 account infos per CPI and always charges a 946 CU base cost plus instruction and account-info translation. The trace limit is separate. |
| ABI v1 input metadata | Always append the SIMD-0449 pointer table and populate `r3`–`r5` for SIMD-0683. Leave ABI v0 unchanged. |
| 4.5 syscall interfaces | Always register `sol_invoke_signed_v2` (SIMD-0670) for execution and simulation. Keep Agave's ABIv0 rejection and Engine's shared CPI validation and writeback. |
| P-256 curve operations | Always enable SIMD-0565 for execution and simulation, using Agave's existing handlers and CU costs. The separate signature-verification precompile policy is unchanged. |
| Big integer modular exponentiation | Always register `sol_big_mod_exp` (SIMD-0529) for execution and simulation, retaining Agave's operand validation and CU costs. |
| Hashing and CU reporting | Always register `sol_blake3`, `sol_sha512`, and `sol_remaining_compute_units`. Never register `sol_get_epoch_stake`: Engine does not maintain validator stake state. |
| Volatile snapshot encoding | Stream `volatile.db` with wincode while preserving the original bincode map format. Restore bounds decoding by the file size and inserts directly into the volatile store. |
| Validator-only loading and cache machinery | Omit fork-aware caches, validator writeback, address lookup resolution, and deployment policy. Callers still supply normalized ELF and own persistence. |

Recovery re-executes ledger transactions. A transaction that previously failed
only because it exceeded the old CPI depth limit may have a different outcome
after the upgrade, even when the ledger bytes are readable. A disposable ledger
containing an old depth-five failure reproduced a checksum mismatch under 4.5;
a ledger with unchanged execution replayed successfully. Upgrade from durable
AccountsDB state or a snapshot past the affected transaction; a ledger checksum
checkpoint alone does not restore account state. The runtime does not switch
stack limits by slot.
