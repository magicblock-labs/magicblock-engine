//! Cross-program invocation translation and dispatch.

use {
    crate::{
        invoke_context::{InvokeContext, SerializedAccountMetadata},
        memory::{
            MemoryTranslationError, translate_slice, translate_type, translate_type_mut_for_cpi,
            translate_vm_slice,
        },
        serialization::{account_data_region_size, create_memory_region_of_account},
    },
    solana_account_info::AccountInfo,
    solana_instruction::{AccountMeta, Instruction},
    solana_instruction_error::InstructionError,
    solana_loader_v3_interface::instruction as bpf_loader_upgradeable,
    solana_pubkey::{MAX_SEEDS, Pubkey, PubkeyError},
    solana_sbpf::{ebpf, memory_region::MemoryMapping},
    solana_sdk_ids::{bpf_loader, bpf_loader_deprecated, native_loader},
    solana_stable_layout::stable_instruction::StableInstruction,
    solana_svm_log_collector::ic_msg,
    solana_svm_measure::measure::Measure,
    solana_transaction_context::{
        IndexOfAccount, MAX_ACCOUNTS_PER_INSTRUCTION, MAX_INSTRUCTION_DATA_LEN,
        instruction_accounts::BorrowedInstructionAccount, vm_slice::VmSlice,
    },
    std::mem,
    thiserror::Error,
};

/// Errors produced while translating or dispatching a CPI request.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CpiError {
    #[error("Invalid pointer")]
    InvalidPointer,
    #[error("Too many signers")]
    TooManySigners,
    #[error("Could not create program address with signer seeds: {0}")]
    BadSeeds(PubkeyError),
    #[error("InvalidLength")]
    InvalidLength,
    #[error("Invoked an instruction with too many accounts ({num_accounts} > {max_accounts})")]
    MaxInstructionAccountsExceeded { num_accounts: u64, max_accounts: u64 },
    #[error("Invoked an instruction with data that is too large ({data_len} > {max_data_len})")]
    MaxInstructionDataLenExceeded { data_len: u64, max_data_len: u64 },
    #[error(
        "Invoked an instruction with too many account info's ({num_account_infos} > \
         {max_account_infos})"
    )]
    MaxInstructionAccountInfosExceeded { num_account_infos: u64, max_account_infos: u64 },
    #[error("Program {0} not supported by inner instructions")]
    ProgramNotSupported(Pubkey),
}

type Error = Box<dyn std::error::Error>;

const SUCCESS: u64 = 0;
/// Maximum signer seed groups accepted by CPI.
const MAX_SIGNERS: usize = 16;
/// SIMD-0339 `AccountInfo` translation byte size.
///
/// Fixed size of **80 bytes** for each AccountInfo, broken down as:
/// - 32 bytes for account address
/// - 32 bytes for owner address
/// - 8 bytes for lamport balance
/// - 8 bytes for data length
const ACCOUNT_INFO_BYTE_SIZE: usize = 80;

/// Rust representation of C's SolInstruction
#[derive(Debug)]
#[repr(C)]
pub struct SolInstruction {
    pub program_id_addr: u64,
    pub accounts_addr: u64,
    pub accounts_len: u64,
    pub data_addr: u64,
    pub data_len: u64,
}

/// Rust representation of C's SolAccountMeta
#[derive(Debug)]
#[repr(C)]
struct SolAccountMeta {
    pub pubkey_addr: u64,
    pub is_writable: bool,
    pub is_signer: bool,
}

/// Indexed account meta used by the ABIv1 CPI syscall.
#[repr(C)]
struct SolAccountMetaV2 {
    account_index: u16,
    is_writable: u8,
    is_signer: u8,
}

/// Byte-valid representation of an account meta supplied by an SBF program.
#[repr(C)]
struct UntrustedAccountMeta {
    pubkey: [u8; 32],
    is_signer: u8,
    is_writable: u8,
}

/// Byte-valid representation of C's `SolAccountMeta`.
#[repr(C)]
struct UntrustedSolAccountMeta {
    pubkey_addr: [u8; 8],
    is_writable: u8,
    is_signer: u8,
    padding: [u8; 6],
}

const _: () = assert!(std::mem::size_of::<UntrustedAccountMeta>() == size_of::<AccountMeta>());
const _: () =
    assert!(std::mem::size_of::<UntrustedSolAccountMeta>() == size_of::<SolAccountMeta>());

fn translate_bool(value: u8) -> Result<bool, Error> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Box::new(InstructionError::InvalidArgument)),
    }
}

/// Rust representation of C's SolAccountInfo
#[derive(Debug)]
#[repr(C)]
struct SolAccountInfo {
    pub key_addr: u64,
    pub lamports_addr: u64,
    pub data_len: u64,
    pub data_addr: u64,
    pub owner_addr: u64,
    pub rent_epoch: u64,
    pub is_signer: bool,
    pub is_writable: bool,
    pub executable: bool,
}

/// Maximum number of account infos passed to a single CPI.
const MAX_CPI_ACCOUNT_INFOS: usize = 255;

/// Check that an account info pointer field points to the expected address
fn check_account_info_pointer(
    invoke_context: &InvokeContext,
    vm_addr: u64,
    expected_vm_addr: u64,
    field: &str,
) -> Result<(), Error> {
    if vm_addr != expected_vm_addr {
        ic_msg!(
            invoke_context,
            "Invalid account info pointer `{}': {:#x} != {:#x}",
            field,
            vm_addr,
            expected_vm_addr
        );
        return Err(Box::new(CpiError::InvalidPointer));
    }
    Ok(())
}

/// Check that an instruction's account and data lengths are within limits
fn check_instruction_size(num_accounts: usize, data_len: usize) -> Result<(), Error> {
    if num_accounts > MAX_ACCOUNTS_PER_INSTRUCTION {
        return Err(Box::new(CpiError::MaxInstructionAccountsExceeded {
            num_accounts: num_accounts as u64,
            max_accounts: MAX_ACCOUNTS_PER_INSTRUCTION as u64,
        }));
    }
    if data_len > MAX_INSTRUCTION_DATA_LEN {
        return Err(Box::new(CpiError::MaxInstructionDataLenExceeded {
            data_len: data_len as u64,
            max_data_len: MAX_INSTRUCTION_DATA_LEN as u64,
        }));
    }
    Ok(())
}

/// Check that the number of account infos is within the CPI limit
fn check_account_infos(num_account_infos: usize) -> Result<(), Error> {
    let num_account_infos = num_account_infos as u64;
    let max_account_infos = MAX_CPI_ACCOUNT_INFOS as u64;
    if num_account_infos > max_account_infos {
        return Err(Box::new(CpiError::MaxInstructionAccountInfosExceeded {
            num_account_infos,
            max_account_infos,
        }));
    }
    Ok(())
}

fn charge_instruction_translation(
    invoke_context: &InvokeContext,
    account_metas: usize,
    data_len: usize,
) -> Result<(), Error> {
    let bytes_per_unit = invoke_context.get_execution_cost().cpi_bytes_per_unit;
    let data_units = (data_len as u64).checked_div(bytes_per_unit).unwrap_or(u64::MAX);
    // Charge for the translated meta, regardless of its input ABI layout.
    let meta_units = (account_metas.saturating_mul(size_of::<AccountMeta>()) as u64)
        .checked_div(bytes_per_unit)
        .unwrap_or(u64::MAX);
    consume_compute_meter(invoke_context, data_units.saturating_add(meta_units))
}

/// Check whether a program is authorized for CPI
fn check_authorized_program(
    program_id: &Pubkey,
    instruction_data: &[u8],
    invoke_context: &InvokeContext,
) -> Result<(), Error> {
    if native_loader::check_id(program_id)
        || bpf_loader::check_id(program_id)
        || bpf_loader_deprecated::check_id(program_id)
        || (solana_sdk_ids::bpf_loader_upgradeable::check_id(program_id)
            && !(bpf_loader_upgradeable::is_upgrade_instruction(instruction_data)
                || bpf_loader_upgradeable::is_set_authority_instruction(instruction_data)
                || (invoke_context.get_feature_set().enable_bpf_loader_set_authority_checked_ix
                    && bpf_loader_upgradeable::is_set_authority_checked_instruction(
                        instruction_data,
                    ))
                || bpf_loader_upgradeable::is_close_instruction(instruction_data)))
        || invoke_context.is_precompile(program_id)
    {
        return Err(Box::new(CpiError::ProgramNotSupported(*program_id)));
    }
    Ok(())
}

/// Host side representation of AccountInfo or SolAccountInfo passed to the CPI syscall.
///
/// At the start of a CPI, this can be different from the data stored in the
/// corresponding BorrowedAccount, and needs to be synched.
#[derive(Debug)]
pub struct CallerAccount<'a> {
    pub lamports: &'a mut u64,
    pub owner: &'a mut Pubkey,
    // The original data length of the account at the start of the current
    // instruction. We use this to determine whether an account was shrunk or
    // grown before or after CPI, and to derive the vm address of the realloc
    // region.
    pub original_data_len: usize,
    // This points to the data section for this account, as serialized and
    // mapped inside the vm (see serialize_parameters() in
    // BpfExecutor::execute).
    //
    // Empty when account data is directly mapped.
    pub serialized_data: &'a mut [u8],
    // Given the corresponding input AccountInfo::data, vm_data_addr points to
    // the pointer field and ref_to_len_in_vm points to the length field.
    pub vm_data_addr: u64,
    pub ref_to_len_in_vm: &'a mut u64,
}

impl<'a> CallerAccount<'a> {
    pub fn get_serialized_data(
        check_aligned: bool,
        original_data_len: usize,
        len: usize,
    ) -> Result<&'a mut [u8], Error> {
        let address_space_reserved_for_account =
            account_data_region_size(!check_aligned, original_data_len);
        if len > address_space_reserved_for_account {
            return Err(InstructionError::InvalidRealloc.into());
        }
        Ok(&mut [])
    }

    // Create a CallerAccount given an AccountInfo.
    pub fn from_account_info(
        invoke_context: &InvokeContext,
        memory_mapping: &solana_sbpf::memory_region::MemoryMapping,
        check_aligned: bool,
        account_info: &solana_account_info::AccountInfo,
        account_metadata: &crate::invoke_context::SerializedAccountMetadata,
    ) -> Result<CallerAccount<'a>, Error> {
        use crate::memory::{translate_type, translate_type_mut_for_cpi};

        check_account_info_pointer(
            invoke_context,
            account_info.key as *const _ as u64,
            account_metadata.vm_key_addr,
            "key",
        )?;
        check_account_info_pointer(
            invoke_context,
            account_info.owner as *const _ as u64,
            account_metadata.vm_owner_addr,
            "owner",
        )?;

        // account_info points to host memory. The addresses used internally are
        // in vm space so they need to be translated.
        let lamports = {
            // Double translate lamports out of RefCell
            let ptr = translate_type::<u64>(
                memory_mapping,
                account_info.lamports.as_ptr() as u64,
                check_aligned,
            )?;
            if account_info.lamports.as_ptr() as u64 >= solana_sbpf::ebpf::MM_INPUT_START {
                return Err(Box::new(CpiError::InvalidPointer));
            }

            check_account_info_pointer(
                invoke_context,
                *ptr,
                account_metadata.vm_lamports_addr,
                "lamports",
            )?;
            translate_type_mut_for_cpi::<u64>(memory_mapping, *ptr, check_aligned)?
        };

        let owner = translate_type_mut_for_cpi::<Pubkey>(
            memory_mapping,
            account_info.owner as *const _ as u64,
            check_aligned,
        )?;

        let (serialized_data, vm_data_addr, ref_to_len_in_vm) = {
            if account_info.data.as_ptr() as u64 >= solana_sbpf::ebpf::MM_INPUT_START {
                return Err(Box::new(CpiError::InvalidPointer));
            }

            // Double translate data out of RefCell
            let data = *translate_type::<&[u8]>(
                memory_mapping,
                account_info.data.as_ptr() as *const _ as u64,
                check_aligned,
            )?;
            check_account_info_pointer(
                invoke_context,
                data.as_ptr() as u64,
                account_metadata.vm_data_addr,
                "data",
            )?;

            let vm_len_addr = (account_info.data.as_ptr() as *const u64 as u64)
                .saturating_add(size_of::<u64>() as u64);
            // In the same vein as the other check_account_info_pointer() checks, we don't lock
            // this pointer to a specific address but we don't want it to be inside accounts, or
            // callees might be able to write to the pointed memory.
            if vm_len_addr >= solana_sbpf::ebpf::MM_INPUT_START {
                return Err(Box::new(CpiError::InvalidPointer));
            }
            let ref_to_len_in_vm =
                translate_type_mut_for_cpi::<u64>(memory_mapping, vm_len_addr, false)?;
            let vm_data_addr = data.as_ptr() as u64;
            let serialized_data = CallerAccount::get_serialized_data(
                check_aligned,
                account_metadata.original_data_len,
                *ref_to_len_in_vm as usize,
            )?;
            (serialized_data, vm_data_addr, ref_to_len_in_vm)
        };

        Ok(CallerAccount {
            lamports,
            owner,
            original_data_len: account_metadata.original_data_len,
            serialized_data,
            vm_data_addr,
            ref_to_len_in_vm,
        })
    }

    // Create a CallerAccount given a SolAccountInfo.
    fn from_sol_account_info(
        invoke_context: &InvokeContext,
        memory_mapping: &solana_sbpf::memory_region::MemoryMapping,
        check_aligned: bool,
        vm_addr: u64,
        account_info: &SolAccountInfo,
        account_metadata: &crate::invoke_context::SerializedAccountMetadata,
    ) -> Result<CallerAccount<'a>, Error> {
        use crate::memory::translate_type_mut_for_cpi;

        check_account_info_pointer(
            invoke_context,
            account_info.key_addr,
            account_metadata.vm_key_addr,
            "key",
        )?;

        check_account_info_pointer(
            invoke_context,
            account_info.owner_addr,
            account_metadata.vm_owner_addr,
            "owner",
        )?;

        check_account_info_pointer(
            invoke_context,
            account_info.lamports_addr,
            account_metadata.vm_lamports_addr,
            "lamports",
        )?;

        check_account_info_pointer(
            invoke_context,
            account_info.data_addr,
            account_metadata.vm_data_addr,
            "data",
        )?;

        // account_info points to host memory. The addresses used internally are
        // in vm space so they need to be translated.
        let lamports = translate_type_mut_for_cpi::<u64>(
            memory_mapping,
            account_info.lamports_addr,
            check_aligned,
        )?;
        let owner = translate_type_mut_for_cpi::<Pubkey>(
            memory_mapping,
            account_info.owner_addr,
            check_aligned,
        )?;

        // we already have the host addr we want: &mut account_info.data_len.
        // The account info might be read only in the vm though, so we translate
        // to ensure we can write. This is tested by programs/sbf/rust/ro_modify
        // which puts SolAccountInfo in rodata.
        let vm_len_addr = vm_addr
            .saturating_add(&account_info.data_len as *const u64 as u64)
            .saturating_sub(account_info as *const _ as *const u64 as u64);
        // In the same vein as the other check_account_info_pointer() checks, we don't lock
        // this pointer to a specific address but we don't want it to be inside accounts, or
        // callees might be able to write to the pointed memory.
        if vm_len_addr >= solana_sbpf::ebpf::MM_INPUT_START {
            return Err(Box::new(CpiError::InvalidPointer));
        }
        let ref_to_len_in_vm =
            translate_type_mut_for_cpi::<u64>(memory_mapping, vm_len_addr, false)?;
        let serialized_data = CallerAccount::get_serialized_data(
            check_aligned,
            account_metadata.original_data_len,
            *ref_to_len_in_vm as usize,
        )?;

        Ok(CallerAccount {
            lamports,
            owner,
            original_data_len: account_metadata.original_data_len,
            serialized_data,
            vm_data_addr: account_info.data_addr,
            ref_to_len_in_vm,
        })
    }
}

/// Implemented by language specific data structure translators
pub trait SyscallInvokeSigned {
    fn translate_instruction(
        addr: u64,
        invoke_context: &InvokeContext,
    ) -> Result<Instruction, Error>;
    fn translate_accounts<'a>(
        account_infos_addr: u64,
        account_infos_len: u64,
        invoke_context: &InvokeContext,
    ) -> Result<Vec<TranslatedAccount<'a>>, Error>;
}

pub fn translate_instruction_rust(
    addr: u64,
    invoke_context: &InvokeContext,
) -> Result<Instruction, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping()?;
    let ix = translate_type::<StableInstruction>(memory_mapping, addr, check_aligned)?;
    let account_metas = translate_slice::<UntrustedAccountMeta>(
        memory_mapping,
        ix.accounts.as_vaddr(),
        ix.accounts.len(),
        check_aligned,
    )?;
    let data = translate_slice::<u8>(
        memory_mapping,
        ix.data.as_vaddr(),
        ix.data.len(),
        check_aligned,
    )?;

    check_instruction_size(account_metas.len(), data.len())?;

    charge_instruction_translation(invoke_context, account_metas.len(), data.len())?;

    let mut accounts = Vec::with_capacity(account_metas.len());
    for account_meta in account_metas {
        accounts.push(AccountMeta {
            pubkey: Pubkey::new_from_array(account_meta.pubkey),
            is_signer: translate_bool(account_meta.is_signer)?,
            is_writable: translate_bool(account_meta.is_writable)?,
        });
    }

    Ok(Instruction {
        accounts,
        data: data.to_vec(),
        program_id: ix.program_id,
    })
}

pub fn translate_accounts_rust<'a>(
    account_infos_addr: u64,
    account_infos_len: u64,
    invoke_context: &InvokeContext,
) -> Result<Vec<TranslatedAccount<'a>>, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping()?;
    let (account_infos, account_info_keys) = translate_account_infos(
        account_infos_addr,
        account_infos_len,
        |account_info: &AccountInfo| Ok(account_info.key as *const _ as u64),
        memory_mapping,
        invoke_context,
        check_aligned,
    )?;

    translate_accounts_common(
        &account_info_keys,
        account_infos,
        account_infos_addr,
        invoke_context,
        memory_mapping,
        check_aligned,
        |invoke_context, memory_mapping, check_aligned, _, account_info, account_metadata| {
            CallerAccount::from_account_info(
                invoke_context,
                memory_mapping,
                check_aligned,
                account_info,
                account_metadata,
            )
        },
    )
}

/// Translates signer seeds using the shared C and Rust VM slice layout.
pub fn translate_signers(
    program_id: &Pubkey,
    signers_seeds_addr: u64,
    signers_seeds_len: u64,
    invoke_context: &InvokeContext,
) -> Result<Vec<Pubkey>, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping()?;
    if signers_seeds_len == 0 {
        return Ok(vec![]);
    }
    let signers_seeds = translate_slice::<VmSlice<VmSlice<u8>>>(
        memory_mapping,
        signers_seeds_addr,
        signers_seeds_len,
        check_aligned,
    )?;
    if signers_seeds.len() > MAX_SIGNERS {
        return Err(Box::new(CpiError::TooManySigners));
    }
    signers_seeds
        .iter()
        .map(|signer_seeds| {
            let seeds = translate_vm_slice(signer_seeds, memory_mapping, check_aligned)?;
            if seeds.len() > MAX_SEEDS {
                return Err(Box::new(InstructionError::MaxSeedLengthExceeded) as Error);
            }
            let seeds_bytes = seeds
                .iter()
                .map(|seed| translate_vm_slice(seed, memory_mapping, check_aligned))
                .collect::<Result<Vec<_>, Error>>()?;
            Pubkey::create_program_address(&seeds_bytes, program_id)
                .map_err(|err| Box::new(CpiError::BadSeeds(err)) as Error)
        })
        .collect()
}

// Both language ABIs use the same seed layout and validation.
pub use translate_signers as translate_signers_c;
pub use translate_signers as translate_signers_rust;

fn translate_sol_instruction<T>(
    addr: u64,
    invoke_context: &InvokeContext,
    account_meta_alignment: usize,
    convert: impl Fn(&T, &MemoryMapping, bool) -> Result<AccountMeta, Error>,
) -> Result<Instruction, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping()?;
    let instruction = translate_type::<SolInstruction>(memory_mapping, addr, check_aligned)?;
    let program_id =
        translate_type::<Pubkey>(memory_mapping, instruction.program_id_addr, check_aligned)?;
    let account_metas = translate_slice::<T>(
        memory_mapping,
        instruction.accounts_addr,
        instruction.accounts_len,
        check_aligned,
    )?;
    // Byte-valid C metas can have weaker Rust alignment than their guest ABI.
    if check_aligned
        && !account_metas.is_empty()
        && !account_metas.as_ptr().addr().is_multiple_of(account_meta_alignment)
    {
        return Err(MemoryTranslationError::UnalignedPointer.into());
    }
    let data = translate_slice::<u8>(
        memory_mapping,
        instruction.data_addr,
        instruction.data_len,
        check_aligned,
    )?;

    check_instruction_size(account_metas.len(), data.len())?;
    charge_instruction_translation(invoke_context, account_metas.len(), data.len())?;

    let accounts = account_metas
        .iter()
        .map(|meta| convert(meta, memory_mapping, check_aligned))
        .collect::<Result<_, _>>()?;
    Ok(Instruction {
        accounts,
        data: data.to_vec(),
        program_id: *program_id,
    })
}

pub fn translate_instruction_c(
    addr: u64,
    invoke_context: &InvokeContext,
) -> Result<Instruction, Error> {
    translate_sol_instruction(
        addr,
        invoke_context,
        align_of::<SolAccountMeta>(),
        |meta: &UntrustedSolAccountMeta, mapping, aligned| {
            let is_signer = translate_bool(meta.is_signer)?;
            let is_writable = translate_bool(meta.is_writable)?;
            let pubkey_addr = u64::from_ne_bytes(meta.pubkey_addr);
            let pubkey = *translate_type(mapping, pubkey_addr, aligned)?;
            Ok(AccountMeta { pubkey, is_signer, is_writable })
        },
    )
}

pub fn translate_instruction_v2(
    addr: u64,
    invoke_context: &InvokeContext,
) -> Result<Instruction, Error> {
    let context = invoke_context.transaction_context.get_current_instruction_context()?;
    translate_sol_instruction(
        addr,
        invoke_context,
        align_of::<SolAccountMetaV2>(),
        |meta: &SolAccountMetaV2, _, _| {
            let is_signer = translate_bool(meta.is_signer)?;
            let is_writable = translate_bool(meta.is_writable)?;
            Ok(AccountMeta {
                pubkey: *context.get_key_of_instruction_account(meta.account_index)?,
                is_signer,
                is_writable,
            })
        },
    )
}

pub fn translate_accounts_c<'a>(
    account_infos_addr: u64,
    account_infos_len: u64,
    invoke_context: &InvokeContext,
) -> Result<Vec<TranslatedAccount<'a>>, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping()?;
    let (account_infos, account_info_keys) = translate_account_infos(
        account_infos_addr,
        account_infos_len,
        |account_info: &SolAccountInfo| Ok(account_info.key_addr),
        memory_mapping,
        invoke_context,
        check_aligned,
    )?;

    translate_accounts_common(
        &account_info_keys,
        account_infos,
        account_infos_addr,
        invoke_context,
        memory_mapping,
        check_aligned,
        CallerAccount::from_sol_account_info,
    )
}

pub fn translate_accounts_v2<'a>(
    account_metas_addr: u64,
    account_metas_len: u64,
    invoke_context: &InvokeContext,
) -> Result<Vec<TranslatedAccount<'a>>, Error> {
    let check_aligned = invoke_context.get_check_aligned();
    let mapping = invoke_context.memory_contexts.memory_mapping()?;
    let metadata = &invoke_context.memory_contexts.memory_context_abi_v1()?.accounts_metadata;
    let (metas, keys) = translate_account_infos(
        account_metas_addr,
        account_metas_len,
        |meta: &SolAccountMetaV2| {
            metadata
                .get(usize::from(meta.account_index))
                .map(|account| account.vm_key_addr)
                .ok_or_else(|| InstructionError::MissingAccount.into())
        },
        mapping,
        invoke_context,
        check_aligned,
    )?;
    translate_accounts_common(
        &keys,
        metas,
        account_metas_addr,
        invoke_context,
        mapping,
        check_aligned,
        |context, mapping, aligned, _, meta, canonical| {
            let account = metadata
                .get(usize::from(meta.account_index))
                .ok_or(InstructionError::MissingAccount)?;
            check_account_info_pointer(context, account.vm_addr, canonical.vm_addr, "account")?;
            // ABIv1 stores the data length immediately before the mapped bytes.
            let len_addr = canonical.vm_data_addr.saturating_sub(size_of::<u64>() as u64);
            let ref_to_len_in_vm = translate_type_mut_for_cpi::<u64>(mapping, len_addr, aligned)?;
            let serialized_data = CallerAccount::get_serialized_data(
                aligned,
                canonical.original_data_len,
                *ref_to_len_in_vm as usize,
            )?;
            Ok(CallerAccount {
                lamports: translate_type_mut_for_cpi(mapping, canonical.vm_lamports_addr, aligned)?,
                owner: translate_type_mut_for_cpi(mapping, canonical.vm_owner_addr, aligned)?,
                original_data_len: canonical.original_data_len,
                serialized_data,
                vm_data_addr: canonical.vm_data_addr,
                ref_to_len_in_vm,
            })
        },
    )
}

/// Dispatch a CPI after translating the caller's ABI.
pub fn cpi_common<S: SyscallInvokeSigned>(
    invoke_context: &mut InvokeContext,
    instruction_addr: u64,
    account_infos_addr: u64,
    account_infos_len: u64,
    signers_seeds_addr: u64,
    signers_seeds_len: u64,
) -> Result<u64, Error> {
    // CPI entry.
    //
    // Translate the inputs to the syscall and synchronize the caller's account
    // changes so the callee can see them.
    consume_compute_meter(
        invoke_context,
        invoke_context.get_execution_cost().invoke_units,
    )?;
    if let Some(execute_time) = invoke_context.execute_time.as_mut() {
        execute_time.stop();
        invoke_context.timings.execute_us += execute_time.as_us();
    }
    let check_aligned = invoke_context.get_check_aligned();
    let memory_mapping = invoke_context.memory_contexts.memory_mapping_mut()? as *mut MemoryMapping;

    let instruction = S::translate_instruction(instruction_addr, invoke_context)?;
    let transaction_context = &invoke_context.transaction_context;
    let instruction_context = transaction_context.get_current_instruction_context()?;
    let caller_program_id = instruction_context.get_program_key()?;
    let signers = translate_signers(
        caller_program_id,
        signers_seeds_addr,
        signers_seeds_len,
        invoke_context,
    )?;
    check_authorized_program(&instruction.program_id, &instruction.data, invoke_context)?;
    invoke_context.prepare_next_cpi_instruction(instruction, &signers)?;

    let mut accounts =
        S::translate_accounts(account_infos_addr, account_infos_len, invoke_context)?;
    let memory_mapping = unsafe { &mut *memory_mapping };

    // Before initiating CPI, synchronize caller changes into the account seen
    // by the callee.
    let transaction_context = &invoke_context.transaction_context;
    let instruction_context = transaction_context.get_current_instruction_context()?;
    for translated_account in accounts.iter_mut() {
        let callee_account = instruction_context
            .try_borrow_instruction_account(translated_account.index_in_caller)?;
        let update_caller =
            update_callee_account(&translated_account.caller_account, callee_account)?;
        translated_account.update_caller_account_region =
            translated_account.update_caller_account_info || update_caller;
    }

    // Process the callee instruction
    let mut compute_units_consumed = 0;
    invoke_context.process_instruction(&mut compute_units_consumed)?;

    // re-bind to please the borrow checker
    let transaction_context = &invoke_context.transaction_context;
    let instruction_context = transaction_context.get_current_instruction_context()?;

    // CPI exit.
    //
    // Synchronize the callee's account changes so the caller can see them.
    for translated_account in accounts.iter_mut() {
        let mut callee_account = instruction_context
            .try_borrow_instruction_account(translated_account.index_in_caller)?;
        if translated_account.update_caller_account_info {
            update_caller_account(
                invoke_context,
                memory_mapping,
                check_aligned,
                &mut translated_account.caller_account,
                &mut callee_account,
            )?;
        }
    }

    for translated_account in accounts.iter() {
        let mut callee_account = instruction_context
            .try_borrow_instruction_account(translated_account.index_in_caller)?;
        if translated_account.update_caller_account_region {
            update_caller_account_region(
                memory_mapping,
                check_aligned,
                &translated_account.caller_account,
                &mut callee_account,
            )?;
        }
    }

    invoke_context.execute_time = Some(Measure::start("execute"));
    Ok(SUCCESS)
}

/// Account data and metadata that has been translated from caller space.
pub struct TranslatedAccount<'a> {
    pub index_in_caller: IndexOfAccount,
    pub caller_account: CallerAccount<'a>,
    pub update_caller_account_region: bool,
    pub update_caller_account_info: bool,
}

fn translate_account_infos<'a, T, F>(
    account_infos_addr: u64,
    account_infos_len: u64,
    key_addr: F,
    memory_mapping: &'a MemoryMapping,
    invoke_context: &InvokeContext,
    check_aligned: bool,
) -> Result<(&'a [T], Vec<&'a Pubkey>), Error>
where
    F: Fn(&T) -> Result<u64, Error>,
{
    // In the same vein as the other check_account_info_pointer() checks, we don't lock
    // this pointer to a specific address but we don't want it to be inside accounts, or
    // callees might be able to write to the pointed memory.
    if account_infos_addr.saturating_add(account_infos_len.saturating_mul(size_of::<T>() as u64))
        >= ebpf::MM_INPUT_START
    {
        return Err(CpiError::InvalidPointer.into());
    }

    let account_infos = translate_slice::<T>(
        memory_mapping,
        account_infos_addr,
        account_infos_len,
        check_aligned,
    )?;
    check_account_infos(account_infos.len())?;

    let account_infos_bytes = account_infos.len().saturating_mul(ACCOUNT_INFO_BYTE_SIZE);
    consume_compute_meter(
        invoke_context,
        (account_infos_bytes as u64)
            .checked_div(invoke_context.get_execution_cost().cpi_bytes_per_unit)
            .unwrap_or(u64::MAX),
    )?;

    let account_info_keys = account_infos
        .iter()
        .map(|account_info| translate_type(memory_mapping, key_addr(account_info)?, check_aligned))
        .collect::<Result<_, _>>()?;
    Ok((account_infos, account_info_keys))
}

// Finish translating accounts and build TranslatedAccount from CallerAccount.
fn translate_accounts_common<'a, T, F>(
    account_info_keys: &[&Pubkey],
    account_infos: &[T],
    account_infos_addr: u64,
    invoke_context: &InvokeContext,
    memory_mapping: &MemoryMapping,
    check_aligned: bool,
    do_translate: F,
) -> Result<Vec<TranslatedAccount<'a>>, Error>
where
    F: Fn(
        &InvokeContext,
        &MemoryMapping,
        bool,
        u64,
        &T,
        &SerializedAccountMetadata,
    ) -> Result<CallerAccount<'a>, Error>,
{
    let transaction_context = &invoke_context.transaction_context;
    let next_instruction_context = transaction_context.get_next_instruction_context()?;
    let next_instruction_accounts = next_instruction_context.instruction_accounts();
    let instruction_context = transaction_context.get_current_instruction_context()?;
    let mut accounts = Vec::with_capacity(next_instruction_accounts.len());

    let accounts_metadata =
        &invoke_context.memory_contexts.memory_context_abi_v1()?.accounts_metadata;

    for (instruction_account_index, instruction_account) in
        next_instruction_accounts.iter().enumerate()
    {
        if next_instruction_context
            .is_instruction_account_duplicate(instruction_account_index as IndexOfAccount)?
            .is_some()
        {
            continue; // Skip duplicate account
        }

        let index_in_caller = instruction_context
            .get_index_of_account_in_instruction(instruction_account.index_in_transaction)?;
        let callee_account = instruction_context.try_borrow_instruction_account(index_in_caller)?;
        let account_key = invoke_context
            .transaction_context
            .get_key_of_account_at_index(instruction_account.index_in_transaction)?;

        #[allow(deprecated)]
        if callee_account.is_executable() {
            // Use the known account
            consume_compute_meter(
                invoke_context,
                (callee_account.get_data().len() as u64)
                    .checked_div(invoke_context.get_execution_cost().cpi_bytes_per_unit)
                    .unwrap_or(u64::MAX),
            )?;
        } else if let Some(caller_account_index) =
            account_info_keys.iter().position(|key| *key == account_key)
        {
            let serialized_metadata =
                accounts_metadata.get(index_in_caller as usize).ok_or_else(|| {
                    ic_msg!(
                        invoke_context,
                        "Internal error: index mismatch for account {}",
                        account_key
                    );
                    Box::new(InstructionError::MissingAccount) as Error
                })?;

            // build the CallerAccount corresponding to this account.
            if caller_account_index >= account_infos.len() {
                return Err(Box::new(CpiError::InvalidLength));
            }
            #[allow(clippy::indexing_slicing)]
            let caller_account =
                do_translate(
                    invoke_context,
                    memory_mapping,
                    check_aligned,
                    account_infos_addr.saturating_add(
                        caller_account_index.saturating_mul(mem::size_of::<T>()) as u64,
                    ),
                    &account_infos[caller_account_index],
                    serialized_metadata,
                )?;

            consume_compute_meter(
                invoke_context,
                (*caller_account.ref_to_len_in_vm)
                    .checked_div(invoke_context.get_execution_cost().cpi_bytes_per_unit)
                    .unwrap_or(u64::MAX),
            )?;

            accounts.push(TranslatedAccount {
                index_in_caller,
                caller_account,
                update_caller_account_region: true,
                update_caller_account_info: instruction_account.is_writable(),
            });
        } else {
            ic_msg!(
                invoke_context,
                "Instruction references an unknown account {}",
                account_key
            );
            return Err(Box::new(InstructionError::MissingAccount));
        }
    }

    Ok(accounts)
}

fn consume_compute_meter(invoke_context: &InvokeContext, amount: u64) -> Result<(), Error> {
    invoke_context.consume_checked(amount)?;
    Ok(())
}

// Update the given account before executing CPI.
//
// caller_account and callee_account describe the same account. At CPI entry
// caller_account might include changes the caller has made to the account
// before executing CPI.
//
// This method updates callee_account so the CPI callee can see the caller's
// changes.
//
// When true is returned, the caller account's mapped data region must be
// updated after CPI because the pointer may have changed.
fn update_callee_account(
    caller_account: &CallerAccount,
    mut callee_account: BorrowedInstructionAccount<'_, '_>,
) -> Result<bool, Error> {
    let mut must_update_caller = false;

    if callee_account.get_lamports() != *caller_account.lamports {
        callee_account.set_lamports(*caller_account.lamports)?;
    }

    let prev_len = callee_account.get_data().len();
    let post_len = *caller_account.ref_to_len_in_vm as usize;
    if prev_len != post_len {
        callee_account.set_data_length(post_len)?;
        // pointer to data may have changed, so caller must be updated
        must_update_caller = true;
    }

    // Change the owner at the end so that we are allowed to change the lamports and data before
    if callee_account.get_owner() != caller_account.owner {
        callee_account.set_owner(caller_account.owner.as_ref())?;
        // caller gave ownership and thus write access away, so caller must be updated
        must_update_caller = true;
    }

    Ok(must_update_caller)
}

fn update_caller_account_region(
    memory_mapping: &mut MemoryMapping,
    check_aligned: bool,
    caller_account: &CallerAccount,
    callee_account: &mut BorrowedInstructionAccount<'_, '_>,
) -> Result<(), Error> {
    let address_space_reserved_for_account =
        account_data_region_size(!check_aligned, caller_account.original_data_len);

    if address_space_reserved_for_account > 0 {
        // We can trust vm_data_addr to point to the correct region because we
        // enforce that in CallerAccount::from_(sol_)account_info.
        let (region_index, region) = memory_mapping
            .find_region(caller_account.vm_data_addr)
            .ok_or_else(|| Box::new(InstructionError::MissingAccount) as Error)?;
        // vm_data_addr must always point to the beginning of the region
        debug_assert_eq!(region.vm_addr_range().start, caller_account.vm_data_addr);
        let new_region =
            create_memory_region_of_account(callee_account, region.vm_addr_range().start)?;
        unsafe {
            memory_mapping.replace_region(region_index, new_region)?;
        }
    }

    Ok(())
}

// Update the given account after executing CPI.
//
// caller_account and callee_account describe to the same account. At CPI exit
// callee_account might include changes the callee has made to the account
// after executing.
//
// This method updates caller_account so the CPI caller can see the callee's
// changes.
//
// Safety: Pointer validation guarantees that all fields of [CallerAccount]
// used here point outside the address space reserved for accounts, regardless
// of an account's current size.
fn update_caller_account(
    invoke_context: &InvokeContext,
    memory_mapping: &MemoryMapping,
    check_aligned: bool,
    caller_account: &mut CallerAccount<'_>,
    callee_account: &mut BorrowedInstructionAccount<'_, '_>,
) -> Result<(), Error> {
    *caller_account.lamports = callee_account.get_lamports();
    *caller_account.owner = *callee_account.get_owner();

    let prev_len = *caller_account.ref_to_len_in_vm as usize;
    let post_len = callee_account.get_data().len();
    let address_space_reserved_for_account =
        account_data_region_size(!check_aligned, caller_account.original_data_len);

    if post_len > address_space_reserved_for_account {
        let max_increase =
            address_space_reserved_for_account.saturating_sub(caller_account.original_data_len);
        ic_msg!(
            invoke_context,
            "Account data size realloc limited to {max_increase} in inner instructions",
        );
        return Err(Box::new(InstructionError::InvalidRealloc));
    }

    if prev_len != post_len {
        // this is the len field in the AccountInfo::data slice
        *caller_account.ref_to_len_in_vm = post_len as u64;

        // this is the len field in the serialized parameters
        let serialized_len_ptr = translate_type_mut_for_cpi::<u64>(
            memory_mapping,
            caller_account.vm_data_addr.saturating_sub(size_of::<u64>() as u64),
            check_aligned,
        )?;
        *serialized_len_ptr = post_len as u64;
    }

    Ok(())
}

#[allow(clippy::indexing_slicing)]
#[allow(clippy::arithmetic_side_effects)]
#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            invoke_context::BpfAllocator, memory_context::MemoryContext,
            with_mock_invoke_context_with_feature_set,
        },
        assert_matches::assert_matches,
        solana_account::{
            Account, AccountBuilder, AccountMode, AccountSharedData, testkit::delegated_account,
        },
        solana_program_entrypoint::MAX_PERMITTED_DATA_INCREASE,
        solana_sbpf::{
            ebpf::MM_INPUT_START, memory_region::MemoryRegion, program::SBPFVersion, vm::Config,
        },
        solana_sdk_ids::{bpf_loader, system_program},
        solana_svm_feature_set::SVMFeatureSet,
        solana_transaction_context::{
            IndexOfAccount, instruction_accounts::InstructionAccount,
            transaction_accounts::KeyedAccountSharedData,
        },
        std::{mem, ptr, slice},
    };

    macro_rules! mock_invoke_context {
        ($invoke_context:ident,
         $transaction_context:ident,
         $instruction_data:expr,
         $transaction_accounts:expr,
         $program_account:expr,
         $instruction_accounts:expr) => {
            let instruction_data = $instruction_data;
            let instruction_accounts = $instruction_accounts
                .iter()
                .map(|index_in_transaction| {
                    InstructionAccount::new(
                        *index_in_transaction as IndexOfAccount,
                        false,
                        $transaction_accounts[*index_in_transaction as usize].2,
                    )
                })
                .collect::<Vec<_>>();
            let transaction_accounts = $transaction_accounts
                .into_iter()
                .map(|a| (a.0, a.1))
                .collect::<Vec<KeyedAccountSharedData>>();
            let feature_set = SVMFeatureSet::all_enabled();
            let feature_set = &feature_set;
            with_mock_invoke_context_with_feature_set!(
                $invoke_context,
                $transaction_context,
                feature_set,
                transaction_accounts
            );
            $invoke_context
                .transaction_context
                .configure_top_level_instruction_for_tests(
                    $program_account,
                    instruction_accounts,
                    instruction_data.to_vec(),
                )
                .unwrap();
            $invoke_context.push().unwrap();
        };
    }

    macro_rules! borrow_instruction_account {
        ($borrowed_account:ident, $invoke_context:expr, $index:expr) => {
            let instruction_context =
                $invoke_context.transaction_context.get_current_instruction_context().unwrap();
            let $borrowed_account =
                instruction_context.try_borrow_instruction_account($index).unwrap();
        };
    }

    struct MockCallerAccount {
        lamports: u64,
        owner: Pubkey,
        vm_addr: u64,
        data: Vec<u8>,
        len: u64,
        regions: Vec<MemoryRegion>,
    }

    impl MockCallerAccount {
        fn new(lamports: u64, owner: Pubkey, data: &[u8]) -> MockCallerAccount {
            let vm_addr = MM_INPUT_START;
            let mut region_addr = vm_addr;
            let region_len = mem::size_of::<u64>();
            let mut d = vec![0; region_len];
            let mut regions = vec![];

            unsafe { ptr::write_unaligned::<u64>(d.as_mut_ptr().cast(), data.len() as u64) };

            regions.push(MemoryRegion::new(&raw mut d[..], vm_addr));
            region_addr += region_len as u64;

            regions.push(MemoryRegion::new(&raw const data[..], region_addr));

            MockCallerAccount {
                lamports,
                owner,
                vm_addr,
                data: d,
                len: data.len() as u64,
                regions,
            }
        }

        fn caller_account(&mut self) -> CallerAccount<'_> {
            CallerAccount {
                lamports: &mut self.lamports,
                owner: &mut self.owner,
                original_data_len: self.len as usize,
                serialized_data: &mut [],
                vm_data_addr: self.vm_addr + mem::size_of::<u64>() as u64,
                ref_to_len_in_vm: &mut self.len,
            }
        }
    }

    struct MockInstruction {
        program_id: Pubkey,
        accounts: Vec<AccountMeta>,
        data: Vec<u8>,
    }

    impl MockInstruction {
        fn into_region(self, vm_addr: u64) -> (Vec<u8>, MemoryRegion) {
            let accounts_len = mem::size_of::<AccountMeta>() * self.accounts.len();

            let size = mem::size_of::<StableInstruction>() + accounts_len + self.data.len();

            let mut data = vec![0; size];

            let vm_addr = vm_addr as usize;
            let accounts_addr = vm_addr + mem::size_of::<StableInstruction>();
            let data_addr = accounts_addr + accounts_len;

            let ins = Instruction {
                program_id: self.program_id,
                accounts: unsafe {
                    Vec::from_raw_parts(
                        accounts_addr as *mut _,
                        self.accounts.len(),
                        self.accounts.len(),
                    )
                },
                data: unsafe {
                    Vec::from_raw_parts(data_addr as *mut _, self.data.len(), self.data.len())
                },
            };
            let ins = StableInstruction::from(ins);

            unsafe {
                ptr::write_unaligned(data.as_mut_ptr().cast(), ins);
                data[accounts_addr - vm_addr..][..accounts_len].copy_from_slice(
                    slice::from_raw_parts(self.accounts.as_ptr().cast(), accounts_len),
                );
                data[data_addr - vm_addr..].copy_from_slice(&self.data);
            }

            let region = MemoryRegion::new(&raw mut data[..], vm_addr as u64);
            (data, region)
        }
    }

    type TestTransactionAccount = (Pubkey, AccountSharedData, bool);

    fn transaction_with_owned_account(data: Vec<u8>) -> Vec<TestTransactionAccount> {
        let program_id = Pubkey::new_unique();
        let account = delegated_account(1, data, program_id).build();
        vec![
            (
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
                false,
            ),
            (Pubkey::new_unique(), account, true),
        ]
    }

    /// Uses the same writable instruction meta but removes owner and mode permission.
    fn transaction_with_foreign_account(data: Vec<u8>) -> Vec<TestTransactionAccount> {
        let mut accounts = transaction_with_owned_account(data);
        let (key, account, writable) = accounts.pop().unwrap();
        let account = AccountBuilder::from(account)
            .owner(Pubkey::new_unique())
            .mode(AccountMode::Missing)
            .build();
        accounts.push((key, account, writable));
        accounts
    }

    fn mock_signers(signers: &[&[u8]], vm_addr: u64) -> (Vec<u8>, MemoryRegion) {
        let vm_addr = vm_addr as usize;

        // calculate size
        let fat_ptr_size_of_slice = mem::size_of::<&[()]>(); // pointer size + length size
        let singers_length = signers.len();
        let sum_signers_data_length: usize = signers.iter().map(|s| s.len()).sum();

        // init data vec
        let total_size = fat_ptr_size_of_slice
            + singers_length * fat_ptr_size_of_slice
            + sum_signers_data_length;
        let mut data = vec![0; total_size];

        // data is composed by 3 parts
        // A.
        // [ singers address, singers length, ...,
        // B.                                      |
        //                                         signer1 address, signer1 length, signer2 address ...,
        //                                         ^ p1 --->
        // C.                                                                                           |
        //                                                                                              signer1 data, signer2 data, ... ]
        //                                                                                              ^ p2 --->

        // A.
        data[..fat_ptr_size_of_slice / 2]
            .clone_from_slice(&(fat_ptr_size_of_slice + vm_addr).to_le_bytes());
        data[fat_ptr_size_of_slice / 2..fat_ptr_size_of_slice]
            .clone_from_slice(&(singers_length).to_le_bytes());

        // B. + C.
        let (mut p1, mut p2) = (
            fat_ptr_size_of_slice,
            fat_ptr_size_of_slice + singers_length * fat_ptr_size_of_slice,
        );
        for signer in signers.iter() {
            let signer_length = signer.len();

            // B.
            data[p1..p1 + fat_ptr_size_of_slice / 2]
                .clone_from_slice(&(p2 + vm_addr).to_le_bytes());
            data[p1 + fat_ptr_size_of_slice / 2..p1 + fat_ptr_size_of_slice]
                .clone_from_slice(&(signer_length).to_le_bytes());
            p1 += fat_ptr_size_of_slice;

            // C.
            data[p2..p2 + signer_length].clone_from_slice(signer);
            p2 += signer_length;
        }

        let region = MemoryRegion::new(&raw mut data[..], vm_addr as u64);
        (data, region)
    }

    #[test]
    fn test_translate_instruction() {
        let transaction_accounts = transaction_with_owned_account(b"foo".to_vec());
        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let program_id = Pubkey::new_unique();
        let accounts = vec![
            AccountMeta {
                pubkey: Pubkey::new_unique(),
                is_signer: true,
                is_writable: false,
            };
            8
        ];
        let data = vec![0; 249];
        let vm_addr = MM_INPUT_START;
        let (_mem, region) = MockInstruction {
            program_id,
            accounts: accounts.clone(),
            data: data.clone(),
        }
        .into_region(vm_addr);

        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let memory_mapping =
            unsafe { MemoryMapping::new(vec![region], &config, SBPFVersion::V3) }.unwrap();
        invoke_context
            .memory_contexts
            .set_memory_context_abi_v1(MemoryContext::new(
                BpfAllocator::new(solana_program_entrypoint::HEAP_LENGTH as u64),
                Vec::new(),
                memory_mapping,
            ))
            .unwrap();

        let remaining = invoke_context.transaction_context.compute_meter.get_remaining();
        let ins = translate_instruction_rust(vm_addr, &invoke_context).unwrap();
        assert_eq!(ins.program_id, program_id);
        assert_eq!(ins.accounts, accounts);
        assert_eq!(ins.data, data);
        // Metas (272 bytes) and instruction data (249 bytes) are rounded separately.
        assert_eq!(
            invoke_context.transaction_context.compute_meter.get_remaining(),
            remaining - 1
        );
    }

    #[test]
    fn test_translate_signers() {
        let transaction_accounts = transaction_with_owned_account(b"foo".to_vec());
        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let program_id = Pubkey::new_unique();
        let (derived_key, bump_seed) = Pubkey::find_program_address(&[b"foo"], &program_id);

        let vm_addr = MM_INPUT_START;
        let (_mem, region) = mock_signers(&[b"foo", &[bump_seed]], vm_addr);

        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let memory_mapping =
            unsafe { MemoryMapping::new(vec![region], &config, SBPFVersion::V3) }.unwrap();
        invoke_context
            .memory_contexts
            .set_memory_context_abi_v1(MemoryContext::new(
                BpfAllocator::new(solana_program_entrypoint::HEAP_LENGTH as u64),
                Vec::new(),
                memory_mapping,
            ))
            .unwrap();

        let signers = translate_signers_rust(&program_id, vm_addr, 1, &invoke_context).unwrap();
        assert_eq!(signers[0], derived_key);
    }

    #[test]
    fn test_get_serialized_data() {
        let transaction_accounts = transaction_with_owned_account(b"foo".to_vec());
        let account = transaction_accounts[1].1.clone();
        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        assert_matches!(
            CallerAccount::get_serialized_data(
                true, // check_aligned
                account.data().len(),
                account.data().len().saturating_add(MAX_PERMITTED_DATA_INCREASE).saturating_add(1),
            ),
            Err(error) if error.downcast_ref::<InstructionError>().unwrap() == &InstructionError::InvalidRealloc
        );
    }

    #[test]
    fn test_update_caller_account_lamports_owner() {
        let transaction_accounts = transaction_with_owned_account(vec![]);
        let account = transaction_accounts[1].1.clone();
        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let mut mock_caller_account =
            MockCallerAccount::new(1234, *account.owner(), account.data());

        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let memory_mapping = unsafe {
            MemoryMapping::new(
                mock_caller_account.regions.split_off(0),
                &config,
                SBPFVersion::V3,
            )
        }
        .unwrap();

        let mut caller_account = mock_caller_account.caller_account();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();
        let mut callee_account = instruction_context.try_borrow_instruction_account(0).unwrap();
        callee_account.set_lamports(42).unwrap();
        callee_account.set_owner(Pubkey::new_unique().as_ref()).unwrap();

        update_caller_account(
            &invoke_context,
            &memory_mapping,
            true, // check_aligned
            &mut caller_account,
            &mut callee_account,
        )
        .unwrap();

        assert_eq!(*caller_account.lamports, 42);
        assert_eq!(caller_account.owner, callee_account.get_owner());
    }

    /// Proves CPI synchronization accepts unchanged locked accounts but rejects
    /// caller credits, and remapping revokes data writes after a mode transition.
    #[test]
    fn lifecycle_transition_revokes_caller_writes() {
        for mode in [AccountMode::Undelegating, AccountMode::Closed] {
            let mut transaction_accounts = transaction_with_owned_account(vec![0]);
            if mode == AccountMode::Closed {
                transaction_accounts[1].1 = AccountBuilder::from(transaction_accounts[1].1.clone())
                    .mode(AccountMode::Magic)
                    .build();
            }
            let account = transaction_accounts[1].1.clone();
            mock_invoke_context!(
                invoke_context,
                transaction_context,
                b"",
                transaction_accounts,
                0,
                &[1]
            );
            let mut mock =
                MockCallerAccount::new(account.lamports(), *account.owner(), account.data());
            let config = Config {
                aligned_memory_mapping: false,
                ..Config::default()
            };
            let mut mapping = unsafe {
                MemoryMapping::new(mem::take(&mut mock.regions), &config, SBPFVersion::V3)
            }
            .unwrap();
            let caller = mock.caller_account();
            let instruction =
                invoke_context.transaction_context.get_current_instruction_context().unwrap();

            {
                let mut raw =
                    invoke_context.transaction_context.accounts().try_borrow_mut(1).unwrap();
                let slot = raw.slot();
                raw.set_lifecycle(mode, slot).unwrap();
                assert!(
                    raw.can_writeback(),
                    "legal transition remains eligible for writeback"
                );
            }
            assert!(
                !update_callee_account(
                    &caller,
                    instruction.try_borrow_instruction_account(0).unwrap()
                )
                .unwrap()
            );
            *caller.lamports += 1;
            let error = update_callee_account(
                &caller,
                instruction.try_borrow_instruction_account(0).unwrap(),
            )
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<InstructionError>(),
                Some(&InstructionError::Immutable)
            );
            let mut borrowed = instruction.try_borrow_instruction_account(0).unwrap();
            assert_eq!(borrowed.get_lamports(), account.lamports());
            update_caller_account_region(&mut mapping, true, &caller, &mut borrowed).unwrap();
            assert!(mapping.store_first_attempt::<u8>(1, caller.vm_data_addr).is_err());
            assert_eq!(borrowed.get_data(), account.data());
        }
    }

    #[test]
    fn test_update_caller_account_data() {
        let transaction_accounts = transaction_with_owned_account(b"foobar".to_vec());
        let account = transaction_accounts[1].1.clone();
        let original_data_len = account.data().len();

        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let mut mock_caller_account =
            MockCallerAccount::new(account.lamports(), *account.owner(), account.data());

        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let memory_mapping = unsafe {
            MemoryMapping::new(
                mock_caller_account.regions.clone(),
                &config,
                SBPFVersion::V3,
            )
        }
        .unwrap();

        let len_ptr = mock_caller_account.data.as_ptr();
        let serialized_len = || unsafe { *len_ptr.cast::<u64>() as usize };
        let mut caller_account = mock_caller_account.caller_account();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();
        let mut callee_account = instruction_context.try_borrow_instruction_account(0).unwrap();

        for new_value in [b"foo".to_vec(), b"foobaz".to_vec(), b"foobazbad".to_vec()] {
            assert!(caller_account.serialized_data.is_empty());
            callee_account.set_data_from_slice(&new_value).unwrap();

            update_caller_account(
                &invoke_context,
                &memory_mapping,
                true, // check_aligned
                &mut caller_account,
                &mut callee_account,
            )
            .unwrap();

            let data_len = callee_account.get_data().len();
            assert_eq!(data_len, *caller_account.ref_to_len_in_vm as usize);
            assert_eq!(data_len, serialized_len());
            assert!(caller_account.serialized_data.is_empty());
        }

        callee_account
            .set_data_length(original_data_len + MAX_PERMITTED_DATA_INCREASE)
            .unwrap();
        update_caller_account(
            &invoke_context,
            &memory_mapping,
            true, // check_aligned
            &mut caller_account,
            &mut callee_account,
        )
        .unwrap();
        let data_len = callee_account.get_data().len();
        assert_eq!(data_len, serialized_len());

        callee_account
            .set_data_length(original_data_len + MAX_PERMITTED_DATA_INCREASE + 1)
            .unwrap();
        assert_matches!(
            update_caller_account(
                &invoke_context,
                &memory_mapping,
                true, // check_aligned
                &mut caller_account,
                &mut callee_account,
            ),
            Err(error) if error.downcast_ref::<InstructionError>().unwrap() == &InstructionError::InvalidRealloc
        );

        // close the account
        callee_account.set_data_length(0).unwrap();
        callee_account.set_owner(system_program::id().as_ref()).unwrap();
        update_caller_account(
            &invoke_context,
            &memory_mapping,
            true, // check_aligned
            &mut caller_account,
            &mut callee_account,
        )
        .unwrap();
        let data_len = callee_account.get_data().len();
        assert_eq!(data_len, 0);
    }

    #[test]
    fn test_update_callee_account_lamports_owner() {
        let transaction_accounts = transaction_with_owned_account(vec![]);
        let account = transaction_accounts[1].1.clone();

        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let mut mock_caller_account =
            MockCallerAccount::new(1234, *account.owner(), account.data());
        let caller_account = mock_caller_account.caller_account();

        borrow_instruction_account!(callee_account, invoke_context, 0);

        *caller_account.lamports = 42;
        *caller_account.owner = Pubkey::new_unique();

        update_callee_account(&caller_account, callee_account).unwrap();

        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_eq!(callee_account.get_lamports(), 42);
        assert_eq!(caller_account.owner, callee_account.get_owner());
    }

    #[test]
    fn test_update_callee_account_data_writable() {
        let transaction_accounts = transaction_with_owned_account(b"foobar".to_vec());
        let account = transaction_accounts[1].1.clone();

        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let mut mock_caller_account =
            MockCallerAccount::new(1234, *account.owner(), account.data());
        let mut caller_account = mock_caller_account.caller_account();
        borrow_instruction_account!(callee_account, invoke_context, 0);

        assert!(caller_account.serialized_data.is_empty());
        assert!(!update_callee_account(&caller_account, callee_account).unwrap());

        // growing resize
        *caller_account.ref_to_len_in_vm = b"foobarbaz".len() as u64;
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert!(update_callee_account(&caller_account, callee_account).unwrap(),);
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_eq!(callee_account.get_data().len(), b"foobarbaz".len());
        drop(callee_account);

        // truncating resize
        *caller_account.ref_to_len_in_vm = b"baz".len() as u64;
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert!(update_callee_account(&caller_account, callee_account).unwrap(),);
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_eq!(callee_account.get_data().len(), b"baz".len());
        drop(callee_account);

        // close the account
        *caller_account.ref_to_len_in_vm = 0;
        let mut owner = system_program::id();
        caller_account.owner = &mut owner;
        borrow_instruction_account!(callee_account, invoke_context, 0);
        update_callee_account(&caller_account, callee_account).unwrap();
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_eq!(callee_account.get_data(), b"");
    }

    #[test]
    fn test_update_callee_account_data_readonly() {
        let transaction_accounts = transaction_with_foreign_account(b"foobar".to_vec());
        let account = transaction_accounts[1].1.clone();

        mock_invoke_context!(
            invoke_context,
            transaction_context,
            b"instruction data",
            transaction_accounts,
            0,
            &[1]
        );

        let mut mock_caller_account =
            MockCallerAccount::new(account.lamports(), *account.owner(), account.data());
        let caller_account = mock_caller_account.caller_account();

        // growing resize
        *caller_account.ref_to_len_in_vm = b"foobarbaz".len() as u64;
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_matches!(
            update_callee_account(&caller_account, callee_account),
            Err(error) if error.downcast_ref::<InstructionError>().unwrap() == &InstructionError::AccountDataSizeChanged
        );

        // truncating resize
        *caller_account.ref_to_len_in_vm = b"baz".len() as u64;
        borrow_instruction_account!(callee_account, invoke_context, 0);
        assert_matches!(
            update_callee_account(&caller_account, callee_account),
            Err(error) if error.downcast_ref::<InstructionError>().unwrap() == &InstructionError::AccountDataSizeChanged
        );
    }
}
