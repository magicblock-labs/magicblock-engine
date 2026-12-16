#![allow(clippy::arithmetic_side_effects)]

use {
    crate::invoke_context::SerializedAccountMetadata,
    solana_instruction_error::InstructionError,
    solana_program_entrypoint::{BPF_ALIGN_OF_U128, MAX_PERMITTED_DATA_INCREASE, NON_DUP_MARKER},
    solana_pubkey::Pubkey,
    solana_sbpf::{
        aligned_memory::{AlignedMemory, Pod},
        ebpf::{HOST_ALIGN, MM_INPUT_START},
        memory_region::MemoryRegion,
    },
    solana_sdk_ids::bpf_loader_deprecated,
    solana_system_interface::MAX_PERMITTED_DATA_LENGTH,
    solana_transaction_context::{
        IndexOfAccount, MAX_ACCOUNTS_PER_INSTRUCTION, instruction::InstructionContext,
        instruction_accounts::BorrowedInstructionAccount,
    },
    std::mem::{self, size_of},
};

/// Creates a memory region that directly maps account data for serialization and CPI return.
pub fn create_memory_region_of_account(
    account: &mut BorrowedInstructionAccount<'_, '_>,
    vaddr: u64,
) -> Result<MemoryRegion, InstructionError> {
    let can_data_be_changed = account.can_data_be_changed().is_ok();
    let mut memory_region = if can_data_be_changed && !account.is_shared() {
        MemoryRegion::new(&raw mut account.get_data_mut()?[..], vaddr)
    } else {
        MemoryRegion::new(&raw const account.get_data()[..], vaddr)
    };
    if can_data_be_changed {
        memory_region.access_violation_handler_payload = Some(account.get_index_in_transaction());
    }
    Ok(memory_region)
}

/// Returns the VM address space reserved for an account's data.
pub(crate) fn account_data_region_size(is_loader_deprecated: bool, data_len: usize) -> usize {
    if is_loader_deprecated {
        data_len
    } else {
        data_len.saturating_add(MAX_PERMITTED_DATA_INCREASE)
    }
}

enum SerializeAccount<'a, 'ix_data> {
    Account(BorrowedInstructionAccount<'a, 'ix_data>),
    Duplicate(IndexOfAccount),
}

struct Serializer {
    buffer: AlignedMemory<HOST_ALIGN>,
    regions: Vec<MemoryRegion>,
    vaddr: u64,
    region_start: usize,
    is_loader_deprecated: bool,
}

impl Serializer {
    fn new(size: usize, start_addr: u64, is_loader_deprecated: bool) -> Serializer {
        Serializer {
            buffer: AlignedMemory::with_capacity(size),
            regions: Vec::new(),
            region_start: 0,
            vaddr: start_addr,
            is_loader_deprecated,
        }
    }

    fn fill_write(&mut self, num: usize, value: u8) -> std::io::Result<()> {
        self.buffer.fill_write(num, value)
    }

    fn cursor(&self) -> u64 {
        self.vaddr + (self.buffer.len() - self.region_start) as u64
    }

    fn write<T: Pod>(&mut self, value: T) -> u64 {
        self.debug_assert_alignment::<T>();
        let vaddr = self.cursor();
        // Safety:
        // in serialize_parameters_(aligned|unaligned) first we compute the
        // required size then we write into the newly allocated buffer. There's
        // no need to check bounds at every write.
        //
        // AlignedMemory::write_unchecked _does_ debug_assert!() that the capacity
        // is enough, so in the unlikely case we introduce a bug in the size
        // computation, tests will abort.
        unsafe {
            self.buffer.write_unchecked(value);
        }

        vaddr
    }

    fn write_all(&mut self, value: &[u8]) -> u64 {
        let vaddr = self.cursor();
        // Safety:
        // see write() - the buffer is guaranteed to be large enough
        unsafe {
            self.buffer.write_all_unchecked(value);
        }

        vaddr
    }

    fn write_account(
        &mut self,
        account: &mut BorrowedInstructionAccount<'_, '_>,
    ) -> Result<u64, InstructionError> {
        self.push_region();
        let vm_data_addr = self.vaddr;
        let address_space_reserved_for_account =
            account_data_region_size(self.is_loader_deprecated, account.get_data().len());
        if address_space_reserved_for_account > 0 {
            let new_region = create_memory_region_of_account(account, self.vaddr)?;
            self.vaddr += address_space_reserved_for_account as u64;
            self.regions.push(new_region);
        }
        if !self.is_loader_deprecated {
            let align_offset =
                (account.get_data().len() as *const u8).align_offset(BPF_ALIGN_OF_U128);
            // The deserialization code is going to align the vm_addr to
            // BPF_ALIGN_OF_U128. Always add one BPF_ALIGN_OF_U128 worth of
            // padding and shift the start of the next region, so that once
            // vm_addr is aligned, the corresponding host_addr is aligned too.
            self.fill_write(BPF_ALIGN_OF_U128, 0)
                .map_err(|_| InstructionError::InvalidArgument)?;
            self.region_start += BPF_ALIGN_OF_U128.saturating_sub(align_offset);
        }
        Ok(vm_data_addr)
    }

    fn push_region(&mut self) {
        let range = self.region_start..self.buffer.len();
        self.regions.push(MemoryRegion::new(
            &raw mut self.buffer.as_slice_mut().get_mut(range.clone()).unwrap()[..],
            self.vaddr,
        ));
        self.region_start = range.end;
        self.vaddr += range.len() as u64;
    }

    fn finish(mut self) -> (AlignedMemory<HOST_ALIGN>, Vec<MemoryRegion>) {
        self.push_region();
        debug_assert_eq!(self.region_start, self.buffer.len());
        (self.buffer, self.regions)
    }

    fn debug_assert_alignment<T>(&self) {
        debug_assert!(
            self.is_loader_deprecated
                || self.buffer.as_slice().as_ptr_range().end.align_offset(mem::align_of::<T>())
                    == 0
        );
    }
}

/// Backing storage, guest memory regions, and entrypoint metadata for a program invocation.
pub struct SerializationResult {
    pub parameter_bytes: AlignedMemory<HOST_ALIGN>,
    pub regions: Vec<MemoryRegion>,
    pub accounts_metadata: Vec<SerializedAccountMetadata>,
    pub instruction_data_addr: u64,
    /// Guest address of the ABIv1 account-pointer table; absent for ABIv0.
    pub account_pointers_addr: Option<u64>,
}

pub fn serialize_parameters(
    instruction_context: &InstructionContext,
) -> Result<SerializationResult, InstructionError> {
    let num_ix_accounts = instruction_context.get_number_of_instruction_accounts();
    if num_ix_accounts > MAX_ACCOUNTS_PER_INSTRUCTION as IndexOfAccount {
        return Err(InstructionError::MaxAccountsExceeded);
    }

    let program_id = *instruction_context.get_program_key()?;
    let is_loader_deprecated =
        instruction_context.get_program_owner()? == bpf_loader_deprecated::id();

    // Size and write the parameters from the same set of account borrows.
    let accounts = (0..num_ix_accounts)
        .map(|instruction_account_index| {
            if let Some(index) = instruction_context
                .is_instruction_account_duplicate(instruction_account_index)
                .unwrap()
            {
                SerializeAccount::Duplicate(index)
            } else {
                let account = instruction_context
                    .try_borrow_instruction_account(instruction_account_index)
                    .unwrap();
                SerializeAccount::Account(account)
            }
        })
        .collect::<Vec<_>>();

    if is_loader_deprecated {
        // Used by loader-v1 (bpf_loader_deprecated)
        serialize_parameters_for_abiv0(
            accounts,
            instruction_context.get_instruction_data(),
            &program_id,
        )
    } else {
        // Used by loader-v2 (bpf_loader) and loader-v3 (bpf_loader_upgradeable)
        serialize_parameters_for_abiv1(
            accounts,
            instruction_context.get_instruction_data(),
            &program_id,
        )
    }
}

pub fn deserialize_parameters(
    instruction_context: &InstructionContext,
    buffer: &[u8],
    accounts_metadata: &[SerializedAccountMetadata],
) -> Result<(), InstructionError> {
    let is_loader_deprecated =
        instruction_context.get_program_owner()? == bpf_loader_deprecated::id();
    let account_lengths = accounts_metadata.iter().map(|a| a.original_data_len);
    if is_loader_deprecated {
        // Used by loader-v1 (bpf_loader_deprecated)
        deserialize_parameters_for_abiv0(instruction_context, buffer, account_lengths)
    } else {
        // Used by loader-v2 (bpf_loader) and loader-v3 (bpf_loader_upgradeable)
        deserialize_parameters_for_abiv1(instruction_context, buffer, account_lengths)
    }
}

fn serialize_parameters_for_abiv0(
    accounts: Vec<SerializeAccount>,
    instruction_data: &[u8],
    program_id: &Pubkey,
) -> Result<SerializationResult, InstructionError> {
    // Calculate size in order to alloc once
    let mut size = size_of::<u64>();
    for account in &accounts {
        size += 1; // dup
        match account {
            SerializeAccount::Duplicate(_) => {}
            SerializeAccount::Account(_) => {
                size += size_of::<u8>() // is_signer
                + size_of::<u8>() // is_writable
                + size_of::<Pubkey>() // key
                + size_of::<u64>()  // lamports
                + size_of::<u64>()  // data len
                + size_of::<Pubkey>() // owner
                + size_of::<u8>() // executable
                + size_of::<u64>(); // rent_epoch
            }
        }
    }
    size += size_of::<u64>() // instruction data len
         + instruction_data.len() // instruction data
         + size_of::<Pubkey>(); // program id

    let mut s = Serializer::new(size, MM_INPUT_START, true);

    let mut accounts_metadata: Vec<SerializedAccountMetadata> = Vec::with_capacity(accounts.len());
    s.write::<u64>((accounts.len() as u64).to_le());
    for account in accounts {
        match account {
            SerializeAccount::Duplicate(position) => {
                accounts_metadata.push(accounts_metadata.get(position as usize).unwrap().clone());
                s.write(position as u8);
            }
            SerializeAccount::Account(mut account) => {
                let vm_addr = s.write::<u8>(NON_DUP_MARKER);
                s.write::<u8>(account.is_signer() as u8);
                s.write::<u8>(account.is_writable() as u8);
                let vm_key_addr = s.write_all(account.get_key().as_ref());
                let vm_lamports_addr = s.write::<u64>(account.get_lamports().to_le());
                s.write::<u64>((account.get_data().len() as u64).to_le());
                let vm_data_addr = s.write_account(&mut account)?;
                let vm_owner_addr = s.write_all(account.get_owner().as_ref());
                #[allow(deprecated)]
                s.write::<u8>(account.is_executable() as u8);
                let rent_epoch = u64::MAX;
                s.write::<u64>(rent_epoch.to_le());
                accounts_metadata.push(SerializedAccountMetadata {
                    vm_addr,
                    original_data_len: account.get_data().len(),
                    vm_key_addr,
                    vm_lamports_addr,
                    vm_owner_addr,
                    vm_data_addr,
                });
            }
        };
    }
    s.write::<u64>((instruction_data.len() as u64).to_le());
    let instruction_data_addr = s.write_all(instruction_data);
    s.write_all(program_id.as_ref());

    let (parameter_bytes, regions) = s.finish();
    Ok(SerializationResult {
        parameter_bytes,
        regions,
        accounts_metadata,
        instruction_data_addr,
        account_pointers_addr: None,
    })
}

fn deserialize_parameters_for_abiv0<I: IntoIterator<Item = usize>>(
    instruction_context: &InstructionContext,
    buffer: &[u8],
    account_lengths: I,
) -> Result<(), InstructionError> {
    let mut start = size_of::<u64>(); // number of accounts
    for (instruction_account_index, pre_len) in
        (0..instruction_context.get_number_of_instruction_accounts()).zip(account_lengths)
    {
        let duplicate =
            instruction_context.is_instruction_account_duplicate(instruction_account_index)?;
        start += 1; // is_dup
        if duplicate.is_none() {
            let mut borrowed_account =
                instruction_context.try_borrow_instruction_account(instruction_account_index)?;
            start += size_of::<u8>(); // is_signer
            start += size_of::<u8>(); // is_writable
            start += size_of::<Pubkey>(); // key
            let lamports = buffer
                .get(start..start.saturating_add(8))
                .map(<[u8; 8]>::try_from)
                .and_then(Result::ok)
                .map(u64::from_le_bytes)
                .ok_or(InstructionError::InvalidArgument)?;
            if borrowed_account.get_lamports() != lamports {
                borrowed_account.set_lamports(lamports)?;
            }
            start += size_of::<u64>() // lamports
                + size_of::<u64>(); // data length
            if borrowed_account.get_data().len() != pre_len {
                borrowed_account.set_data_length(pre_len)?;
            }
            start += size_of::<Pubkey>() // owner
                + size_of::<u8>() // executable
                + size_of::<u64>(); // rent_epoch
        }
    }
    Ok(())
}

fn serialize_parameters_for_abiv1(
    accounts: Vec<SerializeAccount>,
    instruction_data: &[u8],
    program_id: &Pubkey,
) -> Result<SerializationResult, InstructionError> {
    let mut accounts_metadata = Vec::with_capacity(accounts.len());
    // Calculate size in order to alloc once
    let mut size = size_of::<u64>();
    for account in &accounts {
        size += 1; // dup
        match account {
            SerializeAccount::Duplicate(_) => size += 7, // padding to 64-bit aligned
            SerializeAccount::Account(_) => {
                size += size_of::<u8>() // is_signer
                + size_of::<u8>() // is_writable
                + size_of::<u8>() // executable
                + size_of::<u32>() // original_data_len
                + size_of::<Pubkey>()  // key
                + size_of::<Pubkey>() // owner
                + size_of::<u64>()  // lamports
                + size_of::<u64>()  // data len
                + size_of::<u64>(); // rent epoch
                size += BPF_ALIGN_OF_U128;
            }
        }
    }
    size += size_of::<u64>() // data len
    + instruction_data.len()
    + size_of::<Pubkey>(); // program id;

    let account_pointers_padding = (size as *const u8).align_offset(BPF_ALIGN_OF_U128);
    size += account_pointers_padding + accounts.len() * size_of::<u64>();

    let mut s = Serializer::new(size, MM_INPUT_START, false);

    // Serialize into the buffer
    s.write::<u64>((accounts.len() as u64).to_le());
    for account in accounts {
        match account {
            SerializeAccount::Account(mut borrowed_account) => {
                let vm_addr = s.write::<u8>(NON_DUP_MARKER);
                s.write::<u8>(borrowed_account.is_signer() as u8);
                s.write::<u8>(borrowed_account.is_writable() as u8);
                #[allow(deprecated)]
                s.write::<u8>(borrowed_account.is_executable() as u8);
                s.write_all(&[0u8, 0, 0, 0]);
                let vm_key_addr = s.write_all(borrowed_account.get_key().as_ref());
                let vm_owner_addr = s.write_all(borrowed_account.get_owner().as_ref());
                let vm_lamports_addr = s.write::<u64>(borrowed_account.get_lamports().to_le());
                s.write::<u64>((borrowed_account.get_data().len() as u64).to_le());
                let vm_data_addr = s.write_account(&mut borrowed_account)?;
                let rent_epoch = u64::MAX;
                s.write::<u64>(rent_epoch.to_le());
                accounts_metadata.push(SerializedAccountMetadata {
                    vm_addr,
                    original_data_len: borrowed_account.get_data().len(),
                    vm_key_addr,
                    vm_owner_addr,
                    vm_lamports_addr,
                    vm_data_addr,
                });
            }
            SerializeAccount::Duplicate(position) => {
                accounts_metadata.push(accounts_metadata.get(position as usize).unwrap().clone());
                s.write::<u8>(position as u8);
                s.write_all(&[0u8, 0, 0, 0, 0, 0, 0]);
            }
        };
    }
    s.write::<u64>((instruction_data.len() as u64).to_le());
    let instruction_data_addr = s.write_all(instruction_data);
    s.write_all(program_id.as_ref());

    // SIMD-0449: append the aligned table without moving any existing input fields.
    s.fill_write(account_pointers_padding, 0)
        .map_err(|_| InstructionError::InvalidArgument)?;
    let account_pointers_addr = s.cursor();
    debug_assert_eq!(account_pointers_addr % BPF_ALIGN_OF_U128 as u64, 0);
    for entry in &accounts_metadata {
        s.write::<u64>(entry.vm_addr.to_le());
    }

    let (parameter_bytes, regions) = s.finish();
    Ok(SerializationResult {
        parameter_bytes,
        regions,
        accounts_metadata,
        instruction_data_addr,
        account_pointers_addr: Some(account_pointers_addr),
    })
}

fn deserialize_parameters_for_abiv1<I: IntoIterator<Item = usize>>(
    instruction_context: &InstructionContext,
    buffer: &[u8],
    account_lengths: I,
) -> Result<(), InstructionError> {
    let mut start = size_of::<u64>(); // number of accounts
    for (instruction_account_index, pre_len) in
        (0..instruction_context.get_number_of_instruction_accounts()).zip(account_lengths)
    {
        let duplicate =
            instruction_context.is_instruction_account_duplicate(instruction_account_index)?;
        start += size_of::<u8>(); // position
        if duplicate.is_some() {
            start += 7; // padding to 64-bit aligned
        } else {
            let mut borrowed_account =
                instruction_context.try_borrow_instruction_account(instruction_account_index)?;
            start += size_of::<u8>() // is_signer
                + size_of::<u8>() // is_writable
                + size_of::<u8>() // executable
                + size_of::<u32>() // original_data_len
                + size_of::<Pubkey>(); // key
            let owner = buffer
                .get(start..start + size_of::<Pubkey>())
                .ok_or(InstructionError::InvalidArgument)?;
            start += size_of::<Pubkey>(); // owner
            let lamports = buffer
                .get(start..start.saturating_add(8))
                .map(<[u8; 8]>::try_from)
                .and_then(Result::ok)
                .map(u64::from_le_bytes)
                .ok_or(InstructionError::InvalidArgument)?;
            if borrowed_account.get_lamports() != lamports {
                borrowed_account.set_lamports(lamports)?;
            }
            start += size_of::<u64>(); // lamports
            let post_len = buffer
                .get(start..start.saturating_add(8))
                .map(<[u8; 8]>::try_from)
                .and_then(Result::ok)
                .map(u64::from_le_bytes)
                .ok_or(InstructionError::InvalidArgument)? as usize;
            start += size_of::<u64>(); // data length
            if post_len.saturating_sub(pre_len) > MAX_PERMITTED_DATA_INCREASE
                || post_len > MAX_PERMITTED_DATA_LENGTH as usize
            {
                return Err(InstructionError::InvalidRealloc);
            }
            if borrowed_account.get_data().len() != post_len {
                borrowed_account.set_data_length(post_len)?;
            }
            // See Serializer::write_account() as to why we have this padding.
            start += BPF_ALIGN_OF_U128;
            start += size_of::<u64>(); // rent_epoch
            if borrowed_account.get_owner().to_bytes() != owner {
                // Change the owner at the end so that we are allowed to change the lamports and data before
                borrowed_account.set_owner(owner)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::indexing_slicing)]
mod tests {
    use {
        super::*,
        crate::with_mock_invoke_context,
        solana_account::{
            Account, AccountBuilder, AccountMode, AccountSharedData, CoWAccount, ReadableAccount,
            testkit::{
                active_borrowed_data, borrowed_shared_data, delegated_account,
                serialize_account_buffer,
            },
        },
        solana_account_info::AccountInfo,
        solana_program_entrypoint::deserialize,
        solana_rent::Rent,
        solana_sbpf::{
            error::EbpfError,
            memory_region::{AccessType, MemoryMapping},
            program::SBPFVersion,
            vm::Config,
        },
        solana_sdk_ids::bpf_loader,
        solana_system_interface::MAX_PERMITTED_ACCOUNTS_DATA_ALLOCATIONS_PER_TRANSACTION,
        solana_transaction_context::{
            MAX_ACCOUNTS_PER_TRANSACTION, instruction_accounts::InstructionAccount,
            transaction::TransactionContext,
        },
        std::{
            borrow::Cow,
            cell::RefCell,
            mem::transmute,
            rc::Rc,
            slice::{from_raw_parts, from_raw_parts_mut},
        },
        test_case::test_case,
    };

    fn write_vm(mapping: &mut MemoryMapping, address: u64, bytes: &[u8]) -> Result<(), EbpfError> {
        let mapped = Result::from(mapping.map_with_access_violation_handler(
            AccessType::Store,
            address,
            bytes.len() as u64,
        ))?;
        // SAFETY: The mapping checked writability and returned exactly the requested range.
        unsafe { (&mut *mapped.ptr_mut()).copy_from_slice(bytes) };
        Ok(())
    }

    fn deduplicated_instruction_accounts(
        transaction_indexes: &[IndexOfAccount],
        is_writable: fn(usize) -> bool,
    ) -> Vec<InstructionAccount> {
        transaction_indexes
            .iter()
            .enumerate()
            .map(|(index_in_instruction, index_in_transaction)| {
                InstructionAccount::new(
                    *index_in_transaction,
                    false,
                    is_writable(index_in_instruction),
                )
            })
            .collect()
    }

    #[test]
    fn test_serialize_parameters_with_many_accounts() {
        struct TestCase {
            num_ix_accounts: usize,
            append_dup_account: bool,
            expected_err: Option<InstructionError>,
            name: &'static str,
        }

        for TestCase {
            num_ix_accounts,
            append_dup_account,
            expected_err,
            name,
        } in [
            TestCase {
                name: "serialize no accounts",
                num_ix_accounts: 0,
                append_dup_account: false,
                expected_err: None,
            },
            TestCase {
                name: "serialize max accounts with cap",
                num_ix_accounts: MAX_ACCOUNTS_PER_INSTRUCTION,
                append_dup_account: false,
                expected_err: None,
            },
            TestCase {
                name: "serialize too many accounts with cap",
                num_ix_accounts: MAX_ACCOUNTS_PER_INSTRUCTION + 1,
                append_dup_account: false,
                expected_err: Some(InstructionError::MaxAccountsExceeded),
            },
            TestCase {
                name: "serialize too many accounts and append dup with cap",
                num_ix_accounts: MAX_ACCOUNTS_PER_INSTRUCTION,
                append_dup_account: true,
                expected_err: Some(InstructionError::MaxAccountsExceeded),
            },
        ] {
            let program_id = solana_pubkey::new_rand();
            let mut transaction_accounts = vec![(
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            )];
            for _ in 0..num_ix_accounts {
                transaction_accounts.push((
                    Pubkey::new_unique(),
                    AccountSharedData::from(Account {
                        lamports: 0,
                        data: vec![],
                        owner: program_id,
                        executable: false,
                        rent_epoch: 0,
                    }),
                ));
            }

            let transaction_accounts_indexes: Vec<IndexOfAccount> =
                (0..num_ix_accounts as u16).collect();
            let mut instruction_accounts =
                deduplicated_instruction_accounts(&transaction_accounts_indexes, |_| false);
            if append_dup_account {
                instruction_accounts.push(instruction_accounts.last().cloned().unwrap());
            }
            let instruction_data = vec![];

            with_mock_invoke_context!(invoke_context, transaction_context, transaction_accounts);
            if instruction_accounts.len() > MAX_ACCOUNTS_PER_INSTRUCTION {
                // Special case implementation of configure_next_instruction_for_tests()
                // which avoids the overflow when constructing the dedup_map
                // by simply not filling it.
                let dedup_map = vec![u16::MAX; MAX_ACCOUNTS_PER_TRANSACTION];
                invoke_context
                    .transaction_context
                    .configure_instruction_at_index(
                        0,
                        0,
                        instruction_accounts,
                        dedup_map,
                        Cow::Owned(instruction_data.clone()),
                        Some(0),
                    )
                    .unwrap();
            } else {
                invoke_context
                    .transaction_context
                    .configure_top_level_instruction_for_tests(
                        0,
                        instruction_accounts,
                        instruction_data.clone(),
                    )
                    .unwrap();
            }
            invoke_context.push().unwrap();
            let instruction_context =
                invoke_context.transaction_context.get_current_instruction_context().unwrap();

            let serialization_result = serialize_parameters(&instruction_context);
            assert_eq!(
                serialization_result.as_ref().err(),
                expected_err.as_ref(),
                "{name} test case failed",
            );
            if expected_err.is_some() {
                continue;
            }

            let serialized = serialization_result.unwrap();
            let mut serialized_regions = concat_regions(&serialized.regions);
            assert_account_pointer_table(&serialized, serialized_regions.as_slice(), 0);
            let (de_program_id, de_accounts, de_instruction_data) = unsafe {
                deserialize(serialized_regions.as_slice_mut().first_mut().unwrap() as *mut u8)
            };
            assert_eq!(de_program_id, &program_id);
            assert_eq!(de_instruction_data, &instruction_data);
            assert_eq!(de_accounts.len(), num_ix_accounts);
            for account_info in de_accounts {
                let index_in_transaction = invoke_context
                    .transaction_context
                    .find_index_of_account(account_info.key)
                    .unwrap();
                let account = invoke_context
                    .transaction_context
                    .accounts()
                    .try_borrow(index_in_transaction)
                    .unwrap();
                assert_eq!(account.lamports(), account_info.lamports());
                assert_eq!(account.data(), &account_info.data.borrow()[..]);
                assert_eq!(account.owner(), account_info.owner);
                assert_eq!(account.executable(), account_info.executable);
                #[allow(deprecated)]
                {
                    // Using the sdk entrypoint, the rent-epoch is skipped
                    assert_eq!(0, account_info._unused);
                }
            }
        }
    }

    #[test]
    fn test_serialize_parameters() {
        let program_id = solana_pubkey::new_rand();
        let transaction_accounts = vec![
            (
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 1,
                    data: vec![1u8, 2, 3, 4, 5],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 2,
                    data: vec![11u8, 12, 13, 14, 15, 16, 17, 18, 19],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 200,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 3,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 3100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 4,
                    data: vec![1u8, 2, 3, 4, 5],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 5,
                    data: vec![11u8, 12, 13, 14, 15, 16, 17, 18, 19],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 200,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 6,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 3100,
                }),
            ),
            (
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader_deprecated::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
        ];
        let instruction_accounts =
            deduplicated_instruction_accounts(&[1, 1, 2, 3, 4, 4, 5, 6], |index| index >= 4);
        let instruction_data = vec![1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
        let original_accounts = transaction_accounts.clone();
        with_mock_invoke_context!(invoke_context, transaction_context, transaction_accounts);
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(
                0,
                instruction_accounts.clone(),
                instruction_data.clone(),
            )
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        // check serialize_parameters_for_abiv1
        let serialized = serialize_parameters(&instruction_context).unwrap();
        let mut serialized_regions = concat_regions(&serialized.regions);
        assert_account_pointer_table(
            &serialized,
            serialized_regions.as_slice(),
            instruction_data.len(),
        );
        for (first, duplicate) in [(0, 1), (4, 5)] {
            assert_eq!(
                serialized.accounts_metadata[first].vm_addr,
                serialized.accounts_metadata[duplicate].vm_addr,
            );
        }
        let (de_program_id, de_accounts, de_instruction_data) = unsafe {
            deserialize(serialized_regions.as_slice_mut().first_mut().unwrap() as *mut u8)
        };

        assert_eq!(&program_id, de_program_id);
        assert_eq!(instruction_data, de_instruction_data);
        assert_eq!(serialized.accounts_metadata.len(), de_accounts.len());
        assert_eq!(
            (de_instruction_data.first().unwrap() as *const u8).align_offset(BPF_ALIGN_OF_U128),
            0
        );
        for account_info in de_accounts {
            let index_in_transaction = invoke_context
                .transaction_context
                .find_index_of_account(account_info.key)
                .unwrap();
            let account = invoke_context
                .transaction_context
                .accounts()
                .try_borrow(index_in_transaction)
                .unwrap();
            assert_eq!(account.lamports(), account_info.lamports());
            assert_eq!(account.data(), &account_info.data.borrow()[..]);
            assert_eq!(account.owner(), account_info.owner);
            assert_eq!(account.executable(), account_info.executable);
            #[allow(deprecated)]
            {
                // Using the sdk entrypoint, the rent-epoch is skipped
                assert_eq!(0, account_info._unused);
            }

            assert_eq!(
                (*account_info.lamports.borrow() as *const u64).align_offset(BPF_ALIGN_OF_U128),
                0
            );
            assert_eq!(
                account_info.data.borrow().as_ptr().align_offset(BPF_ALIGN_OF_U128),
                0
            );
        }

        deserialize_parameters(
            &instruction_context,
            serialized.parameter_bytes.as_slice(),
            &serialized.accounts_metadata,
        )
        .unwrap();
        for (index_in_transaction, (_key, original_account)) in original_accounts.iter().enumerate()
        {
            let account = invoke_context
                .transaction_context
                .accounts()
                .try_borrow(index_in_transaction as IndexOfAccount)
                .unwrap();
            assert_eq!(&*account, original_account);
        }

        invoke_context.pop().unwrap();
        // check serialize_parameters_for_abiv0
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(
                7,
                instruction_accounts,
                instruction_data.clone(),
            )
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        let serialized = serialize_parameters(&instruction_context).unwrap();
        let mut serialized_regions = concat_regions(&serialized.regions);
        assert_eq!(serialized.account_pointers_addr, None);
        assert_eq!(
            serialized_regions.as_slice().len(),
            (serialized.instruction_data_addr - MM_INPUT_START) as usize
                + instruction_data.len()
                + size_of::<Pubkey>(),
        );

        let (de_program_id, de_accounts, de_instruction_data) = unsafe {
            deserialize_for_abiv0(serialized_regions.as_slice_mut().first_mut().unwrap() as *mut u8)
        };
        assert_eq!(&program_id, de_program_id);
        assert_eq!(instruction_data, de_instruction_data);
        for account_info in de_accounts {
            let index_in_transaction = invoke_context
                .transaction_context
                .find_index_of_account(account_info.key)
                .unwrap();
            let account = invoke_context
                .transaction_context
                .accounts()
                .try_borrow(index_in_transaction)
                .unwrap();
            assert_eq!(account.lamports(), account_info.lamports());
            assert_eq!(account.data(), &account_info.data.borrow()[..]);
            assert_eq!(account.owner(), account_info.owner);
            assert_eq!(account.executable(), account_info.executable);
            #[allow(deprecated)]
            {
                assert_eq!(u64::MAX, account_info._unused);
            }
        }

        deserialize_parameters(
            &instruction_context,
            serialized.parameter_bytes.as_slice(),
            &serialized.accounts_metadata,
        )
        .unwrap();
        for (index_in_transaction, (_key, original_account)) in original_accounts.iter().enumerate()
        {
            let account = invoke_context
                .transaction_context
                .accounts()
                .try_borrow(index_in_transaction as IndexOfAccount)
                .unwrap();
            assert_eq!(&*account, original_account);
        }
    }

    #[test]
    fn test_serialize_parameters_mask_out_rent_epoch_in_vm_serialization() {
        let transaction_accounts = vec![
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 1,
                    data: vec![1u8, 2, 3, 4, 5],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 2,
                    data: vec![11u8, 12, 13, 14, 15, 16, 17, 18, 19],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 200,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 3,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 300,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 4,
                    data: vec![1u8, 2, 3, 4, 5],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 5,
                    data: vec![11u8, 12, 13, 14, 15, 16, 17, 18, 19],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 200,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 6,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: false,
                    rent_epoch: 3100,
                }),
            ),
            (
                solana_pubkey::new_rand(),
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader_deprecated::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
        ];
        let instruction_accounts =
            deduplicated_instruction_accounts(&[1, 1, 2, 3, 4, 4, 5, 6], |index| index >= 4);
        with_mock_invoke_context!(invoke_context, transaction_context, transaction_accounts);
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(0, instruction_accounts.clone(), vec![])
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        // check serialize_parameters_for_abiv1
        let serialized = serialize_parameters(&instruction_context).unwrap();
        let mut serialized_regions = concat_regions(&serialized.regions);
        let (_de_program_id, de_accounts, _de_instruction_data) = unsafe {
            deserialize(serialized_regions.as_slice_mut().first_mut().unwrap() as *mut u8)
        };

        for account_info in de_accounts {
            // Using program-entrypoint, the rent-epoch will always be 0
            #[allow(deprecated)]
            {
                assert_eq!(0, account_info._unused);
            }
        }

        // check serialize_parameters_for_abiv0
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(7, instruction_accounts, vec![])
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        let serialized = serialize_parameters(&instruction_context).unwrap();
        let mut serialized_regions = concat_regions(&serialized.regions);

        let (_de_program_id, de_accounts, _de_instruction_data) = unsafe {
            deserialize_for_abiv0(serialized_regions.as_slice_mut().first_mut().unwrap() as *mut u8)
        };
        for account_info in de_accounts {
            #[allow(deprecated)]
            {
                assert_eq!(account_info._unused, u64::MAX);
            }
        }
    }

    // the old bpf_loader in-program deserializer bpf_loader::id()
    ///
    /// # Safety
    ///
    /// `input` must point to a valid ABI-v0 serialized instruction buffer laid
    /// out exactly as the legacy loader expects for the duration of the returned
    /// borrows.
    #[deny(unsafe_op_in_unsafe_fn)]
    unsafe fn deserialize_for_abiv0<'a>(
        input: *mut u8,
    ) -> (&'a Pubkey, Vec<AccountInfo<'a>>, &'a [u8]) {
        // this boring boilerplate struct is needed until inline const...
        struct Ptr<T>(std::marker::PhantomData<T>);
        impl<T> Ptr<T> {
            const COULD_BE_UNALIGNED: bool = std::mem::align_of::<T>() > 1;

            #[inline(always)]
            fn read_possibly_unaligned(input: *mut u8, offset: usize) -> T {
                unsafe {
                    let src = input.add(offset) as *const T;
                    if Self::COULD_BE_UNALIGNED { src.read_unaligned() } else { src.read() }
                }
            }

            // rustc inserts debug_assert! for misaligned pointer dereferences when
            // deserializing, starting from [1]. so, use std::mem::transmute as the last resort
            // while preventing clippy from complaining to suggest not to use it.
            // [1]: https://github.com/rust-lang/rust/commit/22a7a19f9333bc1fcba97ce444a3515cb5fb33e6
            // as for the ub nature of the misaligned pointer dereference, this is
            // acceptable in this code, given that this is cfg(test) and it's cared only with
            // x86-64 and the target only incurs some performance penalty, not like segfaults
            // in other targets.
            #[inline(always)]
            fn ref_possibly_unaligned<'a>(input: *mut u8, offset: usize) -> &'a T {
                #[allow(clippy::transmute_ptr_to_ref)]
                unsafe {
                    transmute(input.add(offset) as *const T)
                }
            }

            // See ref_possibly_unaligned's comment
            #[inline(always)]
            fn mut_possibly_unaligned<'a>(input: *mut u8, offset: usize) -> &'a mut T {
                #[allow(clippy::transmute_ptr_to_ref)]
                unsafe {
                    transmute(input.add(offset) as *mut T)
                }
            }
        }

        let mut offset: usize = 0;

        // number of accounts present

        let num_accounts = Ptr::<u64>::read_possibly_unaligned(input, offset) as usize;
        offset += size_of::<u64>();

        // account Infos

        let mut accounts = Vec::with_capacity(num_accounts);
        for _ in 0..num_accounts {
            let dup_info = Ptr::<u8>::read_possibly_unaligned(input, offset);
            offset += size_of::<u8>();
            if dup_info == NON_DUP_MARKER {
                let is_signer = Ptr::<u8>::read_possibly_unaligned(input, offset) != 0;
                offset += size_of::<u8>();

                let is_writable = Ptr::<u8>::read_possibly_unaligned(input, offset) != 0;
                offset += size_of::<u8>();

                let key = Ptr::<Pubkey>::ref_possibly_unaligned(input, offset);
                offset += size_of::<Pubkey>();

                let lamports = Rc::new(RefCell::new(Ptr::mut_possibly_unaligned(input, offset)));
                offset += size_of::<u64>();

                let data_len = Ptr::<u64>::read_possibly_unaligned(input, offset) as usize;
                offset += size_of::<u64>();

                let data = Rc::new(RefCell::new(unsafe {
                    from_raw_parts_mut(input.add(offset), data_len)
                }));
                offset += data_len;

                let owner: &Pubkey = Ptr::<Pubkey>::ref_possibly_unaligned(input, offset);
                offset += size_of::<Pubkey>();

                let executable = Ptr::<u8>::read_possibly_unaligned(input, offset) != 0;
                offset += size_of::<u8>();

                let unused = Ptr::<u64>::read_possibly_unaligned(input, offset);
                offset += size_of::<u64>();

                #[allow(deprecated)]
                accounts.push(AccountInfo {
                    key,
                    is_signer,
                    is_writable,
                    lamports,
                    data,
                    owner,
                    executable,
                    _unused: unused,
                });
            } else {
                // duplicate account, clone the original
                accounts.push(accounts.get(dup_info as usize).unwrap().clone());
            }
        }

        // instruction data

        let instruction_data_len = Ptr::<u64>::read_possibly_unaligned(input, offset) as usize;
        offset += size_of::<u64>();

        let instruction_data = unsafe { from_raw_parts(input.add(offset), instruction_data_len) };
        offset += instruction_data_len;

        // program Id

        let program_id = Ptr::<Pubkey>::ref_possibly_unaligned(input, offset);

        (program_id, accounts, instruction_data)
    }

    fn concat_regions(regions: &[MemoryRegion]) -> AlignedMemory<HOST_ALIGN> {
        let last_region = regions.last().unwrap();
        let mut mem = AlignedMemory::zero_filled(
            (last_region.vm_addr_range().start - MM_INPUT_START + last_region.len() as u64)
                as usize,
        );
        for region in regions {
            let host_slice = unsafe { &*region.host_buffer().ptr() };
            mem.as_slice_mut()[(region.vm_addr_range().start - MM_INPUT_START) as usize..]
                [..region.len()]
                .copy_from_slice(host_slice)
        }
        mem
    }

    fn write_vm_data_len(
        serialized: &mut AlignedMemory<HOST_ALIGN>,
        account_metadata: &SerializedAccountMetadata,
        len: usize,
    ) {
        let offset = account_metadata
            .vm_data_addr
            .saturating_sub(MM_INPUT_START)
            .saturating_sub(size_of::<u64>() as u64) as usize;
        serialized.as_slice_mut()[offset..offset + size_of::<u64>()]
            .copy_from_slice(&(len as u64).to_le_bytes());
    }

    fn assert_account_pointer_table(
        serialized: &SerializationResult,
        guest_bytes: &[u8],
        instruction_data_len: usize,
    ) {
        let program_id_end = (serialized.instruction_data_addr - MM_INPUT_START) as usize
            + instruction_data_len
            + size_of::<Pubkey>();
        let offset = program_id_end.next_multiple_of(8);
        assert_eq!(
            serialized.account_pointers_addr,
            Some(MM_INPUT_START + offset as u64)
        );
        assert!(guest_bytes[program_id_end..offset].iter().all(|&byte| byte == 0));
        let table = &guest_bytes[offset..];
        assert_eq!(
            table.len(),
            serialized.accounts_metadata.len() * size_of::<u64>()
        );
        let (pointers, _) = table.as_chunks::<{ size_of::<u64>() }>();
        for (pointer, account) in pointers.iter().zip(&serialized.accounts_metadata) {
            assert_eq!(pointer, &account.vm_addr.to_le_bytes());
        }
    }

    #[test]
    fn test_vas_serialization_direct_maps_account_data_only() {
        let program_id = Pubkey::new_unique();
        let account_data = b"direct-account-data-is-not-copied".to_vec();
        let transaction_accounts = vec![
            (
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
            (
                Pubkey::new_unique(),
                delegated_account(1, account_data.clone(), program_id).build(),
            ),
        ];
        with_mock_invoke_context!(invoke_context, transaction_context, transaction_accounts);
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(
                0,
                deduplicated_instruction_accounts(&[1], |_| true),
                vec![],
            )
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        let SerializationResult {
            parameter_bytes: serialized,
            regions,
            accounts_metadata,
            ..
        } = serialize_parameters(&instruction_context).unwrap();

        assert!(
            !serialized
                .as_slice()
                .windows(account_data.len())
                .any(|window| window == account_data)
        );
        let data_region = regions
            .iter()
            .find(|region| region.vm_addr_range().start == accounts_metadata[0].vm_data_addr)
            .unwrap();
        assert_eq!(data_region.len(), account_data.len());
        assert!(data_region.host_buffer().is_mutable());
        let mapped_data = unsafe { &*data_region.host_buffer().ptr() };
        assert_eq!(mapped_data, account_data);
    }

    /// Proves both ABIs reject serialized lamport writes after a lifecycle
    /// transition while accepting unchanged balances and preserving writeback.
    #[test]
    fn deserialize_rejects_post_transition_credits() {
        for loader in [bpf_loader::id(), bpf_loader_deprecated::id()] {
            for (from, to) in [
                (AccountMode::Delegated, AccountMode::Undelegating),
                (AccountMode::Magic, AccountMode::Closed),
            ] {
                let program = Pubkey::new_unique();
                let accounts = vec![
                    (program, AccountBuilder::default().owner(loader).build()),
                    (
                        Pubkey::new_unique(),
                        AccountBuilder::default().owner(program).lamports(10).mode(from).build(),
                    ),
                ];
                let mut context = TransactionContext::new(accounts, Rent::default(), 1, 1, 1);
                context
                    .configure_top_level_instruction_for_tests(
                        0,
                        vec![InstructionAccount::new(1, false, true)],
                        vec![],
                    )
                    .unwrap();
                context.push().unwrap();
                let instruction = context.get_current_instruction_context().unwrap();
                let SerializationResult {
                    parameter_bytes: mut serialized,
                    accounts_metadata: metadata,
                    ..
                } = serialize_parameters(&instruction).unwrap();
                // Model a callee locking the canonical account before the caller
                // returns. Its VM balance remains writable serialized metadata.
                let markers = {
                    let mut raw = context.accounts().try_borrow_mut(1).unwrap();
                    raw.set_lifecycle(to, 0).unwrap();
                    *raw.markers()
                };
                assert_eq!(
                    deserialize_parameters(&instruction, serialized.as_slice(), &metadata),
                    Ok(())
                );
                let offset = (metadata[0].vm_lamports_addr - MM_INPUT_START) as usize;
                serialized.as_slice_mut()[offset..offset + 8]
                    .copy_from_slice(&11_u64.to_le_bytes());
                assert_eq!(
                    deserialize_parameters(&instruction, serialized.as_slice(), &metadata),
                    Err(InstructionError::Immutable)
                );
                let account = context.accounts().try_borrow(1).unwrap();
                assert_eq!(account.lamports(), 10);
                assert_eq!(*account.markers(), markers);
                assert!(account.can_writeback());
            }
        }
    }

    #[test_case(4, 8, Ok(4); "unchanged vm length restores original after transient growth")]
    #[test_case(7, 8, Ok(7); "vm length grow wins over larger transient backing")]
    #[test_case(2, 4, Ok(2); "vm length shrink truncates")]
    #[test_case(
        4 + MAX_PERMITTED_DATA_INCREASE + 1,
        4,
        Err(InstructionError::InvalidRealloc);
        "invalid realloc limit errors"
    )]
    fn test_vas_deserialize_reconciles_direct_mapped_length(
        vm_len: usize,
        transient_len: usize,
        expected: Result<usize, InstructionError>,
    ) {
        let program_id = Pubkey::new_unique();
        let transaction_accounts = vec![
            (
                program_id,
                AccountSharedData::from(Account {
                    lamports: 0,
                    data: vec![],
                    owner: bpf_loader::id(),
                    executable: true,
                    rent_epoch: 0,
                }),
            ),
            (
                Pubkey::new_unique(),
                delegated_account(1, vec![1, 2, 3, 4], program_id).build(),
            ),
        ];
        with_mock_invoke_context!(invoke_context, transaction_context, transaction_accounts);
        invoke_context
            .transaction_context
            .configure_top_level_instruction_for_tests(
                0,
                deduplicated_instruction_accounts(&[1], |_| true),
                vec![],
            )
            .unwrap();
        invoke_context.push().unwrap();
        let instruction_context =
            invoke_context.transaction_context.get_current_instruction_context().unwrap();

        let SerializationResult {
            parameter_bytes: mut serialized,
            accounts_metadata,
            ..
        } = serialize_parameters(&instruction_context).unwrap();
        write_vm_data_len(&mut serialized, &accounts_metadata[0], vm_len);
        {
            let mut account = instruction_context.try_borrow_instruction_account(0).unwrap();
            account.set_data_length(transient_len).unwrap();
        }

        let result = deserialize_parameters(
            &instruction_context,
            serialized.as_slice(),
            &accounts_metadata,
        );
        assert_eq!(result, expected.clone().map(|_| ()));
        if let Ok(expected_len) = expected {
            let account = instruction_context.try_borrow_instruction_account(0).unwrap();
            assert_eq!(account.get_data().len(), expected_len);
        }
    }

    /// Proves VM stores use the borrowed shadow image and publish it only on commit.
    #[test_case(false; "uncommitted stores keep the active image")]
    #[test_case(true; "committed stores publish the shadow image")]
    fn borrowed_vm_stores_require_commit(commit: bool) {
        let program_id = Pubkey::new_unique();
        let initial_data = vec![1, 2, 3];
        let owned = delegated_account(1, initial_data.clone(), program_id).build();
        let mut borrowed_buf = serialize_account_buffer(&owned, &Pubkey::new_unique());
        let borrowed_account = borrowed_shared_data(&mut borrowed_buf);
        let mut transaction_context = TransactionContext::new(
            vec![
                (Pubkey::new_unique(), borrowed_account),
                (program_id, AccountSharedData::default()),
            ],
            Rent::default(),
            /* max_instruction_stack_depth */ 1,
            /* max_instruction_trace_length */ 1,
            /* number_of_top_level_instructions */ 1,
        );
        transaction_context
            .configure_top_level_instruction_for_tests(
                1,
                vec![InstructionAccount::new(0, false, true)],
                vec![],
            )
            .unwrap();
        transaction_context.push().unwrap();
        let instruction_context = transaction_context.get_current_instruction_context().unwrap();
        let account_start_offset = MM_INPUT_START;
        let region = create_memory_region_of_account(
            &mut instruction_context.try_borrow_instruction_account(0).unwrap(),
            account_start_offset,
        )
        .unwrap();

        assert_eq!(region.len(), initial_data.len());
        assert!(!region.host_buffer().is_mutable());
        assert_eq!(region.access_violation_handler_payload, Some(0));

        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let mut memory_mapping = unsafe {
            MemoryMapping::new_with_access_violation_handler(
                vec![region],
                &config,
                SBPFVersion::V3,
                transaction_context.access_violation_handler(),
            )
        }
        .unwrap();

        assert_eq!(
            memory_mapping.load_first_attempt::<u8>(account_start_offset).unwrap(),
            1
        );
        assert_eq!(active_borrowed_data(&mut borrowed_buf), initial_data);

        write_vm(&mut memory_mapping, account_start_offset, &[9]).unwrap();
        assert_eq!(
            transaction_context.accounts().try_borrow(0).unwrap().data(),
            &[9, 2, 3],
        );
        assert_eq!(active_borrowed_data(&mut borrowed_buf), initial_data);

        if commit {
            let account = transaction_context.accounts().try_borrow(0).unwrap();
            match account.cow() {
                CoWAccount::Borrowed(account) => account.commit(),
                CoWAccount::Owned(_) => panic!("borrowed account should stay borrowed"),
            }
        }
        let expected = if commit { vec![9, 2, 3] } else { initial_data };
        assert_eq!(active_borrowed_data(&mut borrowed_buf), expected);
    }

    #[test]
    fn test_access_violation_handler() {
        let program_id = Pubkey::new_unique();
        let account =
            |len| delegated_account(0, vec![0; len], program_id).build::<AccountSharedData>();
        // Keep a second owner of this buffer to exercise first-write CoW.
        let shared_account = account(4);
        let mut transaction_context = TransactionContext::new(
            vec![
                (Pubkey::new_unique(), account(4)), // readonly instruction meta
                (Pubkey::new_unique(), shared_account.clone()),
                (Pubkey::new_unique(), account(0)),
                (
                    Pubkey::new_unique(),
                    account(MAX_PERMITTED_DATA_LENGTH as usize - 0x100),
                ),
                // Writable accounts used to exhaust the transaction resize budget.
                (Pubkey::new_unique(), account(0)),
                (Pubkey::new_unique(), account(0x3000)),
                (Pubkey::new_unique(), account(0)),
                (program_id, AccountSharedData::default()),
            ],
            Rent::default(),
            /* max_instruction_stack_depth */ 1,
            /* max_instruction_trace_length */ 1,
            /* number_of_top_level_instructions */ 1,
        );
        let transaction_accounts_indexes = [0, 1, 2, 3, 4, 5, 6];
        let instruction_accounts =
            deduplicated_instruction_accounts(&transaction_accounts_indexes, |index| index > 0);
        transaction_context
            .configure_top_level_instruction_for_tests(7, instruction_accounts, vec![])
            .unwrap();
        transaction_context.push().unwrap();
        let instruction_context = transaction_context.get_current_instruction_context().unwrap();
        let account_start_offsets = [
            MM_INPUT_START,
            MM_INPUT_START + 4 + MAX_PERMITTED_DATA_INCREASE as u64,
            MM_INPUT_START + (4 + MAX_PERMITTED_DATA_INCREASE as u64) * 2,
            MM_INPUT_START + (4 + MAX_PERMITTED_DATA_INCREASE as u64) * 3,
        ];
        let regions = account_start_offsets
            .iter()
            .enumerate()
            .map(|(index_in_instruction, account_start_offset)| {
                create_memory_region_of_account(
                    &mut instruction_context
                        .try_borrow_instruction_account(index_in_instruction as IndexOfAccount)
                        .unwrap(),
                    *account_start_offset,
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let config = Config {
            aligned_memory_mapping: false,
            ..Config::default()
        };
        let mut memory_mapping = unsafe {
            MemoryMapping::new_with_access_violation_handler(
                regions,
                &config,
                SBPFVersion::V3,
                transaction_context.access_violation_handler(),
            )
        }
        .unwrap();

        // Reading readonly account is allowed
        memory_mapping.load_first_attempt::<u32>(account_start_offsets[0]).unwrap();

        // Reading writable account is allowed
        memory_mapping.load_first_attempt::<u32>(account_start_offsets[1]).unwrap();

        // Reading beyond readonly accounts current size is denied
        memory_mapping
            .load_first_attempt::<u32>(account_start_offsets[0] + 4)
            .unwrap_err();

        // Writing to readonly account is denied
        write_vm(&mut memory_mapping, account_start_offsets[0], &[0; 4]).unwrap_err();

        // Writing to shared writable account makes it unique (CoW logic.)
        // It has been previously been made non-unique at the beginning of
        // the test through a clone.
        let _shared_account_ref = shared_account;
        assert!(transaction_context.accounts().try_borrow_mut(1).unwrap().is_shared());
        write_vm(&mut memory_mapping, account_start_offsets[1], &[0; 4]).unwrap();
        assert!(!transaction_context.accounts().try_borrow_mut(1).unwrap().is_shared());
        assert_eq!(
            transaction_context.accounts().try_borrow(1).unwrap().data().len(),
            4,
        );

        // Reading beyond writable accounts current size grows is denied
        memory_mapping
            .load_first_attempt::<u32>(account_start_offsets[1] + 4)
            .unwrap_err();

        // Writing beyond writable accounts current size grows it only to the
        // requested access length.
        write_vm(&mut memory_mapping, account_start_offsets[1] + 4, &[0; 4]).unwrap();
        assert_eq!(
            transaction_context.accounts().try_borrow(1).unwrap().data().len(),
            8,
        );
        assert!(transaction_context.accounts().try_borrow(1).unwrap().data().len() < 0x3000);

        // Writing beyond almost max sized writable accounts current size only grows it
        // to MAX_PERMITTED_DATA_LENGTH
        write_vm(
            &mut memory_mapping,
            account_start_offsets[3] + MAX_PERMITTED_DATA_LENGTH - 4,
            &[0; 4],
        )
        .unwrap();
        assert_eq!(
            transaction_context.accounts().try_borrow(3).unwrap().data().len(),
            MAX_PERMITTED_DATA_LENGTH as usize,
        );

        // Accessing the rest of the address space reserved for
        // the almost max sized writable account is denied
        memory_mapping
            .load_first_attempt::<u32>(account_start_offsets[3] + MAX_PERMITTED_DATA_LENGTH)
            .unwrap_err();
        write_vm(
            &mut memory_mapping,
            account_start_offsets[3] + MAX_PERMITTED_DATA_LENGTH,
            &[0; 4],
        )
        .unwrap_err();

        // Burn through most of the accounts_resize_delta budget
        let remaining_allowed_growth: usize = 0x700;
        let target_resize_delta = MAX_PERMITTED_ACCOUNTS_DATA_ALLOCATIONS_PER_TRANSACTION
            - remaining_allowed_growth as i64;
        for index_in_instruction in 4..7 {
            let burn = target_resize_delta
                .saturating_sub(transaction_context.accounts().resize_delta())
                as usize;
            if burn == 0 {
                break;
            }
            let mut borrowed_account = instruction_context
                .try_borrow_instruction_account(index_in_instruction)
                .unwrap();
            let old_len = borrowed_account.get_data().len();
            let new_len = old_len.saturating_add(burn).min(MAX_PERMITTED_DATA_LENGTH as usize);
            borrowed_account.set_data_length(new_len).unwrap();
        }
        assert_eq!(
            transaction_context.accounts().resize_delta(),
            target_resize_delta,
        );

        // Writing beyond empty writable accounts current size grows to the
        // requested access length while it fits in the remaining transaction budget.
        write_vm(
            &mut memory_mapping,
            account_start_offsets[2] + 0x500,
            &[0; 4],
        )
        .unwrap();
        assert_eq!(
            transaction_context.accounts().try_borrow(2).unwrap().data().len(),
            0x504,
        );

        // A write that would need more than the remaining transaction budget is denied.
        write_vm(
            &mut memory_mapping,
            account_start_offsets[2] + remaining_allowed_growth as u64,
            &[0; 4],
        )
        .unwrap_err();
    }
}
