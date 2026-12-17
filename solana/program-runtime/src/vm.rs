//! SBF virtual machine provisioning and execution.

#[cfg(feature = "svm-internal")]
use qualifier_attr::qualifiers;
use {
    crate::{
        execution_budget::MAX_INSTRUCTION_STACK_DEPTH,
        invoke_context::{BpfAllocator, InvokeContext, SerializedAccountMetadata},
        mem_pool::VmMemoryPool,
        memory_context::MemoryContext,
        serialization, stable_log,
    },
    cfg_if::cfg_if,
    solana_instruction_error::InstructionError,
    solana_program_entrypoint::SUCCESS,
    solana_sbpf::{
        ebpf::{self, MM_HEAP_START},
        elf::Executable,
        error::{EbpfError, ProgramResult},
        memory_region::{AccessType, MemoryMapping, MemoryRegion},
        vm::{ContextObject, EbpfVm, ExecutionMode},
    },
    solana_sdk_ids::bpf_loader_deprecated,
    solana_svm_log_collector::ic_logger_msg,
    solana_svm_measure::measure::Measure,
    solana_transaction_context::{IndexOfAccount, transaction::TransactionContext},
    std::{cell::RefCell, mem},
};

thread_local! {
    pub static MEMORY_POOL: RefCell<VmMemoryPool> = RefCell::new(VmMemoryPool::new());
}

/// Calculates extra compute units charged for a requested heap size.
pub fn calculate_heap_cost(heap_size: u32, heap_cost: u64) -> u64 {
    const KIBIBYTE: u64 = 1024;
    const PAGE_SIZE_KB: u64 = 32;
    let mut rounded_heap_size = u64::from(heap_size);
    rounded_heap_size =
        rounded_heap_size.saturating_add(PAGE_SIZE_KB.saturating_mul(KIBIBYTE).saturating_sub(1));
    rounded_heap_size
        .checked_div(PAGE_SIZE_KB.saturating_mul(KIBIBYTE))
        .expect("PAGE_SIZE_KB * KIBIBYTE > 0")
        .saturating_sub(1)
        .saturating_mul(heap_cost)
}

/// Creates an SBF VM bound to the current invocation context.
#[cfg_attr(feature = "svm-internal", qualifiers(pub))]
pub fn create_vm<'a, 'b, 'c>(
    program: &'a Executable<InvokeContext<'b, 'c>>,
    regions: Vec<MemoryRegion>,
    accounts_metadata: Vec<SerializedAccountMetadata>,
    invoke_context: &'a mut InvokeContext<'b, 'c>,
    stack: &mut [u8],
    heap: &mut [u8],
) -> Result<EbpfVm<'a, InvokeContext<'b, 'c>>, Box<dyn std::error::Error>> {
    let stack_size = stack.len();
    let heap_size = heap.len();
    let memory_mapping = create_memory_mapping(
        program,
        stack,
        heap,
        regions,
        invoke_context.transaction_context,
    )?;
    invoke_context.memory_contexts.set_memory_context_abi_v1(MemoryContext::new(
        BpfAllocator::new(heap_size as u64),
        accounts_metadata,
        memory_mapping,
    ))?;
    Ok(EbpfVm::new(
        program.get_loader().clone(),
        program.get_sbpf_version(),
        invoke_context,
        stack_size,
    ))
}

fn create_memory_mapping<'a, C: ContextObject>(
    executable: &Executable<C>,
    stack: &'a mut [u8],
    heap: &'a mut [u8],
    additional_regions: Vec<MemoryRegion>,
    transaction_context: &TransactionContext,
) -> Result<MemoryMapping, Box<dyn std::error::Error>> {
    let config = executable.get_config();
    let sbpf_version = executable.get_sbpf_version();
    let regions: Vec<MemoryRegion> = vec![
        executable.get_ro_region(),
        MemoryRegion::new_gapped(
            &raw mut stack[..],
            ebpf::MM_STACK_START,
            if sbpf_version.stack_frame_gaps() && config.enable_stack_frame_gaps {
                config.stack_frame_size as u64
            } else {
                0
            },
        ),
        MemoryRegion::new(&raw mut heap[..], MM_HEAP_START),
    ]
    .into_iter()
    .chain(additional_regions)
    .collect();

    Ok(unsafe {
        MemoryMapping::new_with_access_violation_handler(
            regions,
            config,
            sbpf_version,
            transaction_context.access_violation_handler(),
        )?
    })
}

/// Create the SBF virtual machine
#[macro_export]
macro_rules! create_vm {
    ($vm:ident, $program:expr, $regions:expr, $accounts_metadata:expr, $invoke_context:expr $(,)?) => {
        let invoke_context = &*$invoke_context;
        let stack_size = $program.get_config().stack_size();
        let heap_size = invoke_context.get_compute_budget().heap_size;
        let heap_cost_result =
            invoke_context.consume_checked($crate::__private::calculate_heap_cost(
                heap_size,
                invoke_context.get_execution_cost().heap_cost,
            ));
        let $vm = heap_cost_result.and_then(|_| {
            let (mut stack, mut heap) = $crate::__private::MEMORY_POOL
                .with_borrow_mut(|pool| (pool.get_stack(stack_size), pool.get_heap(heap_size)));
            let vm = $crate::__private::create_vm(
                $program,
                $regions,
                $accounts_metadata,
                $invoke_context,
                stack.as_slice_mut().get_mut(..stack_size).expect("invalid stack size"),
                heap.as_slice_mut().get_mut(..heap_size as usize).expect("invalid heap size"),
            );
            vm.map(|vm| (vm, stack, heap))
        });
    };
}

#[cfg_attr(feature = "svm-internal", qualifiers(pub))]
pub fn execute<'a, 'b, 'c>(
    executable: &'a Executable<InvokeContext<'static, 'static>>,
    invoke_context: &'a mut InvokeContext<'b, 'c>,
) -> Result<(), Box<dyn std::error::Error>> {
    // We dropped the lifetime tracking in the Executor by setting it to 'static,
    // thus we need to reintroduce the correct lifetime of InvokeContext here again.
    let executable = unsafe {
        mem::transmute::<
            &'a Executable<InvokeContext<'static, 'static>>,
            &'a Executable<InvokeContext<'b, 'c>>,
        >(executable)
    };
    let log_collector = invoke_context.get_log_collector();
    let transaction_context = &invoke_context.transaction_context;
    let instruction_context = transaction_context.get_current_instruction_context()?;
    let program_id = *instruction_context.get_program_key()?;
    let is_loader_deprecated =
        instruction_context.get_program_owner()? == bpf_loader_deprecated::id();
    cfg_if! {
        if #[cfg(any(
            target_os = "windows",
            not(target_arch = "x86_64"),
            feature = "sbpf-debugger"
        ))] {
            let use_jit = false;
            #[cfg(feature = "sbpf-debugger")]
            let debug_metadata = format!(
                "program_id={};cpi_level={};caller={}",
                program_id,
                instruction_context.get_stack_height().saturating_sub(1),
                invoke_context
                    .get_stack_height()
                    .checked_sub(2)
                    .and_then(|nesting_level| {
                        transaction_context
                            .get_instruction_context_at_nesting_level(nesting_level)
                            .ok()
                    })
                    .and_then(|ctx| ctx.get_program_key().ok())
                    .map(|key| key.to_string())
                    .unwrap_or_else(|| "none".into())
            );
        } else {
            let use_jit = executable.get_compiled_program().is_some();
        }
    }
    let mut serialize_time = Measure::start("serialize");
    let serialization::SerializationResult {
        parameter_bytes,
        regions,
        accounts_metadata,
        instruction_data_addr,
        account_pointers_addr,
    } = serialization::serialize_parameters(&instruction_context)?;
    serialize_time.stop();
    let instruction_data_len = instruction_context.get_instruction_data().len();
    let instruction_account_count = accounts_metadata.len();

    let mut create_vm_time = Measure::start("create_vm");
    let execution_result = {
        let compute_meter_prev = invoke_context.get_remaining();
        create_vm!(vm, executable, regions, accounts_metadata, invoke_context);
        let (mut vm, stack, heap) = match vm {
            Ok(info) => info,
            Err(e) => {
                ic_logger_msg!(log_collector, "Failed to create SBF VM: {}", e);
                return Err(Box::new(InstructionError::ProgramEnvironmentSetupFailure));
            }
        };
        create_vm_time.stop();

        #[cfg(feature = "sbpf-debugger")]
        {
            vm.debug_metadata = Some(debug_metadata);
        }
        let mut execute_time = Measure::start("execute");
        vm.registers[1] = ebpf::MM_INPUT_START;
        vm.registers[2] = instruction_data_addr;
        if let Some(account_pointers_addr) = account_pointers_addr {
            vm.registers[3] = instruction_data_len as u64;
            vm.registers[4] = account_pointers_addr;
            vm.registers[5] = instruction_account_count as u64;
        }
        let mut execution_mode =
            if use_jit { ExecutionMode::PreferJit } else { ExecutionMode::Interpreted };
        let mut call_frames = MEMORY_POOL.with_borrow_mut(|memory_pool| {
            memory_pool.get_call_frames(executable.get_config().max_call_depth)
        });
        let (compute_units_consumed, result) =
            vm.execute_program(executable, &mut execution_mode, &mut call_frames);
        let register_trace = std::mem::take(&mut vm.register_trace);
        MEMORY_POOL.with_borrow_mut(|memory_pool| {
            memory_pool.put_stack(stack);
            memory_pool.put_heap(heap);
            memory_pool.put_call_frames(call_frames);
            debug_assert!(memory_pool.stack_len() <= MAX_INSTRUCTION_STACK_DEPTH);
            debug_assert!(memory_pool.heap_len() <= MAX_INSTRUCTION_STACK_DEPTH);
        });
        drop(vm);
        invoke_context.insert_register_trace(register_trace);
        execute_time.stop();
        invoke_context.timings.execute_us += execute_time.as_us();

        ic_logger_msg!(
            log_collector,
            "Program {} consumed {} of {} compute units",
            &program_id,
            compute_units_consumed,
            compute_meter_prev
        );
        let (_returned_from_program_id, return_data) =
            invoke_context.transaction_context.get_return_data();
        if !return_data.is_empty() {
            stable_log::program_return(&log_collector, &program_id, return_data);
        }
        match result {
            ProgramResult::Ok(status) if status != SUCCESS => {
                let error: InstructionError = status.into();
                Err(Box::new(error) as Box<dyn std::error::Error>)
            }
            ProgramResult::Err(mut error) => {
                // Don't clean me up!!
                // This feature is active on all networks, but we still toggle
                // it off during fuzzing.
                if invoke_context.get_feature_set().deplete_cu_meter_on_vm_failure
                    && !matches!(error, EbpfError::SyscallError(_))
                {
                    // when an exception is thrown during the execution of a
                    // Basic Block (e.g., a null memory dereference or other
                    // faults), determining the exact number of CUs consumed
                    // up to the point of failure requires additional effort
                    // and is unnecessary since these cases are rare.
                    //
                    // In order to simplify CU tracking, simply consume all
                    // remaining compute units so that the block cost
                    // tracker uses the full requested compute unit cost for
                    // this failed transaction.
                    invoke_context.consume(invoke_context.get_remaining());
                }

                if let EbpfError::SyscallError(err) = error {
                    error = err
                        .downcast::<EbpfError>()
                        .map(|err| *err)
                        .unwrap_or_else(EbpfError::SyscallError);
                }
                if let EbpfError::AccessViolation(access_type, vm_addr, len, _section_name) = error
                {
                    // Account data is directly mapped. A write to readonly data
                    // or an access into the reserved growth range appears as a
                    // memory violation; map it to the account-specific error.
                    let metadata =
                        &invoke_context.memory_contexts.memory_context_abi_v1()?.accounts_metadata;
                    if let Some((instruction_account_index, vm_addr_range)) = metadata
                        .iter()
                        .map(|account| {
                            let size = serialization::account_data_region_size(
                                is_loader_deprecated,
                                account.original_data_len,
                            );
                            let start = account.vm_data_addr;
                            start..start.saturating_add(size as u64)
                        })
                        .enumerate()
                        .find(|(_, vm_addr_range)| vm_addr_range.contains(&vm_addr))
                    {
                        let transaction_context = &invoke_context.transaction_context;
                        let instruction_context =
                            transaction_context.get_current_instruction_context()?;
                        let account = instruction_context.try_borrow_instruction_account(
                            instruction_account_index as IndexOfAccount,
                        )?;
                        if vm_addr.saturating_add(len) <= vm_addr_range.end {
                            // The access was within the range of the account address space,
                            // but it might not be within the range of the actual data.
                            let is_access_outside_of_data =
                                vm_addr.saturating_add(len).saturating_sub(vm_addr_range.start)
                                    as usize
                                    > account.get_data().len();
                            error = EbpfError::SyscallError(Box::new(
                                #[allow(deprecated)]
                                match access_type {
                                    AccessType::Store => {
                                        if let Err(err) = account.can_data_be_changed() {
                                            err
                                        } else {
                                            // The store was allowed but failed,
                                            // thus it must have been an attempt to grow the account.
                                            debug_assert!(is_access_outside_of_data);
                                            InstructionError::InvalidRealloc
                                        }
                                    }
                                    AccessType::Load => {
                                        // Loads should only fail when they are outside of the account data.
                                        debug_assert!(is_access_outside_of_data);
                                        if account.can_data_be_changed().is_err() {
                                            // Load beyond readonly account data happened because the program
                                            // expected more data than there actually is.
                                            InstructionError::AccountDataTooSmall
                                        } else {
                                            // Load beyond writable account data also attempted to grow.
                                            InstructionError::InvalidRealloc
                                        }
                                    }
                                },
                            ));
                        }
                    }
                }
                Err(if let EbpfError::SyscallError(err) = error { err } else { error.into() })
            }
            _ => Ok(()),
        }
    };

    fn deserialize_parameters(
        invoke_context: &mut InvokeContext,
        parameter_bytes: &[u8],
    ) -> Result<(), InstructionError> {
        serialization::deserialize_parameters(
            &invoke_context.transaction_context.get_current_instruction_context()?,
            parameter_bytes,
            &invoke_context.memory_contexts.memory_context_abi_v1()?.accounts_metadata,
        )
    }

    let mut deserialize_time = Measure::start("deserialize");
    let execute_or_deserialize_result = execution_result.and_then(|_| {
        deserialize_parameters(invoke_context, parameter_bytes.as_slice())
            .map_err(|error| Box::new(error) as Box<dyn std::error::Error>)
    });
    deserialize_time.stop();

    // Update the timings
    invoke_context.timings.serialize_us += serialize_time.as_us();
    invoke_context.timings.create_vm_us += create_vm_time.as_us();
    invoke_context.timings.deserialize_us += deserialize_time.as_us();

    execute_or_deserialize_result
}
