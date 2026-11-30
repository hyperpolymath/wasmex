use crate::{
    async_reply::{submit_error, AsyncReply},
    caller::{CallbackSession, CallerCommand},
    engine::{unwrap_engine_and_ticker, EngineResource},
    store_executor::{InterruptState, StoreExecutor},
};
use rustler::{Atom, NifStruct, ResourceArc, Term};
use std::sync::{atomic::AtomicBool, Arc, Mutex};
use wasmtime::{Engine, Store, StoreLimits, StoreLimitsBuilder};
const DEFAULT_MEMORY_SIZE: usize = 256 * 1024 * 1024;
const DEFAULT_TABLE_ELEMENTS: usize = 100_000;

#[derive(Default, NifStruct)]
#[module = "Wasmex.StoreLimits"]
pub struct ExStoreLimits {
    memory_size: Option<usize>,
    table_elements: Option<usize>,
    instances: Option<usize>,
    tables: Option<usize>,
    memories: Option<usize>,
}

impl ExStoreLimits {
    pub fn to_wasmtime(&self) -> StoreLimits {
        let limits = StoreLimitsBuilder::new()
            .memory_size(self.memory_size.unwrap_or(DEFAULT_MEMORY_SIZE))
            .table_elements(self.table_elements.unwrap_or(DEFAULT_TABLE_ELEMENTS));

        let limits = if let Some(instances) = self.instances {
            limits.instances(instances)
        } else {
            limits
        };

        let limits = if let Some(tables) = self.tables {
            limits.tables(tables)
        } else {
            limits
        };

        let limits = if let Some(memories) = self.memories {
            limits.memories(memories)
        } else {
            limits
        };

        limits.build()
    }
}

pub struct StoreData {
    pub(crate) limits: StoreLimits,
    pub(crate) interrupt_requested: Arc<AtomicBool>,
}

impl InterruptState for StoreData {
    fn interrupt_requested(&self) -> &AtomicBool {
        &self.interrupt_requested
    }
}

pub enum StoreOrCaller {
    Store(StoreExecutor<StoreData>),
    Caller(CallbackSession),
}

pub struct StoreOrCallerResource {
    pub inner: Mutex<StoreOrCaller>,
}

#[rustler::resource_impl()]
impl rustler::Resource for StoreOrCallerResource {}

impl StoreOrCaller {
    pub fn engine(&self) -> &Engine {
        match self {
            StoreOrCaller::Store(store) => store.engine(),
            StoreOrCaller::Caller(session) => session.engine(),
        }
    }
}

impl StoreOrCallerResource {
    pub fn target(&self) -> Result<StoreTarget, rustler::Error> {
        let inner = self.inner.lock().map_err(|error| {
            rustler::Error::Term(Box::new(format!(
                "Could not unlock store resource: {error}"
            )))
        })?;
        match &*inner {
            StoreOrCaller::Store(executor) => Ok(StoreTarget::Executor(executor.clone())),
            StoreOrCaller::Caller(session) => Ok(StoreTarget::Caller(session.clone())),
        }
    }
}

pub enum StoreTarget {
    Executor(StoreExecutor<StoreData>),
    Caller(CallbackSession),
}

#[rustler::nif(name = "store_new")]
pub fn new(
    limits: Option<ExStoreLimits>,
    engine_resource: ResourceArc<EngineResource>,
) -> Result<ResourceArc<StoreOrCallerResource>, rustler::Error> {
    let (engine, ticker) = unwrap_engine_and_ticker(engine_resource)?;
    let limits = limits.unwrap_or_default().to_wasmtime();
    let mut store = Store::new(
        &engine,
        StoreData {
            limits,
            interrupt_requested: Arc::new(AtomicBool::new(false)),
        },
    );
    store.limiter(|state| &mut state.limits);
    let resource = ResourceArc::new(StoreOrCallerResource {
        inner: Mutex::new(StoreOrCaller::Store(StoreExecutor::new_async(
            store, ticker,
        ))),
    });
    Ok(resource)
}

#[rustler::nif(name = "store_or_caller_set_fuel")]
pub fn set_fuel(
    store_or_caller_resource: ResourceArc<StoreOrCallerResource>,
    fuel: u64,
    from: Term,
) -> Result<Atom, rustler::Error> {
    let reply = AsyncReply::new(from)?;
    match store_or_caller_resource.target()? {
        StoreTarget::Executor(executor) => {
            let submit_reply = AsyncReply::new(from)?;
            if let Err(error) = executor.submit(move |mut store| async move {
                match store.set_fuel(fuel) {
                    Ok(()) => reply.send(()),
                    Err(error) => reply.send_error(format!("Could not set fuel: {error}")),
                }
                store
            }) {
                submit_error(submit_reply, error);
            }
        }
        StoreTarget::Caller(session) => {
            if let Err(error) = session.submit(CallerCommand::SetFuel { fuel, reply }) {
                error.reject();
            }
        }
    }
    Ok(crate::atoms::ok())
}

#[rustler::nif(name = "store_or_caller_get_fuel")]
pub fn get_fuel(
    store_or_caller_resource: ResourceArc<StoreOrCallerResource>,
    from: Term,
) -> Result<Atom, rustler::Error> {
    let reply = AsyncReply::new(from)?;
    match store_or_caller_resource.target()? {
        StoreTarget::Executor(executor) => {
            let submit_reply = AsyncReply::new(from)?;
            if let Err(error) = executor.submit(move |store| async move {
                match store.get_fuel() {
                    Ok(fuel) => reply.send(fuel),
                    Err(error) => reply.send_error(format!("Could not get fuel: {error}")),
                }
                store
            }) {
                submit_error(submit_reply, error);
            }
        }
        StoreTarget::Caller(session) => {
            if let Err(error) = session.submit(CallerCommand::GetFuel { reply }) {
                error.reject();
            }
        }
    }
    Ok(crate::atoms::ok())
}
