use std::any::Any;
use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::ops::{BitAnd, BitOr, Not};
use std::pin::Pin;
use std::rc::{self, Rc};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use slab::Slab;

use crate::context::DyadContext;
use crate::executor::{ExecutorScheduler, ExecutorInfo};
use crate::gc::{GroupRefInfo, RootRefInfo, TaskGroupGCTable};
use crate::{ChildDyadContext, task_group};

pub const INVALID_TASK_INDEX: usize = usize::MAX;

pub(crate) struct TaskGroup<TG: IntoTaskGroup> {
    tasks: Slab<TaskEntry>,
    shared: Rc<TaskGroupShared<TG>>,
    context: DyadContext<TG::Context>,
    queue: TaskGroupQueue,
}

struct TaskGroupShared<TG: IntoTaskGroup> {
    executor_info: ExecutorInfo,
    task_group_id: usize,
    life_phase: Rc<Cell<TaskGroupLifePhase>>,
    state_changed: Cell<bool>,
    group_waker: Waker,
    in_refcell: RefCell<TaskGroupSharedInRefcell<TG>>,
}

struct TaskGroupSharedInRefcell<TG: IntoTaskGroup> {
    state: TG::State,
    new_tasks: Vec<(
        Pin<Box<dyn Future<Output = ()> + 'static>>,
        Rc<RefCell<usize>>,
    )>,
    new_task_groups: Vec<Box<dyn TaskGroupTrait>>,
    predicates: Vec<Option<fn(&TG::State)->bool>>,
    group_handles: Slab<TaskGroupHandleInfo>,
    group_handle_predicates: Vec<Option<fn(&TG::State)->bool>>,
}

impl<TG: IntoTaskGroup> TaskGroupShared<TG> {
    fn add_task(
        this: &Rc<Self>,
        f: impl for<'a> AsyncFnOnce(&'a mut DyadHandle<TG>) + 'static,
        context: DyadContext<TG::Context>,
    ) {
        let task_group_shared = this.clone();
        let task_index_ref_cell = Rc::new(RefCell::new(0usize));
        let task_index = task_index_ref_cell.clone();
        let task_future = async move {
            let task_index = *task_index.borrow();
            let mut dyad_handle = DyadHandle {
                task_group_shared: &task_group_shared,
                task_index,
                context,
                phantom: PhantomData,
            };
            f(&mut dyad_handle).await;
        };
        this.in_refcell
            .borrow_mut()
            .new_tasks
            .push((Box::pin(task_future), task_index_ref_cell));
    }
}

impl<TG: IntoTaskGroup> TaskGroup<TG> {
    pub fn new(
        executor_info: ExecutorInfo,
        tg: TG,
        context: DyadContext<TG::Context>
    ) -> Self {
        let id = executor_info.gc_table.allocate_node(!TG::SHUTDOWN_ON_LAST_HANDLE_DROP);
        let (state, f) = tg.into_task_group();
        let task_group = TaskGroup::create(executor_info, state, context.clone(), id);
        TaskGroupShared::add_task(&task_group.shared, f, context);
        task_group
    }

    pub fn new_unbound(
        executor_info: ExecutorInfo,
        tg: TG,
        context: DyadContext<TG::Context>
    ) -> (Self, UnboundHandle<TG>) {
        let gc_table = executor_info.gc_table.clone();
        let task_group = Self::new(executor_info, tg, context);
        let id = task_group.id();
        let tmp_handle = TG::new_handle(TaskScopedRef::<'static, TG> {
            task_group_shared: task_group.shared.clone(),
            handle_index: 0, // we don't use this handle, so it's ok to not create real entry in group_handles
            gc_info: GroupRefInfo::new(gc_table, id, id), // self reference ref for temp use
            phantom: PhantomData,
        });
        let handle = tmp_handle.into_unbound();
        (task_group, handle)
    }

    fn create(executor_info: ExecutorInfo, state: TG::State, context: DyadContext<TG::Context>, id: usize) -> Self {
        let group_waker = Waker::from(Arc::new(TaskWaker {
            executor_scheduler: executor_info.scheduler.clone(),
            task_group_id: id,
            task_index: INVALID_TASK_INDEX,
        }));

        TaskGroup {
            tasks: Slab::new(),
            shared: Rc::new(TaskGroupShared {
                executor_info,
                task_group_id: id,
                life_phase: Rc::new(Cell::new(TaskGroupLifePhase::Alive)),
                state_changed: Cell::new(false),
                group_waker,
                in_refcell: RefCell::new(TaskGroupSharedInRefcell {
                    state,
                    new_tasks: Vec::new(),
                    new_task_groups: Vec::new(),
                    predicates: Vec::new(),
                    group_handles: Slab::new(),
                    group_handle_predicates: Vec::new(),
                }),
            }),
            context,
            queue: TaskGroupQueue::new(),
        }
    }

    /// Spawns a task and returns its ID within this group.
    /// The ID remains valid while the task is alive and may be reused after completion.
    fn spawn<F>(&mut self, task: F) -> usize
    where
        F: for<'a> AsyncFnOnce(&'a mut DyadHandle<TG>) + 'static,
    {
        let entry = self.tasks.vacant_entry();
        let task_index = entry.key();
        if task_index == INVALID_TASK_INDEX {
            panic!("task index out of bound");
        }

        let mut shared = self.shared.clone();
        let context = self.context.clone();
        let future = async move {
            let mut dyad_handle = DyadHandle {
                task_group_shared: &mut shared,
                task_index,
                context,
                phantom: PhantomData,
            };
            task(&mut dyad_handle).await;
        };

        let task = Task {
            future: Box::pin(future),
        };

        let waker = Waker::from(Arc::new(TaskWaker {
            executor_scheduler: self.shared.executor_info.scheduler.clone(),
            task_group_id: self.shared.task_group_id,
            task_index,
        }));
        entry.insert(TaskEntry { task, waker });
        task_index
    }
}

pub(crate) trait TaskGroupTrait {
    fn id(&self) -> usize;
    fn schedule(&mut self);
    fn wake_task(&mut self, task_index: usize);
    fn is_live(&self) -> bool;
    fn take_new_task_groups(&mut self) -> Vec<UntypedTaskGroup>;
    fn life_phase(&self) -> TaskGroupLifePhase;
    fn set_life_phase(&mut self,life_phase: TaskGroupLifePhase);
    fn drop_tasks(&mut self);
    fn run_drop_hook(&mut self);
}

impl<TG: IntoTaskGroup> TaskGroupTrait for TaskGroup<TG> {
    fn id(&self) -> usize {
        self.shared.task_group_id
    }

    fn schedule(&mut self) {
        let mut last_chunk_index = None;
        let mut dead_tasks = Vec::new();

        loop {
            dead_tasks.clear();
            let mut shared_ref_mut = self.shared.in_refcell.borrow_mut();
            if !self.shared.state_changed.get() && self.queue.is_empty() && shared_ref_mut.new_tasks.is_empty() {
                break;
            }
            let bitmap_chunk = self.queue.take_bitmap_chunk(last_chunk_index);
            last_chunk_index = Some(bitmap_chunk.chunk_index);
            std::mem::drop(shared_ref_mut);

            for task_index in bitmap_chunk {
                let task_entry = match self.tasks.get_mut(task_index) {
                    None => continue, // task has gone
                    Some(task_entry) => task_entry,
                };
                let mut cx = Context::from_waker(&task_entry.waker);
                match task_entry.task.future.as_mut().poll(&mut cx) {
                    Poll::Pending => {}
                    Poll::Ready(()) => {
                        dead_tasks.push(task_index);
                    }
                }
            }

            let mut shared_ref_mut = self.shared.in_refcell.borrow_mut();
            if self.shared.state_changed.get() {
                for (task_index, predicate) in shared_ref_mut.predicates.iter().enumerate() {
                    if let Some(predicate) = predicate {
                        if predicate(&shared_ref_mut.state) {
                            self.queue.push(task_index);
                        }
                    }
                }
                self.shared.state_changed.set(false);
            }

            for task_index in dead_tasks.drain(..) {
                self.tasks.remove(task_index);
            }

            let mut new_tasks = std::mem::take(&mut shared_ref_mut.new_tasks);
            for (future, task_index_ref_cell) in new_tasks.drain(..) {
                let entry = self.tasks.vacant_entry();
                let task_index = entry.key();
                task_index_ref_cell.replace(task_index);
                let waker = Waker::from(Arc::new(TaskWaker {
                    executor_scheduler: self.shared.executor_info.scheduler.clone(),
                    task_group_id: self.shared.task_group_id,
                    task_index,
                }));
                let task = Task { future };
                entry.insert(TaskEntry { task, waker });
                self.queue.push(task_index);
            }
        }

        // at last check predicates of TaskGroupHandle
        {
            let shared_ref = self.shared.in_refcell.borrow();
            for (handle_index, predicate) in shared_ref.group_handle_predicates.iter().enumerate() {
                if let Some(predicate) = predicate {
                    if predicate(&shared_ref.state) {
                        shared_ref.group_handles[handle_index].waker.wake_by_ref();
                    }
                }
            }
        }
    }

    fn wake_task(&mut self, task_index: usize) {
        if task_index != INVALID_TASK_INDEX {
            self.queue.push(task_index);
        }
    }

    fn is_live(&self) -> bool {
        !self.tasks.is_empty()
    }
    
    fn take_new_task_groups(&mut self) -> Vec<Box<dyn TaskGroupTrait>> {
        std::mem::take(&mut self.shared.in_refcell.borrow_mut().new_task_groups)
    }
    
    fn life_phase(&self) -> TaskGroupLifePhase {
        self.shared.life_phase.get()
    }
    
    fn set_life_phase(&mut self,life_phase: TaskGroupLifePhase) {
        self.shared.life_phase.set(life_phase);
    }
    
    fn drop_tasks(&mut self) {
        {
            let mut shared_ref_mut = self.shared.in_refcell.borrow_mut();
            shared_ref_mut.new_tasks.clear();
        }
        self.tasks.clear();
    }
    
    fn run_drop_hook(&mut self) {
        todo!()
    }    
}

// erase TaskGroup type to store in executor slab
pub(crate) type UntypedTaskGroup = Box<dyn TaskGroupTrait>;

/// Handle passed into tasks to interact with the task group
/// 'task lifetime ensures that the handle does not outlive the task
pub struct DyadHandle<'task, TG: IntoTaskGroup> {
    task_group_shared: &'task Rc<TaskGroupShared<TG>>,
    task_index: usize,
    context: DyadContext<TG::Context>,
    phantom: PhantomData<*mut &'task ()>, // Invariant over 'task
}

impl<'task, TG: IntoTaskGroup> DyadHandle<'task, TG> {
    pub fn spawn_task_group<NTG: IntoTaskGroup<Context = TG::Context>>(
        &mut self,
        tg: NTG
    ) -> NTG::Handle<'task> {
        let executor_info = self.task_group_shared.executor_info.clone();
        let mut task_group = TaskGroup::new(executor_info, tg, self.context.clone());
        let handle = self.create_ref_to(&mut task_group);
        self.task_group_shared.in_refcell.borrow_mut().new_task_groups.push(Box::new(task_group));
        NTG::new_handle(handle)
    }

    pub fn spawn_task_group_with_context<TGC: IntoTaskGroupAndContext>(
        &mut self,
        tgc: TGC,
    ) -> <TGC::TG as IntoTaskGroup>::Handle<'task> 
        where
            TGC::Context: ChildDyadContext<Parent = TG::Context>,
    {
        let (tg, mut c) = tgc.into_task_group_and_context();
        c.parent_holder_mut().set_parent(self.context.clone());
        
        let executor_info = self.task_group_shared.executor_info.clone();
        let mut task_group = TaskGroup::new(executor_info, tg, DyadContext::new(c));
        let handle = self.create_ref_to(&mut task_group);
        self.task_group_shared.in_refcell.borrow_mut().new_task_groups.push(Box::new(task_group));
        <TGC::TG as IntoTaskGroup>::new_handle(handle)
    }

    pub fn spawn_task<F>(&mut self, f: F)
    where
        F: for<'a> AsyncFnOnce(&'a mut DyadHandle<'_, TG>) + 'static,
    {
        TaskGroupShared::add_task(&self.task_group_shared, f, self.context.clone());
    }

    pub fn modify<R, F: FnOnce(&mut TG::State) -> R>(&mut self, f: F) -> R {
        let shared = &mut *self.task_group_shared.in_refcell.borrow_mut();
        let r = f(&mut shared.state);
        self.task_group_shared.state_changed.set(true);
        r
    }

    pub fn modify_with_context<R, F: FnOnce(&mut TG::State, &TG::Context) -> R>(&mut self, f: F) -> R {
        let shared = &mut *self.task_group_shared.in_refcell.borrow_mut();
        let r = f(&mut shared.state, &self.context);
        self.task_group_shared.state_changed.set(true);
        r
    }

    pub fn access<R, F: FnOnce(&TG::State) -> R>(&self, f: F) -> R {
        let shared = self.task_group_shared.in_refcell.borrow();
        f(&shared.state)
    }

    pub fn access_with_context<R, F: FnOnce(&TG::State, &TG::Context) -> R>(&self, f: F) -> R {
        let shared = self.task_group_shared.in_refcell.borrow();
        f(&shared.state, &self.context)
    }

    pub fn context(&self) -> &TG::Context {
        &self.context
    }

    pub async fn wait_until(&mut self, predicate: fn(&TG::State) -> bool) {
        let mut shared = self.task_group_shared.in_refcell.borrow_mut();
        let task_index = self.task_index;
        if shared.predicates.len() <= task_index {
            shared.predicates.resize_with(task_index + 1, || None);
        }
        shared.predicates[task_index] = Some(predicate);
        drop(shared);

        struct WaitUntil<'task, 'a, TG: IntoTaskGroup> {
            handle: &'a mut DyadHandle<'task, TG>,
        }

        impl<'task, 'a, TG: IntoTaskGroup> Future for WaitUntil<'task, 'a, TG> {
            type Output = ();
        
            fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
                let handle = &self.as_mut().handle;
                let task_index = handle.task_index;
                let shared_ref = handle.task_group_shared.in_refcell.borrow();
                let predicate = shared_ref.predicates[task_index].as_ref().unwrap();
                let ready = predicate(&shared_ref.state);
                if ready {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }
        }

        impl<'task, 'a, TG: IntoTaskGroup> Drop for WaitUntil<'task, 'a, TG> {
            fn drop(&mut self) {
                let task_index = self.handle.task_index;
                self.handle.task_group_shared.in_refcell.borrow_mut().predicates[task_index] = None;
            }
        }

        WaitUntil { handle: self }.await;
    }
}

impl<'task, TG: IntoTaskGroup> DyadHandle<'task, TG> {
    fn create_ref_to<NTG: IntoTaskGroup>(&self, tg: &mut TaskGroup<NTG>) -> TaskScopedRef<'task, NTG> {
        let mut shared_mut = tg.shared.in_refcell.borrow_mut();
        let handle_info = TaskGroupHandleInfo { waker: Waker::noop().clone() };
        let handle_index = shared_mut.group_handles.insert(handle_info);
        if handle_index >= shared_mut.group_handle_predicates.len() {
            shared_mut.group_handle_predicates.resize(handle_index + 1, None);
        }

        let source = self.task_group_shared.task_group_id;
        let target = tg.shared.task_group_id;
        let gc_table = tg.shared.executor_info.gc_table.clone();
        std::mem::drop(shared_mut);

        TaskScopedRef {
            task_group_shared: tg.shared.clone(),
            handle_index,
            gc_info: GroupRefInfo::new(gc_table, source, target),
            phantom: self.phantom,
        }
    }
}

pub struct TaskEntry {
    task: Task,
    waker: Waker,
}

pub struct Task {
    future: Pin<Box<dyn Future<Output = ()>>>,
}

struct TaskWaker {
    executor_scheduler: Arc<ExecutorScheduler>,
    task_group_id: usize,
    task_index: usize,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.executor_scheduler
            .schedule_task(self.task_group_id, self.task_index);
    }
}

// optimize for small task groups
enum TaskGroupQueue {
    // Bitmap: each bit represents whether task[i] is ready
    // Supports up to 64 tasks per group
    Bitmap(u64),
    // For >64 tasks: Vec of 64-bit chunks + count of set bits
    // we expect most task groups to be small, so this is less common and so performance is not a concern
    Large(Vec<u64>, usize),
}

impl TaskGroupQueue {
    pub fn new() -> Self {
        TaskGroupQueue::Bitmap(0)
    }

    pub fn push(&mut self, task_index: usize) {
        match self {
            TaskGroupQueue::Bitmap(map) => {
                if task_index < 64 {
                    *map |= 1u64 << task_index;
                } else {
                    // Upgrade to Large when needed
                    let mut chunks = vec![0u64; task_index / 64 + 1];
                    chunks[0] = *map;
                    let count = map.count_ones() as usize;
                    let chunk_idx = task_index / 64;
                    let bit_idx = task_index % 64;
                    chunks[chunk_idx] |= 1u64 << bit_idx;
                    *self = TaskGroupQueue::Large(chunks, count + 1);
                }
            }
            TaskGroupQueue::Large(chunks, count) => {
                let chunk_idx = task_index as usize / 64;
                let bit_idx = task_index % 64;

                // Grow if needed
                if chunk_idx >= chunks.len() {
                    chunks.resize(chunk_idx + 1, 0);
                }

                let was_set = chunks[chunk_idx] & (1u64 << bit_idx) != 0;
                chunks[chunk_idx] |= 1u64 << bit_idx;
                if !was_set {
                    *count += 1;
                }
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            TaskGroupQueue::Bitmap(map) => *map == 0,
            TaskGroupQueue::Large(_, count) => *count == 0,
        }
    }

    pub fn take_bitmap_chunk(&mut self, last_chunk_index: Option<usize>) -> BitmapIter {
        match self {
            TaskGroupQueue::Bitmap(map) => {
                let value = *map;
                *map = 0;
                BitmapIter {
                    bitmap: value,
                    chunk_index: 0,
                }
            }
            TaskGroupQueue::Large(chunks, count) => {
                if *count == 0 {
                    return BitmapIter {
                        bitmap: 0,
                        chunk_index: 0,
                    };
                }
                let last_chunk_index = last_chunk_index.unwrap_or(chunks.len() - 1);
                let chunks_len = chunks.len();
                let (s1, s2) = chunks.split_at_mut(last_chunk_index + 1);
                let iter = s2.into_iter().chain(s1.into_iter());
                for (i, chunk) in iter.enumerate() {
                    let actual_chunk_index = (last_chunk_index + 1 + i) % chunks_len;
                    let value = *chunk;
                    if value != 0 {
                        *chunk = 0;
                        let ones = value.count_ones();
                        *count -= ones as usize;
                        return BitmapIter {
                            bitmap: value,
                            chunk_index: actual_chunk_index,
                        };
                    }
                }
                unreachable!()
            }
        }
    }
}

struct BitmapIter {
    bitmap: u64,
    chunk_index: usize,
}

impl Iterator for BitmapIter {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        if self.bitmap == 0 {
            return None;
        }
        let index = self.bitmap.trailing_zeros() as usize;
        self.bitmap &= !(1 << index);
        Some(index + self.chunk_index * 64)
    }
}

pub trait IntoTaskGroup: 'static + Sized {
    type State: 'static;
    type Context: 'static;
    type Handle<'task>: TaskScopedHandle<'task, TG = Self>;
    type HandleResidue: 'static;

    const SHUTDOWN_ON_LAST_HANDLE_DROP: bool;
    
    fn into_task_group(
        self
    ) -> (
        Self::State,
        impl for<'a> AsyncFnOnce(&'a mut DyadHandle<Self>) + 'static
    );

    fn new_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
    ) -> Self::Handle<'task>;

    fn split_handle<'task>(
        handle: Self::Handle<'task>,
    ) -> (OpaqueTaskScopedRef<'task, Self>, Self::HandleResidue);

    fn rebuild_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
        residue: Self::HandleResidue,
    ) -> Self::Handle<'task>;
}

pub trait TaskScopedHandle<'task> where Self: Sized {
    type TG: IntoTaskGroup<Handle<'task> = Self>;

    fn into_group_scoped(self) -> GroupScopedHandle<Self::TG> {
        let (opaque_ref, residue) = Self::TG::split_handle(self);
        GroupScopedHandle {
            group_scoped_ref: opaque_ref.0.into_group_scoped(),
            residue
        }
    }

    fn into_unbound(self) -> UnboundHandle<Self::TG> {
        let (opaque_ref, residue) = Self::TG::split_handle(self);
        UnboundHandle {
            unbound_ref: opaque_ref.0.into_unbound(),
            residue
        }
    }
}

pub struct GroupScopedHandle<TG: IntoTaskGroup> {
    group_scoped_ref: GroupScopedRef<TG>,
    residue: TG::HandleResidue,
}

pub struct UnboundHandle<TG: IntoTaskGroup> {
    unbound_ref: UnboundRef<TG>,
    residue: TG::HandleResidue,
}


#[must_use]
pub struct TaskScopedRef<'task, TG: IntoTaskGroup> {
    task_group_shared: Rc<TaskGroupShared<TG>>,
    handle_index: usize,
    gc_info: GroupRefInfo,
    phantom: PhantomData<*mut &'task ()>,
}

struct TaskGroupHandleInfo {
    waker: Waker,
}

impl<'task, TG: IntoTaskGroup> TaskScopedRef<'task, TG> {
    pub fn access<R, F: FnOnce(&TG::State) -> R>(&self, f: F) -> R {
        let shared = self.task_group_shared.in_refcell.borrow();
        f(&shared.state)
    }
    pub fn modify<R, F: FnOnce(&mut TG::State) -> R>(&mut self, f: F) -> R {
        let shared = &mut *self.task_group_shared.in_refcell.borrow_mut();
        let r = f(&mut shared.state);
        self.task_group_shared.state_changed.set(true);
        self.task_group_shared.group_waker.wake_by_ref();
        r
    }
    pub async fn wait_until(&mut self, predicate: fn(&TG::State) -> bool) {
        {
            let waker = poll_fn(|cx| Poll::Ready(cx.waker().clone())).await;
            let mut shared = self.task_group_shared.in_refcell.borrow_mut();
            shared.group_handles[self.handle_index].waker = waker;
            shared.group_handle_predicates[self.handle_index] = Some(predicate);
        }

        struct WaitUntil<'a, 'task, TG: IntoTaskGroup> {
            handle: &'a mut TaskScopedRef<'task, TG>,
        }

        impl<'a, 'task, TG: IntoTaskGroup> Future for WaitUntil<'a, 'task, TG> {
            type Output = ();
        
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                let self_mut = self.as_mut();
                let handle = &self_mut.handle;
                let mut shared_mut_ref = handle.task_group_shared.in_refcell.borrow_mut();
                let predicate = shared_mut_ref.group_handle_predicates[handle.handle_index].as_ref().unwrap();
                let ready = predicate(&shared_mut_ref.state);
                if ready {
                    Poll::Ready(())
                } else {
                    shared_mut_ref.group_handles[handle.handle_index].waker.clone_from(cx.waker());
                    Poll::Pending
                }
            }
        }

        impl<'a, 'task, TG: IntoTaskGroup> Drop for WaitUntil<'a, 'task, TG> {
            fn drop(&mut self) {
                let mut shared_ref_mut = self.handle.task_group_shared.in_refcell.borrow_mut();
                shared_ref_mut.group_handle_predicates[self.handle.handle_index] = None;
            }
        }

        WaitUntil { handle: self }.await;
    }

    pub fn into_group_scoped(self) -> GroupScopedRef<TG> {
        GroupScopedRef {
            task_group_shared: Rc::downgrade(&self.task_group_shared),
            handle_index: self.handle_index,
            gc_info: self.gc_info,
        }
    }

    pub fn into_unbound(self) -> UnboundRef<TG> {
        UnboundRef {
            task_group_shared: self.task_group_shared,
            handle_index: self.handle_index,
            gc_info: RootRefInfo::new(
                self.gc_info.gc_table.clone(),
                self.gc_info.target(),
            ),
        }
    }
}

pub struct OpaqueTaskScopedRef<'task, TG: IntoTaskGroup>(TaskScopedRef<'task, TG>);

impl<'task, TG: IntoTaskGroup> From<TaskScopedRef<'task, TG>> for OpaqueTaskScopedRef<'task, TG> {
    fn from(value: TaskScopedRef<'task, TG>) -> Self {
        Self(value)
    }
}

struct GroupScopedRef<TG: IntoTaskGroup> {
    // use Weak to prevent TaskGroupShareds of circular referenced task groups living forever.
    task_group_shared: rc::Weak<TaskGroupShared<TG>>,
    handle_index: usize,
    gc_info: GroupRefInfo,
}

impl<TG: IntoTaskGroup> GroupScopedRef<TG> {
    pub fn bind_to_task<'task, C>(self, dh: &DyadHandle<'task, TG>) -> TaskScopedRef<'task, TG>{
        if dh.task_group_shared.task_group_id != self.gc_info.source() {
            panic!("GroupScopedRef can only bind in same task group")
        }
        TaskScopedRef {
            task_group_shared: self.task_group_shared.upgrade().unwrap(),
            handle_index: self.handle_index,
            gc_info: self.gc_info,
            phantom: dh.phantom,
        }
    }
}

struct UnboundRef<TG: IntoTaskGroup> {
    task_group_shared: Rc<TaskGroupShared<TG>>,
    handle_index: usize,
    gc_info: RootRefInfo,
}

impl<TG: IntoTaskGroup> UnboundRef<TG> {
    pub fn bind_to_task<'task, C>(self, dh: &DyadHandle<'task, TG>) -> TaskScopedRef<'task, TG>{
        let source = dh.task_group_shared.task_group_id;
        let gc_info = GroupRefInfo::new(
            self.gc_info.gc_table.clone(),
            source,
            self.gc_info.target(),
        );
        TaskScopedRef {
            task_group_shared: self.task_group_shared,
            handle_index: self.handle_index,
            gc_info: gc_info,
            phantom: dh.phantom,
        }
    }
}

pub struct OpaqueHandleTaskGroup<S: 'static, C: 'static> {
    pub state: S,
    pub context: Option<C>,
    pub first_task: Box<
        dyn for<'a> FnOnce(
            &'a mut DyadHandle<Self>,
        ) -> Pin<Box<dyn Future<Output = ()> + 'a>>
            + 'static,
    >,
}

impl<S: 'static, C: 'static> OpaqueHandleTaskGroup<S, C> {
    pub fn new(state: S, first_task: impl AsyncFnOnce(&mut DyadHandle<Self>) + 'static) -> Self {
        Self {
            state,
            context: None,
            first_task: Box::new(move |dh| Box::pin(first_task(dh))),
        }
    }
}

impl<S: 'static, C: 'static> IntoTaskGroup for OpaqueHandleTaskGroup<S, C>
{
    type State = S;
    type Context = C;
    type Handle<'task> = OpaqueHandle<'task, Self>;
    type HandleResidue = ();
    
    const SHUTDOWN_ON_LAST_HANDLE_DROP: bool = false;
    
    fn into_task_group(self) -> (S, impl for<'a> AsyncFnOnce(&'a mut DyadHandle<Self>) + 'static) {
        (self.state, async |dh| (self.first_task)(dh).await)
    }
    
    fn new_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
    ) -> Self::Handle<'task> {
        OpaqueHandle(reference)
    }
    
    fn split_handle<'task>(
        handle: Self::Handle<'task>,
    ) -> (OpaqueTaskScopedRef<'task, Self>, Self::HandleResidue) {
        (handle.into(), ())
    }
    
    fn rebuild_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
        _residue: Self::HandleResidue,
    ) -> Self::Handle<'task> {
        OpaqueHandle(reference)
    }
    
}

pub struct DirectHandleTaskGroup<S: 'static, C: 'static> {
    pub state: S,
    pub context: Option<C>,
    pub first_task: Box<
        dyn for<'a> FnOnce(
            &'a mut DyadHandle<Self>,
        ) -> Pin<Box<dyn Future<Output = ()> + 'a>>
            + 'static,
    >,
}

impl<S: 'static, C: 'static> IntoTaskGroup for DirectHandleTaskGroup<S, C>
{
    type State = S;
    type Context = C;
    type Handle<'task> = TaskScopedRef<'task, Self>;
    type HandleResidue = ();
    
    const SHUTDOWN_ON_LAST_HANDLE_DROP: bool = false;
    
    fn into_task_group(self) -> (S, impl for<'a> AsyncFnOnce(&'a mut DyadHandle<Self>) + 'static) {
        (self.state, async |dh| (self.first_task)(dh).await)
    }
    
    fn new_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
    ) -> Self::Handle<'task> {
        reference
    }
    
    fn split_handle<'task>(
        handle: Self::Handle<'task>,
    ) -> (OpaqueTaskScopedRef<'task, Self>, Self::HandleResidue) {
        (handle.into(), ())
    }
    
    fn rebuild_handle<'task>(
        reference: TaskScopedRef<'task, Self>,
        _residue: Self::HandleResidue,
    ) -> Self::Handle<'task> {
        reference
    }
    
}

pub trait IntoTaskGroupAndContext {
    type TG: IntoTaskGroup<Context = Self::Context>;
    type Context: 'static;

    fn into_task_group_and_context(self) -> (Self::TG, Self::Context);
}

impl<TG: IntoTaskGroup> IntoTaskGroupAndContext for (TG, TG::Context)
{
    type TG = TG;
    type Context = TG::Context;

    fn into_task_group_and_context(self) -> (Self::TG, Self::Context) {
        self
    }
}

pub struct OpaqueHandle<'task, TG: IntoTaskGroup>(TaskScopedRef<'task, TG>);


impl<'task, TG: IntoTaskGroup<Handle<'task> = Self>> TaskScopedHandle<'task> for OpaqueHandle<'task, TG> {
    type TG = TG;
}

impl<'task, TG: IntoTaskGroup> From<OpaqueHandle<'task, TG>> for OpaqueTaskScopedRef<'task, TG> {
    fn from(value: OpaqueHandle<'task, TG>) -> Self {
        Self(value.0)
    }
}

impl<'task, TG: IntoTaskGroup<Handle<'task> = Self>> TaskScopedHandle<'task> for TaskScopedRef<'task, TG> {
    type TG = TG;
}

#[derive(Clone, Copy)]
pub enum TaskGroupLifePhase {
    Alive,
    DroppingTasks,
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_runtime::{sleep_cycles, TestRuntime};

    #[test]
    fn test_task_group_queue() {
        let mut queue = TaskGroupQueue::new();
        queue.push(1);
        queue.push(2);
        queue.push(3);
        queue.push(1); // duplicate push

        let values: Vec<usize> = queue.take_bitmap_chunk(None).collect();
        assert_eq!(values, [1, 2, 3]);

        for i in 0..256 {
            queue.push(i);
        }
        assert!(!queue.is_empty());
        let values: Vec<usize> = queue.take_bitmap_chunk(Some(0)).collect();
        assert_eq!(values, (64..128).collect::<Vec<usize>>());
        let values: Vec<usize> = queue.take_bitmap_chunk(Some(1)).collect();
        assert_eq!(values, (128..192).collect::<Vec<usize>>());
        let values: Vec<usize> = queue.take_bitmap_chunk(Some(2)).collect();
        assert_eq!(values, (192..256).collect::<Vec<usize>>());
        let values: Vec<usize> = queue.take_bitmap_chunk(None).collect();
        assert_eq!(values, (0..64).collect::<Vec<usize>>());
        assert!(queue.is_empty());
    }

    #[test]
    fn test_basic_task_group1() {
        let mut runtime = TestRuntime::new();

        struct SharedState {
            counter: usize,
            threshold: usize,
        }

        impl SharedState {
            fn new() -> Self {
                Self {
                    counter: 0,
                    threshold: 0,
                }
            }
        }

        let tg = OpaqueHandleTaskGroup::new(
            SharedState::new(),
            async |dh: &mut DyadHandle<_>| {
                dh.modify(|s| s.threshold = 5);
                dh.spawn_task(async move |dh| {
                    for _ in 0..10 {
                        sleep_cycles(1).await;
                        dh.modify(|s| s.counter += 1);
                    }
                });
                dh.wait_until(|s| s.counter >= s.threshold).await;
                println!("Predicate satisfied: counter >= 5");
            }
        );

        runtime.executor.add_task_group((tg, ()));
        runtime.run();
    }

    #[test]
    fn test_hello() {
        let mut runtime = TestRuntime::new();

        struct HelloState {
            counter: usize,
        }

        struct HelloHandle<'task> {
            raw: TaskScopedRef<'task, Hello>,
        }

        impl<'task> HelloHandle<'task> {
            pub fn add_counter(&mut self) {
                self.raw.modify(|s| s.counter += 1);
            }
        }

        impl<'task> TaskScopedHandle<'task> for HelloHandle<'task> {
            type TG = Hello;
        }

        struct Hello;

        impl IntoTaskGroup for Hello {
            type State = HelloState;
        
            type Context = ();
        
            type Handle<'task> = HelloHandle<'task>;
        
            type HandleResidue = ();
        
            const SHUTDOWN_ON_LAST_HANDLE_DROP: bool = true;
        
            fn into_task_group(
                self
            ) -> (
                Self::State,
                impl for<'a> AsyncFnOnce(&'a mut DyadHandle<Self>) + 'static
            ) {
                (HelloState { counter: 0 }, async |dh| {
                    let mut counter = 0;
                    println!("hello {counter}");
                    let mut cycles = 0;
                    loop {
                        sleep_cycles(5).await;
                        let new_counter = dh.access(|s| s.counter);
                        if new_counter != counter {
                            counter = new_counter;
                            println!("hello {counter}");
                        }
                        cycles += 1;
                        if cycles > 20 {
                            break;
                        }
                    }
                })
            }
        
            fn new_handle<'task>(
                reference: TaskScopedRef<'task, Self>,
            ) -> Self::Handle<'task> {
                HelloHandle {
                    raw: reference,
                }
            }
        
            fn split_handle<'task>(
                handle: Self::Handle<'task>,
            ) -> (OpaqueTaskScopedRef<'task, Self>, Self::HandleResidue) {
                (handle.raw.into(), ())
            }
        
            fn rebuild_handle<'task>(
                reference: TaskScopedRef<'task, Self>,
                _residue: Self::HandleResidue,
            ) -> Self::Handle<'task> {
                Self::new_handle(reference)
            }
        }

        let tg = OpaqueHandleTaskGroup::new(
            (),
            async |dh: &mut DyadHandle<_>| {
                let mut hello = dh.spawn_task_group(Hello);
                hello.add_counter();
            }
        );

        runtime.executor.add_task_group((tg, ()));
        runtime.run();
    }
}
