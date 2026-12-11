use std::{cell::RefCell, rc::Rc, sync::{Arc, atomic::AtomicBool}};

use concurrent_queue::ConcurrentQueue;
use slab::Slab;

use crate::{IntoTaskGroup, IntoTaskGroupAndContext, gc::TaskGroupGCTable, task_group::{self, TaskGroupLifePhase, TaskGroup, TaskGroupTrait, TaskScopedRef, UnboundHandle, UntypedTaskGroup}};
use crate::context::DyadContext;

pub struct Executor {
    task_groups: Vec<Option<TaskGroupEntry>>,
    shared: ExecutorInfo,
}

impl Executor {
    pub fn new(notifier: impl Fn() + Send + Sync + 'static) -> Self {
        Executor {
            task_groups: Vec::new(),
            shared: ExecutorInfo {
                scheduler: Arc::new(ExecutorScheduler {
                    queue: ConcurrentQueue::unbounded(),
                    notifier: ExecutorNotifier::new(notifier),
                }),
                gc_table: TaskGroupGCTable::new(),
            }
        }
    }

    pub fn add_task_group<TGC>(&mut self, tgc: TGC) -> UnboundHandle<TGC::TG>
    where
        TGC: IntoTaskGroupAndContext,
    {
        let (tg, context) = tgc.into_task_group_and_context();
        let (task_group, handle) = TaskGroup::new_unbound(self.shared.clone(), tg, DyadContext::new(context));
        let tg_id = task_group.id();
        self.add_task_group_inner(Box::new(task_group));
        self.shared.scheduler.schedule_task(tg_id, task_group::INVALID_TASK_INDEX);
        handle
    }

    fn add_task_group_inner(&mut self, task_group: UntypedTaskGroup) {
        let id = task_group.id();
        while id >= self.task_groups.len() {
            self.task_groups.push(None);
        }
        let entry = &mut self.task_groups[id];
        assert!(entry.is_none());
        *entry = Some(TaskGroupEntry {
            task_group,
        });
    }

    pub fn run(&mut self) {
        use std::sync::atomic::Ordering;

        let mut waked_task_groups = Vec::new();
        let mut new_spawned_groups = Vec::new();
        loop {
            while let Ok((task_group_index, task_index)) = self.shared.scheduler.queue.pop() {
                let Some(entry) = self.task_groups[task_group_index].as_mut() else {
                    continue;
                };
                entry.task_group.wake_task(task_index);

                if !waked_task_groups.contains(&task_group_index) {
                    waked_task_groups.push(task_group_index);
                }
            }

            if waked_task_groups.is_empty() {
                self.shared.scheduler.notifier.notifed.store(false, Ordering::Release);

                if self.shared.scheduler.queue.is_empty() {
                    break;
                }

                self.shared.scheduler.notifier.notifed.store(true, Ordering::Release);
                continue;
            }

            for task_group_index in waked_task_groups.drain(..) {
                let entry = self.task_groups[task_group_index].as_mut().unwrap();
                entry.task_group.schedule();
                
                let new_task_groups = entry.task_group.take_new_task_groups();
                if !entry.task_group.is_live() {
                    self.task_groups[task_group_index] = None;
                }
                for new_task_group in new_task_groups {
                    new_spawned_groups.push(new_task_group.id());
                    self.add_task_group_inner(new_task_group);
                };
            }
            if !new_spawned_groups.is_empty() {
                // now waked_task_groups is empty
                // swap them to schedule new spawned task groups
                std::mem::swap(&mut waked_task_groups, &mut new_spawned_groups);
            }
        }

        {
            let tgs = self.shared.gc_table.take_dead_nodes();
            self.drop_task_groups(tgs);
        }
    }

    pub fn task_group_count(&self) -> usize {
        self.task_groups.len()
    }
    
    pub fn is_empty(&self) -> bool {
        // todo: use gc_table info instead
        self.task_groups.iter().all(Option::is_none)
    }

    pub fn gc(&mut self) {
        let tgs = self.shared.gc_table.mark_sweep();
        self.drop_task_groups(tgs);
    }

    pub fn drop_task_groups(&mut self, tgs: Vec<usize>) {
        for tg_id in &tgs {
            self.task_groups[*tg_id].as_mut().unwrap().task_group.set_life_phase(TaskGroupLifePhase::DroppingTasks);
        }
        for tg_id in &tgs {
            self.task_groups[*tg_id].as_mut().unwrap().task_group.drop_tasks();
        }
        // todo: gc unregister and run task group cleanup
    }
}

#[derive(Clone)]
pub(crate) struct ExecutorInfo {
    pub scheduler: Arc<ExecutorScheduler>,
    pub gc_table: TaskGroupGCTable,
}


pub(crate) struct ExecutorScheduler {
    queue: ConcurrentQueue<(usize, usize)>,
    notifier: ExecutorNotifier,
}

impl ExecutorScheduler {
    pub(crate) fn schedule_task(&self, task_group_index: usize, task_index: usize) {
        self.queue.push((task_group_index, task_index)).unwrap();
        self.notifier.notify();
    }
}

struct ExecutorNotifier {
    notifier: Box<dyn Fn() + Send + Sync>,
    notifed: AtomicBool,
}

impl ExecutorNotifier {
    fn new<F>(notifier: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        ExecutorNotifier {
            notifier: Box::new(notifier),
            notifed: AtomicBool::new(false),
        }
    }

    fn notify(&self) {
        if !self.notifed.swap(true, std::sync::atomic::Ordering::AcqRel) {
            (self.notifier)();
        }
    }
}

struct TaskGroupEntry {
    task_group: UntypedTaskGroup,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_runtime() {
        let mut runtime = Executor::new(|| {
            // Notifier logic here
        });

        runtime.run();
    }
}