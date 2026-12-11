use std::{cell::{Cell, RefCell}, collections::VecDeque, marker::PhantomData, rc::Rc};

use slab::Slab;

use crate::task_group::TaskScopedRef;

pub(crate) struct GroupRefInfo {
    pub gc_table: TaskGroupGCTable,
    source: usize,
    target: usize,
}

impl GroupRefInfo {
    pub fn new(
        gc_table: TaskGroupGCTable,
        source: usize,
        target: usize,
    ) -> Self {
        gc_table.add_ref(source, target);
        Self {
            gc_table,
            source,
            target,
        }
    }
    pub fn source(&self) -> usize {
        self.source
    }
    pub fn target(&self) -> usize {
        self.target
    }
}

impl Drop for GroupRefInfo {
    fn drop(&mut self) {
        self.gc_table.remove_ref(self.source, self.target);
    }
}

pub(crate) struct RootRefInfo {
    pub gc_table: TaskGroupGCTable,
    target: usize,
}

impl RootRefInfo {
    pub fn new(
        gc_table: TaskGroupGCTable,
        target: usize,
    ) -> Self {
        gc_table.add_root_ref(target);
        Self {
            gc_table,
            target,
        }
    }
    pub fn target(&self) -> usize {
        self.target
    }
}

impl Drop for RootRefInfo {
    fn drop(&mut self) {
        self.gc_table.remove_root_ref(self.target);
    }
}

#[derive(Clone)]
pub(crate) struct TaskGroupGCTable {
    inner: Rc<RefCell<TaskGroupGCTableInner>>,
}

// nodes are sync with execuctor's task_groups.
pub(crate) struct TaskGroupGCTableInner {
    nodes: Slab<TaskGroupGCNode>,
    // record task groups with no ref, let executor delete it later.
    dead_nodes: Vec<usize>,
}

impl TaskGroupGCTable {
    pub fn new() -> Self {
        let inner = TaskGroupGCTableInner {
            nodes: Slab::new(),
            dead_nodes: Vec::new(),
        };
        Self { inner: Rc::new(RefCell::new(inner)) }
    }

    // new node has 0 ref_count
    // callers are expected to call add_ref to it immediately for non-root node 
    pub fn allocate_node(&self, is_root: bool) -> usize {
        self.inner.borrow_mut().nodes.insert(TaskGroupGCNode::new(is_root))
    }

    pub fn take_dead_nodes(&self) -> Vec<usize> {
        std::mem::take(&mut self.inner.borrow_mut().dead_nodes)
    }

    // executor call this after a task group has beed reomved
    pub fn delete_node(&self, tg_id: usize) {
        self.inner.borrow_mut().nodes.remove(tg_id);
    }
    
    pub fn add_ref(&self, source: usize, target: usize) {
        let mut inner = self.inner.borrow_mut();
        let outgoing = &mut inner.nodes[source].outgoing;
        let mut done = false;
        for (index, count) in outgoing.iter_mut() {
            if *index == target {
                *count += 1;
                done = true;
                break;
            }
        }
        if !done {
            outgoing.push((target, 1));
        }
        inner.nodes[target].ref_count += 1;
    }

    pub fn remove_ref(&self, source: usize, target: usize) {
        let mut inner = self.inner.borrow_mut();
        let outgoing = &mut inner.nodes[source].outgoing;
        let mut done = false;
        let mut index_to_delete = None;
        for (index, (ref_target, count)) in outgoing.iter_mut().enumerate() {
            if *ref_target == target {
                *count -= 1;
                done = true;
                if *count == 0 {
                    index_to_delete = Some(index);
                }
                break;
            }
        }
        if !done {
            panic!("ref edge from {source} to {target} not found");
        }
        if let Some(index) = index_to_delete {
            outgoing.swap_remove(index);
        }
        let target_node = &mut inner.nodes[target];
        target_node.ref_count -= 1;
        if target_node.root_count == 0 && target_node.ref_count == 0{
            inner.dead_nodes.push(target);
        } 
    }

    pub fn add_root_ref(&self, target: usize) {
        self.inner.borrow_mut().nodes[target].root_count += 1;
    }

    pub fn remove_root_ref(&self, target: usize) {
        let mut inner = self.inner.borrow_mut();
        let target_node = &mut inner.nodes[target];
        target_node.root_count -= 1;
        if target_node.root_count == 0 && target_node.ref_count == 0{
            inner.dead_nodes.push(target);
        } 
    }

    pub fn mark_sweep(&self) -> Vec<usize> {
        let inner = &mut *self.inner.borrow_mut();
        let mut q = Vec::with_capacity(inner.nodes.len());
        for (index, node) in inner.nodes.iter_mut() {
            node.marked.set(node.root_count > 0);
            if node.root_count > 0 {
                q.push(index);
            }
        }
        let mut i = 0;
        while i < q.len() {
            let node_index = q[i];
            i += 1;
            let node = &inner.nodes[node_index];
            for (target, _) in &node.outgoing {
                let target_node = &inner.nodes[*target];
                if !target_node.marked.get() {
                    target_node.marked.set(true);
                    q.push(*target);
                }
            }
        }
        q.clear();
        for (index, node) in inner.nodes.iter_mut() {
            if !node.marked.get() {
                q.push(index);
            }
        }
        q
    }
}

struct TaskGroupGCNode {
    marked: Cell<bool>,
    // always-run task group count as 1 root initially.
    root_count: u16,
    ref_count: u32,
    outgoing: Vec<(usize, usize)>,
}

impl TaskGroupGCNode {
    pub fn new(is_root: bool) -> Self {
        Self {
            marked: Cell::new(false),
            root_count: if is_root { 1 } else { 0 },
            ref_count: 0,
            outgoing: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{GroupRefInfo, RootRefInfo, TaskGroupGCTable};

    fn assert_unreachable(gc: &TaskGroupGCTable, expected: &[usize]) {
        let mut actual = gc.mark_sweep();
        let mut expected = expected.to_vec();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
    }

    #[test]
    fn marks_only_nodes_reachable_through_outgoing_edges() {
        let gc = TaskGroupGCTable::new();
        let root = gc.allocate_node(false);
        let a = gc.allocate_node(false);
        let b = gc.allocate_node(false);
        let x = gc.allocate_node(false);
        let y = gc.allocate_node(false);
        let _root_ref = RootRefInfo::new(gc.clone(), root);

        // root -> a <-> b, x <-> y, y -> b
        for (source, target) in [(root, a), (a, b), (b, a), (x, y), (y, x), (y, b)] {
            gc.add_ref(source, target);
        }

        assert_unreachable(&gc, &[x, y]);
    }

    #[test]
    fn recomputes_reachability_after_reference_changes() {
        let gc = TaskGroupGCTable::new();
        let root = gc.allocate_node(false);
        let a = gc.allocate_node(false);
        let b = gc.allocate_node(false);
        let _root_ref = RootRefInfo::new(gc.clone(), root);
        let ref_root_a = GroupRefInfo::new(gc.clone(), root, a);

        gc.add_ref(a, b);
        gc.add_ref(b, a);
        assert_unreachable(&gc, &[]);

        drop(ref_root_a);
        assert_unreachable(&gc, &[a, b]);

        let _root_ref_b = RootRefInfo::new(gc.clone(), b);
        assert_unreachable(&gc, &[]);
    }
}