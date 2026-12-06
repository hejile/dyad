use dyad::{OpaqueHandleTaskGroup, DyadHandle, IntoTaskGroup, IntoTaskGroupAndContext, test_runtime::TestRuntime};

struct AppContext {
    logger: Logger,
    app_state: AppState,
}

impl AppContext {
    fn new() -> Self {
        Self {
            logger: Logger {},
            app_state: AppState {
                title: "test context hierarchy".to_string(),
                version: 1,
            },
        }
    }
}

struct Logger {}

impl Logger {
    fn log(&self, s: &str) {
        print!("{}", s);
    }
}

struct AppState {
    title: String,
    version: u32,
}

struct AppRoot;

fn get_root_task_group() -> impl IntoTaskGroupAndContext {
    let tg = OpaqueHandleTaskGroup {
        state: (),
        context: None,
        first_task: async |dh: &mut DyadHandle<_, AppContext>| {
            dh.spawn_task(async |dh| {
                let context = dh.context();
                context.logger.log(&format!(
                    "{} v{}\n",
                    context.app_state.title, context.app_state.version,
                ));
            });
            dh.spawn_task_group_with_context(m1::get_task_group());
        }
    };
    (tg, AppContext::new())
}

mod m1 {
    use dyad::{ChildDyadContext, OpaqueHandleTaskGroup, DyadHandle, IntoTaskGroup, IntoTaskGroupAndContext, ParentContextHolder};

    use crate::AppContext;
    use std::{cell::RefCell, ops::Deref, rc::Rc, task::Context};

    pub(super) struct Module1Context {
        new_requests: Rc<RefCell<Vec<String>>>,
        parent: ParentContextHolder<AppContext>,
    }

    impl Module1Context {
        pub fn new() -> Self {
            Self {
                new_requests: Default::default(),
                parent: Default::default(),
            }
        }

        pub fn add_request(&self, s: String) {
            self.new_requests.borrow_mut().push(s);
        }
    }

    impl Deref for Module1Context {
        type Target = AppContext;

        fn deref(&self) -> &Self::Target {
            &self.parent
        }
    }

    impl ChildDyadContext for Module1Context {
        type Parent = AppContext;

        fn parent_holder_mut(&mut self) -> &mut ParentContextHolder<Self::Parent> {
            &mut self.parent
        }
    }

    pub fn get_task_group() -> impl IntoTaskGroupAndContext<Context: ChildDyadContext<Parent = AppContext>> {
        let tg = OpaqueHandleTaskGroup {
            state: (),
            context: None,
            first_task: async |dh: &mut DyadHandle<_, Module1Context>| {
                dh.spawn_task(async |dh| {
                    dh.context().logger.log("m1 hello\n");
                });
                dh.spawn_task_group_with_context(m2::get_task_group());
            }
        };
        (tg, Module1Context::new())
    }

    mod m2 {
        use dyad::{ChildDyadContext, OpaqueHandleTaskGroup, DyadHandle, IntoTaskGroup, IntoTaskGroupAndContext, ParentContextHolder};
        use std::{cell::Cell, io::Stderr, ops::Deref, task::Context};

        use super::Module1Context;

        struct Module2Context {
            counter: Cell<usize>,
            parent: ParentContextHolder<Module1Context>,
        }

        impl Module2Context {
            pub(super) fn new() -> Self {
                Self {
                    counter: Cell::new(0),
                    parent: Default::default(),
                }
            }

            pub fn add_counter(&self, n: usize) {
                self.counter.set(self.counter.get() + n)
            }
        }

        impl Deref for Module2Context {
            type Target = Module1Context;

            fn deref(&self) -> &Self::Target {
                &self.parent
            }
        }

        impl ChildDyadContext for Module2Context {
            type Parent = Module1Context;

            fn parent_holder_mut(&mut self) -> &mut ParentContextHolder<Self::Parent> {
                &mut self.parent
            }
        }

        pub(super) struct Module2Root;

        pub fn get_task_group() -> impl IntoTaskGroupAndContext<Context: ChildDyadContext<Parent = Module1Context>> {
            let tg = OpaqueHandleTaskGroup {
                state: (),
                context: None,
                first_task: async |dh: &mut DyadHandle<_, Module2Context>| {
                    let context = dh.context();
                    let parent: &Module1Context = context;
                    parent.add_request(String::from("request from m2"));
                    context.add_counter(1);
                    context.logger.log(&format!(
                        "m2 hello (counter: {})\n",
                        context.counter.get()
                    ));
                }
            };
            (tg, Module2Context::new())
        }
    }
}

pub fn main() {
    let mut rt = TestRuntime::new();
    let root = AppRoot;
    rt.spawn_task_group(get_root_task_group());
    rt.run();
}
