use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const LOCAL_QUEUE_CAPACITY: usize = 256;

/// Fixed capacity, worker-owned local queue that pops tasks in LIFO order and overflows into [Inject].
pub(crate) struct Local<T> {
    queue: Arc<Mutex<VecDeque<T>>>,
}

impl<T> Local<T> {
    /// Pops the most recently pushed task from the back of the queue (LIFO).
    pub(crate) fn pop(&self) -> Option<T> {
        let mut queue = self
            .queue
            .lock()
            .expect("failed to acquire local queue lock");
        queue.pop_back()
    }

    /// Pushes a task to the back of the queue (LIFO).
    /// If full, drains the oldest half plus the incoming task into [Inject].
    pub(crate) fn push_back_or_overflow(&self, item: T, inject: &Inject<T>) {
        let mut queue = self
            .queue
            .lock()
            .expect("failed to acquire local queue lock");

        if queue.len() < LOCAL_QUEUE_CAPACITY {
            queue.push_back(item);
        } else {
            let mut drain = queue.drain(..LOCAL_QUEUE_CAPACITY / 2).collect::<Vec<_>>();
            drop(queue);
            drain.push(item);
            inject.push_batch(drain);
        }
    }
}

/// Shared handle to a worker's [Local] queue that allows sibling workers to steal tasks in FIFO order.
pub(crate) struct Steal<T> {
    queue: Arc<Mutex<VecDeque<T>>>,
}

impl<T> Steal<T> {
    /// Checks if the queue is empty.
    pub(crate) fn is_empty(&self) -> bool {
        let queue = self
            .queue
            .lock()
            .expect("failed to acquire local queue lock during steal");
        queue.is_empty()
    }

    /// Steals half of the tasks from this queue in FIFO order into `dst`, returning the first stolen task.
    pub(crate) fn steal_into(&self, dst: &Local<T>) -> Option<T> {
        // Prevents steal from own queue
        if Arc::ptr_eq(&self.queue, &dst.queue) {
            return None;
        }

        {
            let dst_queue = dst
                .queue
                .lock()
                .expect("failed to acquire target local queue during steal");

            // Ensure dst has enough capacity to steal task
            if dst_queue.len() > LOCAL_QUEUE_CAPACITY / 2 {
                return None;
            }
        }

        let (first, rest) = {
            let mut queue = self
                .queue
                .lock()
                .expect("failed to acquire local queue lock during steal");
            let steal_size = (queue.len() / 2).max(1);
            let first = queue.pop_front()?;
            let rest = queue.drain(..steal_size - 1).collect::<Vec<_>>();
            (first, rest)
        };

        if !rest.is_empty() {
            let mut dst_queue = dst
                .queue
                .lock()
                .expect("failed to acquire target local queue during steal");
            for item in rest {
                dst_queue.push_back(item);
            }
        }
        Some(first)
    }
}

impl<T> Clone for Steal<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
        }
    }
}

/// Creates a worker-owned [Local] queue and [Steal] queue to allow other worker threads to steal tasks.
pub(crate) fn worker_queue<T>() -> (Local<T>, Steal<T>) {
    let queue = Arc::new(Mutex::new(VecDeque::with_capacity(LOCAL_QUEUE_CAPACITY)));

    let local_queue = Local {
        queue: queue.clone(),
    };
    let steal_queue = Steal { queue };
    (local_queue, steal_queue)
}

/// Global injection queue for tasks submitted from outside worker threads or overflowed from [Local] queues.
pub(crate) struct Inject<T> {
    queue: Mutex<VecDeque<T>>,
}

impl<T> Inject<T> {
    pub(crate) fn new() -> Self {
        Inject {
            queue: Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn push(&self, item: T) {
        let mut guard = self
            .queue
            .lock()
            .expect("failed to acquire global injection queue lock");

        guard.push_back(item);
    }

    pub(crate) fn push_batch(&self, iter: impl IntoIterator<Item = T>) {
        let mut guard = self
            .queue
            .lock()
            .expect("failed to acquire global injection queue lock");

        for item in iter {
            guard.push_back(item);
        }
    }

    pub(crate) fn pop(&self) -> Option<T> {
        let mut guard = self
            .queue
            .lock()
            .expect("failed to acquire global injection queue lock");
        guard.pop_front()
    }

    pub(crate) fn is_empty(&self) -> bool {
        let guard = self
            .queue
            .lock()
            .expect("failed to acquire global injection queue lock");
        guard.is_empty()
    }
}

#[cfg(test)]
mod queue_test {
    use std::{sync::Barrier, thread};

    use ntest::timeout;

    use super::*;

    #[test]
    fn empty_inject_queue() {
        let inject = Inject::<i32>::new();

        assert!(inject.is_empty());
        assert!(inject.pop().is_none());

        inject.push_batch([]);

        assert!(inject.is_empty());
        assert!(inject.pop().is_none());
    }

    #[test]
    fn inject_queue_push_pop() {
        let inject = Inject::<i32>::new();
        inject.push(1);
        inject.push_batch([2, 3]);

        assert!(!inject.is_empty());
        assert_eq!(inject.pop().unwrap(), 1);
        assert_eq!(inject.pop().unwrap(), 2);
        assert_eq!(inject.pop().unwrap(), 3);
        assert!(inject.is_empty());
        assert!(inject.pop().is_none());

        inject.push_batch([3, 2]);
        inject.push(1);

        assert!(!inject.is_empty());
        assert_eq!(inject.pop().unwrap(), 3);
        assert_eq!(inject.pop().unwrap(), 2);
        assert_eq!(inject.pop().unwrap(), 1);
        assert!(inject.is_empty());
        assert!(inject.pop().is_none());
    }

    #[test]
    fn inject_queue_concurrent_push_pop() {
        let inject = Arc::new(Inject::<Arc<i32>>::new());

        let inject_1 = inject.clone();
        let inject_2 = inject.clone();

        let handle1 = thread::spawn(move || {
            for _ in 0..5 {
                inject_1.push(Arc::new(1));
            }
        });
        let handle2 = thread::spawn(move || {
            for _ in 0..5 {
                inject_2.push_batch([Arc::new(1), Arc::new(1)]);
            }
        });

        handle1.join().unwrap();
        handle2.join().unwrap();
        let mut count = 0;

        while inject.pop().is_some() {
            count += 1;
        }
        assert_eq!(count, 15);
    }

    #[test]
    fn create_worker_queue() {
        let (local_queue, steal_queue) = worker_queue::<i32>();
        let cloned_steal = steal_queue.clone();

        assert!(Arc::ptr_eq(&local_queue.queue, &steal_queue.queue));
        assert!(Arc::ptr_eq(&local_queue.queue, &cloned_steal.queue));

        let queue = local_queue.queue.lock().unwrap();
        assert!(queue.capacity() >= LOCAL_QUEUE_CAPACITY);
        assert!(queue.is_empty());
        drop(queue);

        let queue = steal_queue.queue.lock().unwrap();
        assert!(queue.capacity() >= LOCAL_QUEUE_CAPACITY);
        assert!(queue.is_empty());
        drop(queue);
    }

    #[test]
    fn local_queue_pop_empty_queue() {
        let (local_queue, _) = worker_queue::<i32>();

        let item = local_queue.pop();

        assert_eq!(item, None);
    }

    #[test]
    fn local_queue_push_pop_queue() {
        let (local_queue, _) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        local_queue.push_back_or_overflow(1, &inject_queue);
        local_queue.push_back_or_overflow(2, &inject_queue);
        assert!(inject_queue.is_empty());

        let item = local_queue.pop();
        assert_eq!(item, Some(2));
        let item = local_queue.pop();
        assert_eq!(item, Some(1));
        let item = local_queue.pop();
        assert_eq!(item, None);
    }

    #[test]
    fn local_queue_push_overflow() {
        let (local_queue, _) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        for i in 0..LOCAL_QUEUE_CAPACITY {
            local_queue.push_back_or_overflow(i as i32, &inject_queue);
        }
        assert!(inject_queue.is_empty());
        local_queue.push_back_or_overflow(LOCAL_QUEUE_CAPACITY as i32, &inject_queue);
        assert!(!inject_queue.is_empty());
        local_queue.push_back_or_overflow((LOCAL_QUEUE_CAPACITY + 1) as i32, &inject_queue);

        {
            let mut data: Vec<i32> = (0..LOCAL_QUEUE_CAPACITY / 2).map(|i| i as i32).collect();
            data.push(LOCAL_QUEUE_CAPACITY as i32);

            let mut inject_data: Vec<i32> = Vec::new();
            for _ in 0..=LOCAL_QUEUE_CAPACITY / 2 {
                inject_data.push(inject_queue.pop().unwrap());
            }
            assert_eq!(inject_data, data);
            assert_eq!(None, inject_queue.pop());
        }

        {
            let mut data: Vec<i32> = (LOCAL_QUEUE_CAPACITY / 2..LOCAL_QUEUE_CAPACITY)
                .map(|i| i as i32)
                .collect();
            data.push((LOCAL_QUEUE_CAPACITY + 1) as i32);
            data.reverse();

            let mut local_data: Vec<i32> = Vec::new();
            for _ in 0..=LOCAL_QUEUE_CAPACITY / 2 {
                local_data.push(local_queue.pop().unwrap());
            }

            assert_eq!(local_data, data);
            assert_eq!(None, local_queue.pop());
        }
    }

    #[test]
    fn steal_queue_is_empty() {
        let (local_queue, steal_queue) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        assert!(steal_queue.is_empty());

        local_queue.push_back_or_overflow(1, &inject_queue);

        assert!(!steal_queue.is_empty());
        assert_eq!(Some(1), local_queue.pop());
        assert!(steal_queue.is_empty());
    }

    #[test]
    fn steal_queue_steal_skip_own_queue() {
        let (local_queue, steal_queue) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        local_queue.push_back_or_overflow(1, &inject_queue);

        assert_eq!(None, steal_queue.steal_into(&local_queue));
        assert_eq!(Some(1), local_queue.pop());
    }

    #[test]
    fn steal_queue_steal_skip_insufficient_capacity() {
        let (local_queue_1, steal_queue_1) = worker_queue::<i32>();
        let (local_queue_2, steal_queue_2) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        for i in 0..=LOCAL_QUEUE_CAPACITY / 2 + 1 {
            local_queue_1.push_back_or_overflow(i as i32, &inject_queue);
        }
        assert!(!steal_queue_1.is_empty());
        local_queue_2.push_back_or_overflow(1, &inject_queue);
        assert!(!steal_queue_2.is_empty());

        assert_eq!(None, steal_queue_2.steal_into(&local_queue_1));
        assert_eq!(Some(1), local_queue_2.pop());
    }

    #[test]
    fn steal_queue_steal_other_queue_tasks() {
        let (local_queue_1, steal_queue_1) = worker_queue::<i32>();
        let (local_queue_2, steal_queue_2) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        for i in 0..5 {
            local_queue_1.push_back_or_overflow(i, &inject_queue);
        }
        for i in 5..10 {
            local_queue_2.push_back_or_overflow(i, &inject_queue);
        }
        assert!(!steal_queue_1.is_empty());
        assert!(!steal_queue_2.is_empty());

        let first_item = steal_queue_1.steal_into(&local_queue_2);

        assert_eq!(Some(0), first_item);

        for i in (2..5).rev() {
            assert_eq!(Some(i), local_queue_1.pop());
        }
        assert_eq!(None, local_queue_1.pop());
        assert!(steal_queue_1.is_empty());

        assert_eq!(Some(1), local_queue_2.pop());
        for i in (5..10).rev() {
            assert_eq!(Some(i), local_queue_2.pop());
        }
        assert_eq!(None, local_queue_2.pop());
        assert!(steal_queue_2.is_empty());
    }

    #[test]
    fn steal_queue_steal_into_empty_local() {
        let (local_queue_1, steal_queue_1) = worker_queue::<i32>();
        let (local_queue_2, steal_queue_2) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        local_queue_1.push_back_or_overflow(0, &inject_queue);
        assert!(!steal_queue_1.is_empty());

        assert_eq!(Some(0), steal_queue_1.steal_into(&local_queue_2));
        assert!(steal_queue_1.is_empty());
        assert_eq!(None, steal_queue_1.steal_into(&local_queue_2));
        assert!(steal_queue_2.is_empty());
    }

    #[test]
    #[timeout(1000)]
    fn steal_queue_steal_concurrently() {
        let (local_queue_1, steal_queue_1) = worker_queue::<i32>();
        let (local_queue_2, steal_queue_2) = worker_queue::<i32>();
        let inject_queue = Inject::new();

        for i in 0..100 {
            local_queue_1.push_back_or_overflow(i, &inject_queue);
        }
        for i in 100..200 {
            local_queue_2.push_back_or_overflow(i, &inject_queue);
        }

        let barrier = Arc::new(Barrier::new(2));
        let barrier_clone = barrier.clone();

        let handler =
            |barrier: Arc<Barrier>, steal_other: Steal<i32>, local_own: Local<i32>| -> Vec<i32> {
                let mut local_buffer: Vec<i32> = Vec::new();
                barrier.wait();
                while let Some(task) = steal_other.steal_into(&local_own).or_else(|| local_own.pop()) {
                    local_buffer.push(task);
                }
                local_buffer
            };

        let handle1 = thread::spawn(move || handler(barrier_clone, steal_queue_2, local_queue_1));
        let handle2 = thread::spawn(move || handler(barrier, steal_queue_1, local_queue_2));

        let mut output = handle1.join().unwrap();
        output.extend(handle2.join().unwrap());
        output.sort_unstable();

        assert_eq!(Vec::from_iter(0..200), output);
    }
}
