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
    use std::thread;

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
}
