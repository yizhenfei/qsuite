use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

pub fn evaluate_batch<T: Send, U: Send>(
    jobs: Vec<T>,
    max_concurrency: usize,
    evaluate: impl Fn(T) -> U + Sync,
) -> Vec<U> {
    if jobs.is_empty() {
        return Vec::new();
    }
    let workers = max_concurrency.min(jobs.len()).max(1);
    let next = AtomicUsize::new(0);
    let jobs: Vec<_> = jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
    let mut results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut results = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(job) = jobs.get(index) else {
                            break;
                        };
                        let job = job.lock().expect("job slot").take().expect("unclaimed job");
                        results.push((index, evaluate(job)));
                    }
                    results
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("evaluation worker"))
            .collect::<Vec<_>>()
    });
    results.sort_unstable_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}

#[cfg(test)]
mod batch_tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn worker_pool_bounds_threads_and_returns_results_in_job_order() {
        let jobs: Vec<_> = (0..24).collect();
        for max_concurrency in [1, 2] {
            let threads = Mutex::new(HashSet::new());
            let results = evaluate_batch(jobs.clone(), max_concurrency, |job| {
                threads.lock().unwrap().insert(std::thread::current().id());
                job * job
            });
            assert_eq!(
                results,
                jobs.iter().map(|job| job * job).collect::<Vec<_>>()
            );
            assert!((1..=max_concurrency).contains(&threads.into_inner().unwrap().len()));
        }
    }
}
