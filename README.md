## Syncronization Primitives

### ThreadPool:

pthread_mutex_t lock: Protects the job queue and thread pool state variables (jobs.size, active, stop).   

pthread_cond_t cond: Used for signaling between threads when jobs are available or when all work is complete.  

pthread_cond_wait(): Workers wait for jobs to become available in Thread_run.  

pthread_cond_signal(): Signals waiting threads when a new job is added in ThreadPool_add_job.  

pthread_cond_broadcast(): Wakes all threads during shutdown in 
ThreadPool_destroy and when all work is complete.  

### MapReduce:

pthread_mutex_t lock (per partition): Each partition has its own mutex to protect concurrent access to the key-value linked list  

Critical sections in MR_Emit for inserting key-value pairs in sorted order (using pthread_mutex_lock() and pthread_mutex_unlock())  

Critical sections in MR_GetNext for retrieving and removing values during reduction (using pthread_mutex_lock() and pthread_mutex_unlock())  


## Partition Implementation

Partitions are implemented as an array of `Partition` structures, where each partition contains:

- KeyValue head*: Pointer to a sorted linked list of key-value pairs
- pthread_mutex_t lock: Individual mutex for thread-safe access to each partition


## Testing

The implementation was tested with various configurations including different numbers of input files (1-20), partition counts, and worker threads (1-16) to verify correctness, thread safety, and performance. Functional testing confirmed proper key distribution across partitions, maintenance of lexicographical sorting within partitions, and accurate processing without data loss or duplication. Tools like helgrind and valgrind were used to ensure no memory leaks and no thread syncronization issues were present.

## Runtime Testing

Runtime testing was performed with the time command in terminal. Input files are fixed at 20 and partitions at 10.

1 thread  
real    0m3.507s  
user    0m3.466s  
sys     0m0.012s  

2 threads  
real    0m2.840s  
user    0m4.201s  
sys     0m0.032s  

4 threads  
real    0m2.309s  
user    0m4.481s  
sys     0m0.061s  

8 threads:  
real    0m1.934s  
user    0m4.300s  
sys     0m0.074s  

16 threads:  
real    0m2.908s  
user    0m7.858s  
sys     0m0.243s  

There's limited performance after 8 threads due to limited parallelism, increased thread management overhead, and lock contention. Excess threads remain idle while still consuming resources, and the OS still has to manage them, even when they aren't doing any work. During the reduce phase, threads compete for a small number of partition locks, leading to contention and cache inefficiencies that degrade performance.


## References:

Lab 5 TA Slides  
Lab 6 TA Slides  
https://linux.die.net/man/3/pthread_mutex_lock  

