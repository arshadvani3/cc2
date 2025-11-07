# MapReduce Performance Test Results

## Test Configuration

- **Dataset**: Sample text file (2,517 characters, 192 unique words)
- **Platform**: Docker Desktop on macOS (Darwin 25.0.0)
- **Date**: November 6, 2025
- **Timeout Threshold**: 20 seconds
- **Communication**: RPyC (Remote Python Calls)

## Execution Times

| Number of Workers | Elapsed Time (seconds) | Speedup vs 1 Worker |
|------------------|------------------------|---------------------|
| 1                | 0.23                   | 1.00x (baseline)    |
| 2                | 0.18                   | 1.28x               |
| 4                | 0.22                   | 1.05x               |
| 8                | 0.31                   | 0.74x               |

## Analysis

### Performance Characteristics

1. **Best Performance: 2 Workers (0.18s)**
   - Achieved 28% speedup over single worker
   - Optimal balance between parallelism and overhead

2. **Diminishing Returns with More Workers**
   - 4 workers: Similar to 1 worker (0.22s vs 0.23s)
   - 8 workers: Slower than baseline (0.31s)

### Scaling Behavior

The results show that **increasing the number of containers does NOT always improve performance** for small datasets. This differs from typical CPU-bound parallel processing (like in Homework 1) due to:

#### 1. **Overhead Dominates Computation**
   - Network communication overhead (RPyC)
   - Container startup and coordination overhead
   - Serialization/deserialization of data
   - Thread management overhead

#### 2. **Small Dataset Size**
   - 2,517 characters is too small to benefit from parallelism
   - The overhead of distributing work exceeds the computation savings
   - Each worker processes ~315 characters (with 8 workers), which is trivial

#### 3. **Communication Bottleneck**
   - More workers = more network round trips
   - Coordinator must communicate with each worker sequentially
   - Map/reduce results must be transmitted back

#### 4. **Coordination Overhead**
   - Thread creation and management for each worker
   - Lock contention during result aggregation
   - Multiple connection establishments

### Comparison with Homework 1

**Homework 1** (Multiprocessing/Multithreading):
- Direct memory access between cores
- Shared memory reduces communication overhead
- Linear or near-linear speedup possible
- Best for CPU-bound tasks on a single machine

**Homework 2** (Distributed MapReduce):
- Network communication between containers
- No shared memory - all data must be transmitted
- Communication overhead can dominate for small datasets
- Designed for **large datasets** where network overhead is amortized

### When Would More Workers Help?

With the **enwik9 dataset** (1GB compressed, ~10GB uncompressed):
- Computation time would dominate overhead
- Network transfer time becomes proportional to data size
- Parallel processing would show clear benefits
- Expected speedup with 8 workers: 4-6x (accounting for communication)

### Key Insight

**MapReduce scalability depends on dataset size:**
- Small datasets: Overhead dominates → more workers = slower
- Large datasets: Computation dominates → more workers = faster

The "break-even point" where parallelism helps depends on:
- Data size
- Network latency
- Computation complexity
- Serialization overhead

## Conclusion

For this small test dataset, **2 workers provided optimal performance**. The improvement with increasing containers is NOT similar to Homework 1 because:

1. **Different parallelism model**: Distributed (network) vs shared-memory
2. **Additional overhead**: Network communication, serialization, container orchestration
3. **Dataset too small**: Overhead exceeds computational benefit
4. **Amdahl's Law applies**: Sequential portions (coordination, aggregation) limit speedup

For production MapReduce systems with large datasets (GB-TB scale), increasing workers would show significant performance improvements, as the computational work would far exceed the communication overhead.

## Test Logs

Detailed logs for each test are available in:
- `test-1worker.log`
- `test-2workers.log`
- `test-4workers.log`
- `test-8workers.log`
