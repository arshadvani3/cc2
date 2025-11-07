# MapReduce Word Count with Docker and RPyC

A distributed MapReduce implementation for word counting using Docker containers and RPyC (Remote Python Calls) for inter-process communication.

## Overview

This project implements a distributed MapReduce system with:
- **Coordinator**: Orchestrates the MapReduce workflow, distributes tasks, and aggregates results
- **Workers**: Execute map and reduce tasks in parallel across multiple Docker containers
- **RPyC**: Enables RPC communication between coordinator and workers
- **Fault Tolerance**: Detects worker failures (20-second timeout) and reassigns tasks
- **Scalability**: Configurable number of worker containers

## Architecture

```
+----------------------+      ← Docker Container
|     COORDINATOR      |
+----------------------+
    |  |  |  |
 map() → |  |  |  | ← reduce() [Docker networking]
   ↓     ↓     ↓     ↓
+----------------+ +----------------+ +----------------+
|   WORKER 1     | |   WORKER 2     | |   WORKER 3     | ← Docker Containers
| map_service()  | |reduce_service()| |reduce_service()|
+----------------+ +----------------+ +----------------+
```

## Features

1. **Distributed Processing**: Multiple worker containers process data in parallel
2. **RPyC Communication**: Workers expose `exposed_map()` and `exposed_reduce()` methods
3. **Automatic Dataset Download**: Downloads and processes the enwik9 Wikipedia dataset
4. **Task Tracking**: Monitors task completion and detects timeouts
5. **Thread-Safe Aggregation**: Uses locks for concurrent result merging
6. **Configurable Workers**: Number of workers can be set via environment variable
7. **Docker Networking**: Workers communicate via hostname resolution

## Requirements

- Docker
- Docker Compose
- Python 3.9+
- 2GB+ free disk space (for dataset)

## Project Structure

```
.
├── coordinator.py        # Orchestrates MapReduce workflow
├── worker.py            # RPyC service for map/reduce operations
├── Dockerfile           # Worker container image definition
├── docker-compose.yml   # Multi-container orchestration
├── requirements.txt     # Python dependencies (rpyc)
└── README.md           # This file
```

## Installation and Deployment

### 1. Clone the Repository

```bash
git clone https://github.com/arshadvani3/cc2.git
cd cc2
```

### 2. Build Docker Images

```bash
docker-compose build
```

This builds the worker container image with Python 3.9 and RPyC installed.

### 3. Run with Default Configuration (3 Workers)

```bash
docker-compose up
```

The coordinator will:
1. Download the enwik9.zip dataset (if not already present)
2. Extract and split it into 10 text files
3. Connect to all available workers
4. Execute the MapReduce workflow
5. Display the top 20 most frequent words
6. Report total execution time

### 4. Run with Custom Number of Workers

#### Option A: Using docker-compose with environment variable

For 1 worker:
```bash
NUM_WORKERS=1 docker-compose up --scale worker-1=1 --scale worker-2=0 --scale worker-3=0
```

For 2 workers:
```bash
NUM_WORKERS=2 docker-compose up --scale worker-1=1 --scale worker-2=1 --scale worker-3=0
```

For 4 workers:
```bash
NUM_WORKERS=4 docker-compose up --scale worker-1=1 --scale worker-2=1 --scale worker-3=1 --scale worker-4=1
```

For 8 workers:
```bash
NUM_WORKERS=8 docker-compose up --scale worker-1=1 --scale worker-2=1 --scale worker-3=1 --scale worker-4=1 --scale worker-5=1 --scale worker-6=1 --scale worker-7=1 --scale worker-8=1
```

#### Option B: Using custom docker-compose files

Create separate compose files for different worker counts (see examples below).

### 5. Clean Up

```bash
docker-compose down
docker system prune -f
```

## Alternative Deployment Methods

### Method 1: Docker Compose with Dynamic Scaling

Create `docker-compose-1worker.yml`:
```yaml
version: '3.8'
services:
  coordinator:
    image: python:3.9-slim
    container_name: coordinator
    volumes:
      - ./:/app
    working_dir: /app
    command: bash -c "pip install -r requirements.txt && python coordinator.py"
    networks:
      - mapreduce-network
    environment:
      - NUM_WORKERS=1
    depends_on:
      - worker-1
  worker-1:
    build: .
    container_name: worker-1
    hostname: worker-1
    networks:
      - mapreduce-network
networks:
  mapreduce-network:
```

Run with: `docker-compose -f docker-compose-1worker.yml up`

### Method 2: Manual Docker Network Setup

```bash
# Create network
docker network create mapreduce-network

# Start workers
docker build -t mapreduce-worker .
docker run -d --name worker-1 --hostname worker-1 --network mapreduce-network mapreduce-worker
docker run -d --name worker-2 --hostname worker-2 --network mapreduce-network mapreduce-worker
docker run -d --name worker-3 --hostname worker-3 --network mapreduce-network mapreduce-worker

# Run coordinator
docker run -it --name coordinator --network mapreduce-network -v $(pwd):/app -w /app python:3.9-slim bash -c "pip install -r requirements.txt && python coordinator.py"
```

## Custom Dataset URL

To use a different dataset:

```bash
docker-compose run coordinator python coordinator.py https://example.com/dataset.zip
```

The dataset must be a UTF-8 text file or zip archive.

## Configuration Details

### Worker Configuration

Workers are configured in `coordinator.py`:
```python
DEFAULT_WORKERS = [
    ("worker-1", 18861),
    ("worker-2", 18861),
    ("worker-3", 18861)
]
```

The `NUM_WORKERS` environment variable dynamically generates worker hostnames.

### Timeout Configuration

Task timeout is set to 20 seconds in `coordinator.py`:
```python
task_tracker = TaskTracker(timeout=20)
```

### Port Configuration

RPyC workers listen on port 18861 (configurable in worker.py).

## MapReduce Workflow

### 1. Map Phase
- Coordinator splits input text into chunks
- Each worker receives a chunk via `exposed_map(text_chunk)`
- Workers tokenize text and count word frequencies
- Returns dictionary: `{word: count}`

### 2. Shuffle Phase
- Coordinator groups intermediate results by key
- Creates structure: `{word: [count1, count2, ...]}`

### 3. Reduce Phase
- Coordinator partitions grouped data among workers
- Each worker receives a partition via `exposed_reduce(grouped_items)`
- Workers sum counts for each word
- Returns dictionary: `{word: total_count}`

### 4. Aggregation Phase
- Coordinator merges all reduce results with thread safety
- Sorts by frequency (descending)
- Displays top 20 words

## Fault Tolerance

The system handles worker failures:
1. **Task Tracking**: Each task is tracked with timestamp
2. **Timeout Detection**: Tasks exceeding 20 seconds are marked as failed
3. **Task Reassignment**: Failed tasks are reassigned to available workers
4. **Connection Retries**: Coordinator retries worker connections up to 5 times

## Performance Testing

### Test Commands

```bash
# 1 worker
NUM_WORKERS=1 docker-compose up

# 2 workers
NUM_WORKERS=2 docker-compose up --scale worker-2=1

# 4 workers
NUM_WORKERS=4 docker-compose up --scale worker-2=1 --scale worker-3=1 --scale worker-4=1

# 8 workers
NUM_WORKERS=8 docker-compose up --scale worker-2=1 --scale worker-3=1 --scale worker-4=1 --scale worker-5=1 --scale worker-6=1 --scale worker-7=1 --scale worker-8=1
```

### Expected Output

```
============================================================
STARTING MAPREDUCE WORD COUNT
============================================================

Using 3 workers: ['worker-1', 'worker-2', 'worker-3']
Loaded 1000000000 characters from 10 files
Split text into 3 chunks
Connected to worker-1:18861
Connected to worker-2:18861
Connected to worker-3:18861

=== MAP PHASE ===
Map phase complete. Collected 3 results

=== SHUFFLE PHASE ===
Shuffled 500000 unique words

=== REDUCE PHASE ===
Reduce phase complete. Collected 3 results

=== AGGREGATION PHASE ===
Total unique words: 500000

============================================================
TOP 20 WORDS BY FREQUENCY
============================================================

1.  the     : 50000
2.  of      : 35000
3.  and     : 30000
...

============================================================
Elapsed Time: 45.32 seconds
============================================================
```

## Troubleshooting

### Workers not connecting
- Ensure workers are running: `docker ps`
- Check logs: `docker logs worker-1`
- Verify network: `docker network inspect mapreduce-network`

### Out of memory
- Reduce dataset size
- Increase Docker memory limit
- Use fewer workers

### Dataset download fails
- Check internet connection
- Manually download: `wget https://mattmahoney.net/dc/enwik9.zip`
- Place in project directory

### Permission denied
- Run: `chmod +x *.py`
- On Windows, use Git Bash or WSL2

## Implementation Notes

### Mutual Exclusion
Thread-safe operations use locks:
```python
map_lock = threading.Lock()
with map_lock:
    map_results.append(result)
```

### Task Assignment
```python
task_tracker.assign_task(task_id, worker, task_data)
# ... execute task ...
task_tracker.complete_task(task_id)
```

### Worker Discovery
Workers are discovered via Docker hostname resolution (`worker-1`, `worker-2`, etc.).

## Dependencies

- **rpyc 5.3.1**: Remote Python Calls for RPC communication
- **Python 3.9**: Runtime environment
- **Docker**: Containerization platform
- **Docker Compose**: Multi-container orchestration

## License

This project is for educational purposes as part of CSE 239 - Advanced Cloud Computing coursework.

## Authors

Arshad Vani

## Acknowledgments

- Based on the MapReduce programming model by Google
- Uses the enwik9 Wikipedia dataset from Matt Mahoney
