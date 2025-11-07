import rpyc
import string
import collections
import itertools
import time
import operator
import glob
import sys
import os
import urllib.request
import zipfile
import threading
from collections import defaultdict

# Default workers - can be overridden by environment variable
DEFAULT_WORKERS = [
    ("worker-1", 18861),
    ("worker-2", 18861),
    ("worker-3", 18861)
]

class TaskTracker:
    """Tracks task assignments and detects failures"""
    def __init__(self, timeout=20):
        self.timeout = timeout
        self.tasks = {}  # task_id -> (worker, start_time, task_data)
        self.completed = set()
        self.lock = threading.Lock()

    def assign_task(self, task_id, worker, task_data):
        with self.lock:
            self.tasks[task_id] = (worker, time.time(), task_data)

    def complete_task(self, task_id):
        with self.lock:
            if task_id in self.tasks:
                del self.tasks[task_id]
            self.completed.add(task_id)

    def get_failed_tasks(self):
        """Returns tasks that have exceeded timeout"""
        failed = []
        current_time = time.time()
        with self.lock:
            for task_id, (worker, start_time, task_data) in list(self.tasks.items()):
                if current_time - start_time > self.timeout:
                    failed.append((task_id, task_data))
                    del self.tasks[task_id]
        return failed

def get_workers():
    """Get worker list from environment or use defaults"""
    num_workers = os.environ.get('NUM_WORKERS')
    if num_workers:
        num_workers = int(num_workers)
        return [(f"worker-{i+1}", 18861) for i in range(num_workers)]
    return DEFAULT_WORKERS

def split_text(text, n):
    """Split text into n roughly equal chunks"""
    words = text.split()
    chunk_size = len(words) // n
    chunks = []
    for i in range(n):
        start = i * chunk_size
        if i == n - 1:
            # Last chunk gets remaining words
            end = len(words)
        else:
            end = (i + 1) * chunk_size
        chunks.append(' '.join(words[start:end]))
    return chunks

def partition_dict(d, n):
    """Partition dictionary into n roughly equal parts"""
    items = list(d.items())
    chunk_size = len(items) // n
    partitions = []
    for i in range(n):
        start = i * chunk_size
        if i == n - 1:
            # Last partition gets remaining items
            end = len(items)
        else:
            end = (i + 1) * chunk_size
        partitions.append(dict(items[start:end]))
    return partitions

def connect_to_worker(worker_host, worker_port, retries=5, delay=2):
    """Connect to worker with retries"""
    for attempt in range(retries):
        try:
            conn = rpyc.connect(worker_host, worker_port, config={"allow_public_attrs": True})
            return conn
        except Exception as e:
            if attempt < retries - 1:
                print(f"Connection attempt {attempt + 1} to {worker_host} failed, retrying in {delay}s...")
                time.sleep(delay)
            else:
                print(f"Failed to connect to {worker_host}:{worker_port} after {retries} attempts")
                raise e

def mapreduce_wordcount(input_files):
    """
    Orchestrate MapReduce word count across workers
    """
    workers = get_workers()
    print(f"Using {len(workers)} workers: {[w[0] for w in workers]}")

    # Read all input text
    all_text = ""
    for file_path in input_files:
        with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
            all_text += f.read() + " "

    print(f"Loaded {len(all_text)} characters from {len(input_files)} files")

    # 1. Split text into chunks for map tasks
    num_workers = len(workers)
    text_chunks = split_text(all_text, num_workers)
    print(f"Split text into {len(text_chunks)} chunks")

    # 2. Connect to workers
    connections = []
    available_workers = []
    for worker_host, worker_port in workers:
        try:
            conn = connect_to_worker(worker_host, worker_port)
            connections.append(conn)
            available_workers.append((worker_host, worker_port))
            print(f"Connected to {worker_host}:{worker_port}")
        except Exception as e:
            print(f"Warning: Could not connect to {worker_host}:{worker_port}: {e}")

    if not available_workers:
        raise Exception("No workers available!")

    # Task tracking for failure detection
    task_tracker = TaskTracker(timeout=20)

    # 3. MAP PHASE: Send chunks and get intermediate pairs
    print("\n=== MAP PHASE ===")
    map_results = []
    map_threads = []
    map_lock = threading.Lock()

    def map_task(task_id, conn, chunk):
        try:
            task_tracker.assign_task(task_id, conn, chunk)
            result = conn.root.exposed_map(chunk)
            with map_lock:
                map_results.append(result)
            task_tracker.complete_task(task_id)
        except Exception as e:
            print(f"Map task {task_id} failed: {e}")

    # Distribute map tasks
    for i, (conn, chunk) in enumerate(zip(connections, text_chunks)):
        thread = threading.Thread(target=map_task, args=(f"map_{i}", conn, chunk))
        map_threads.append(thread)
        thread.start()

    # Wait for all map tasks with timeout checking
    for thread in map_threads:
        thread.join()

    # Check for failed map tasks and retry
    failed_maps = task_tracker.get_failed_tasks()
    if failed_maps:
        print(f"Retrying {len(failed_maps)} failed map tasks...")
        for task_id, chunk in failed_maps:
            # Assign to first available worker
            conn = connections[0]
            result = conn.root.exposed_map(chunk)
            map_results.append(result)

    print(f"Map phase complete. Collected {len(map_results)} results")

    # 4. SHUFFLE PHASE: Group intermediate pairs by key
    print("\n=== SHUFFLE PHASE ===")
    all_words = defaultdict(list)
    for word_dict in map_results:
        for word, count in word_dict.items():
            all_words[word].append(count)

    print(f"Shuffled {len(all_words)} unique words")

    # 5. REDUCE PHASE: Send grouped data to reducers
    print("\n=== REDUCE PHASE ===")
    # Partition the shuffled data among workers
    partitions = partition_dict(dict(all_words), len(available_workers))

    reduce_results = []
    reduce_threads = []
    reduce_lock = threading.Lock()

    def reduce_task(task_id, conn, partition):
        try:
            task_tracker.assign_task(task_id, conn, partition)
            result = conn.root.exposed_reduce(partition)
            with reduce_lock:
                reduce_results.append(result)
            task_tracker.complete_task(task_id)
        except Exception as e:
            print(f"Reduce task {task_id} failed: {e}")

    # Distribute reduce tasks
    for i, (conn, partition) in enumerate(zip(connections, partitions)):
        thread = threading.Thread(target=reduce_task, args=(f"reduce_{i}", conn, partition))
        reduce_threads.append(thread)
        thread.start()

    # Wait for all reduce tasks
    for thread in reduce_threads:
        thread.join()

    # Check for failed reduce tasks and retry
    failed_reduces = task_tracker.get_failed_tasks()
    if failed_reduces:
        print(f"Retrying {len(failed_reduces)} failed reduce tasks...")
        for task_id, partition in failed_reduces:
            conn = connections[0]
            result = conn.root.exposed_reduce(partition)
            reduce_results.append(result)

    print(f"Reduce phase complete. Collected {len(reduce_results)} results")

    # 6. FINAL AGGREGATION
    print("\n=== AGGREGATION PHASE ===")
    total_counts = {}
    aggregation_lock = threading.Lock()

    # Merge all reduce results with thread safety
    for result_dict in reduce_results:
        with aggregation_lock:
            for word, count in result_dict.items():
                if word in total_counts:
                    total_counts[word] += count
                else:
                    total_counts[word] = count

    # Close connections
    for conn in connections:
        conn.close()

    # Sort by count descending
    sorted_counts = sorted(total_counts.items(), key=operator.itemgetter(1), reverse=True)
    print(f"Total unique words: {len(sorted_counts)}")

    return sorted_counts

def download(url='https://mattmahoney.net/dc/enwik9.zip'):
    """Downloads and unzips a wikipedia dataset in txt/."""

    # Create txt directory if it doesn't exist
    if not os.path.exists('txt'):
        os.makedirs('txt')

    # Check if already downloaded
    if os.path.exists('txt') and len(os.listdir('txt')) > 0:
        print("Dataset already exists, skipping download")
        return

    zip_file = 'enwik9.zip'

    # Download if not exists
    if not os.path.exists(zip_file):
        print(f"Downloading {url}...")
        urllib.request.urlretrieve(url, zip_file)
        print("Download complete")

    # Extract
    print("Extracting files...")
    with zipfile.ZipFile(zip_file, 'r') as zip_ref:
        # Extract the enwik9 file
        zip_ref.extractall('.')

    # Convert to txt file
    if os.path.exists('enwik9'):
        with open('enwik9', 'r', encoding='utf-8', errors='ignore') as f:
            content = f.read()

        # Split into smaller files for better distribution
        chunk_size = len(content) // 10
        for i in range(10):
            start = i * chunk_size
            end = (i + 1) * chunk_size if i < 9 else len(content)
            with open(f'txt/enwik9_part{i}.txt', 'w', encoding='utf-8') as f:
                f.write(content[start:end])

        print(f"Created 10 text files in txt/ directory")

if __name__ == "__main__":
    # DOWNLOAD AND UNZIP DATASET
    url = sys.argv[1] if len(sys.argv) > 1 else 'https://mattmahoney.net/dc/enwik9.zip'
    download(url)

    print("\n" + "="*60)
    print("STARTING MAPREDUCE WORD COUNT")
    print("="*60 + "\n")

    start_time = time.time()
    input_files = glob.glob('txt/*')

    if not input_files:
        print("Error: No input files found in txt/ directory")
        sys.exit(1)

    word_counts = mapreduce_wordcount(input_files)

    print("\n" + "="*60)
    print("TOP 20 WORDS BY FREQUENCY")
    print("="*60 + "\n")

    top20 = word_counts[0:20]
    longest = max(len(word) for word, count in top20)
    i = 1
    for word, count in top20:
        print('%s.\t%-*s: %5s' % (i, longest+1, word, count))
        i = i + 1

    end_time = time.time()
    elapsed_time = end_time - start_time

    print("\n" + "="*60)
    print("Elapsed Time: {:.2f} seconds".format(elapsed_time))
    print("="*60)
