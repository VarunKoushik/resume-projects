# Resume projects: reference implementations

Rebuilt from the resume descriptions (original code was lost). Everything here is tested.

## 1. Payment Gateway API  (Python, REST, JSON, Pytest)
    cd payment_gateway
    pip install pytest
    python -m pytest -q            # 6 tests: state machine, validation, persistence, concurrency, HTTP
    python server.py --port 8000   # run it
    curl -X POST localhost:8000/payments -d '{"amount":5000,"currency":"USD"}'
Layers: `store.py` (atomic JSON persistence) -> `service.py` (state machine + webhook event log) -> `server.py` (routing).

## 2. Distributed Key-Value Cache  (C++17)
    cd kv_cache
    g++ -std=c++17 -O2 -pthread kvcache.cpp -o kvcache
    ./kvcache demo                 # 3 nodes: correctness, TTL, benchmark (throughput + p99), failover
    ./kvcache node 7001            # standalone node; protocol: GET/SET/DEL/EXPIRE/PING over TCP lines
Consistent-hash ring with virtual nodes, per-shard LRU + TTL, I/O thread -> SPSC queue -> worker thread
(shard is lock-free because one thread owns it), heartbeat-based failure detector in the router.

## 3. Low-Latency Order Matching Engine  (C++17)
    cd order_matching_engine
    g++ -std=c++17 -O2 -pthread test_engine.cpp -o test_engine && ./test_engine
Price-time priority; limit / market / cancel; O(log n) level insertion, O(1) cancel; lock-free SPSC queue.
Test harness: unit cases + differential test against a naive reference + deterministic replay through the queue.

(Each C++ folder also has a CMakeLists.txt: `cmake -B build && cmake --build build`.)


