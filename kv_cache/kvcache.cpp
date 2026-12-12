// Distributed in-memory key-value cache.
//
//  Node   : one shard server. Architecture (network I/O decoupled from cache ops):
//             [I/O thread: poll() + sockets] --req SPSC queue--> [worker thread owns the Shard]
//                                            <--resp SPSC queue--
//           The shard is touched by exactly one thread, so it needs no locks.
//  Shard  : hash map + LRU list (capacity eviction) + per-key TTL (lazy expiry + periodic sweep).
//  Router : client side. Consistent-hash ring with virtual nodes, plus a heartbeat thread
//           (PING/PONG) that marks nodes dead/alive; dead nodes are skipped on the ring.
//
// Protocol (text, one command per line):  GET k | SET k v... | DEL k | EXPIRE k secs | PING
//
// Build: g++ -std=c++17 -O2 -pthread kvcache.cpp -o kvcache
// Run  : ./kvcache demo          (3 in-process nodes: correctness, TTL, benchmark, failover)
//        ./kvcache node 7001     (standalone node on 127.0.0.1:7001)
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "spsc_queue.hpp"

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

// ============================== Shard ==============================
class Shard {
 public:
  explicit Shard(size_t capacity) : cap_(capacity) {}

  void set(const std::string& k, std::string v) {
    auto it = map_.find(k);
    if (it != map_.end()) {                      // overwrite clears TTL (Redis semantics)
      it->second.value = std::move(v);
      it->second.expiry = Clock::time_point::max();
      touch(it->second);
      return;
    }
    if (map_.size() >= cap_) evict_one();
    lru_.push_front(k);
    map_[k] = Entry{std::move(v), Clock::time_point::max(), lru_.begin()};
  }

  std::optional<std::string> get(const std::string& k) {
    auto it = map_.find(k);
    if (it == map_.end()) return std::nullopt;
    if (expired(it->second)) { erase(it); return std::nullopt; }
    touch(it->second);
    return it->second.value;
  }

  bool del(const std::string& k) {
    auto it = map_.find(k);
    if (it == map_.end()) return false;
    bool live = !expired(it->second);
    erase(it);
    return live;
  }

  bool expire(const std::string& k, long seconds) {
    auto it = map_.find(k);
    if (it == map_.end()) return false;
    if (expired(it->second)) { erase(it); return false; }
    it->second.expiry = Clock::now() + std::chrono::seconds(seconds);
    return true;
  }

  void sweep() {                                 // remove expired keys nobody has touched
    for (auto it = map_.begin(); it != map_.end();) {
      if (expired(it->second)) { lru_.erase(it->second.pos); it = map_.erase(it); }
      else ++it;
    }
  }
  size_t size() const { return map_.size(); }

 private:
  struct Entry { std::string value; Clock::time_point expiry; std::list<std::string>::iterator pos; };
  static bool expired(const Entry& e) { return e.expiry <= Clock::now(); }
  void touch(Entry& e) { lru_.splice(lru_.begin(), lru_, e.pos); }
  void erase(std::unordered_map<std::string, Entry>::iterator it) { lru_.erase(it->second.pos); map_.erase(it); }
  void evict_one() { auto it = map_.find(lru_.back()); erase(it); }  // least recently used

  size_t cap_;
  std::list<std::string> lru_;                   // front = most recent
  std::unordered_map<std::string, Entry> map_;
};

// ============================== Node ==============================
static void set_nonblock(int fd) { fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK); }

class Node {
 public:
  explicit Node(uint16_t port, size_t capacity = 100000)
      : port_(port), shard_(capacity), req_q_(1 << 14), resp_q_(1 << 14) {}
  ~Node() { stop(); }

  void start() {
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(port_);
    if (bind(listen_fd_, (sockaddr*)&a, sizeof a) < 0 || listen(listen_fd_, 128) < 0)
      throw std::runtime_error("bind/listen failed on port " + std::to_string(port_));
    set_nonblock(listen_fd_);
    wake_fd_ = eventfd(0, EFD_NONBLOCK);       // worker -> I/O thread "response ready" signal
    running_ = true;
    io_ = std::thread(&Node::io_loop, this);
    worker_ = std::thread(&Node::worker_loop, this);
  }

  void stop() {
    if (!running_.exchange(false)) return;
    io_.join();
    worker_.join();
    close(listen_fd_);
    close(wake_fd_);
  }

 private:
  struct Msg { uint64_t conn = 0; std::string text; };
  struct Conn { int fd; std::string in, out; };

  void io_loop() {
    std::unordered_map<uint64_t, Conn> conns;
    uint64_t next_id = 1;
    std::vector<pollfd> pfds;
    std::vector<uint64_t> ids;
    char buf[4096];
    while (running_) {
      Msg r;
      while (resp_q_.pop(r)) {
        auto it = conns.find(r.conn);
        if (it != conns.end()) it->second.out += r.text + '\n';
      }
      pfds.clear(); ids.clear();
      pfds.push_back({listen_fd_, POLLIN, 0}); ids.push_back(0);
      pfds.push_back({wake_fd_, POLLIN, 0}); ids.push_back(0);
      for (auto& [id, c] : conns) {
        drain_lines(id, c);                      // retry lines held back by a full queue
        flush(c);
        pfds.push_back({c.fd, short(POLLIN | (c.out.empty() ? 0 : POLLOUT)), 0});
        ids.push_back(id);
      }
      if (poll(pfds.data(), pfds.size(), 1) <= 0) continue;
      for (size_t i = 0; i < pfds.size(); ++i) {
        if (!pfds[i].revents) continue;
        if (i == 1) { uint64_t x; (void)!read(wake_fd_, &x, sizeof x); continue; }
        if (i == 0) {
          int cfd;
          while ((cfd = accept(listen_fd_, nullptr, nullptr)) >= 0) {
            set_nonblock(cfd);
            int one = 1;
            setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
            conns[next_id++] = Conn{cfd, "", ""};
          }
          continue;
        }
        auto it = conns.find(ids[i]);
        if (it == conns.end()) continue;
        Conn& c = it->second;
        bool dead = false;
        if (pfds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
          for (;;) {
            ssize_t n = recv(c.fd, buf, sizeof buf, 0);
            if (n > 0) { c.in.append(buf, n); drain_lines(it->first, c); }
            else if (n == 0) { dead = true; break; }
            else if (errno == EINTR) continue;
            else { dead = errno != EAGAIN && errno != EWOULDBLOCK; break; }
          }
        }
        if (dead) { close(c.fd); conns.erase(it); }
      }
    }
    for (auto& [id, c] : conns) close(c.fd);
  }

  // Turn complete lines into requests for the worker. If the queue is full we stop and keep the
  // rest buffered (never block the I/O thread -> no producer/consumer deadlock).
  void drain_lines(uint64_t id, Conn& c) {
    size_t pos;
    while ((pos = c.in.find('\n')) != std::string::npos) {
      std::string line = c.in.substr(0, pos);
      if (!line.empty() && line.back() == '\r') line.pop_back();
      Msg m{id, std::move(line)};
      if (!req_q_.push(std::move(m))) return;
      c.in.erase(0, pos + 1);
    }
  }

  static void flush(Conn& c) {
    while (!c.out.empty()) {
      ssize_t n = send(c.fd, c.out.data(), c.out.size(), MSG_NOSIGNAL);
      if (n <= 0) break;
      c.out.erase(0, n);
    }
  }

  void worker_loop() {
    Msg m;
    auto last_sweep = Clock::now();
    while (running_) {
      if (req_q_.pop(m)) {
        Msg r{m.conn, execute(m.text)};
        while (running_ && !resp_q_.push(std::move(r))) std::this_thread::yield();
        uint64_t one = 1;
        (void)!write(wake_fd_, &one, sizeof one);          // wake poll() immediately
      } else {
        if (Clock::now() - last_sweep > 1s) { shard_.sweep(); last_sweep = Clock::now(); }
        std::this_thread::sleep_for(20us);
      }
    }
  }

  std::string execute(const std::string& line) {
    std::istringstream ss(line);
    std::string cmd, key;
    ss >> cmd;
    if (cmd == "PING") return "PONG";
    ss >> key;
    if (key.empty()) return "ERR";
    if (cmd == "GET") { auto v = shard_.get(key); return v ? "VALUE " + *v : "NOT_FOUND"; }
    if (cmd == "SET") {
      std::string v;
      std::getline(ss >> std::ws, v);
      if (v.empty()) return "ERR";
      shard_.set(key, std::move(v));
      return "OK";
    }
    if (cmd == "DEL") return shard_.del(key) ? "1" : "0";
    if (cmd == "EXPIRE") {
      long s;
      if (!(ss >> s) || s < 0) return "ERR";
      return shard_.expire(key, s) ? "1" : "0";
    }
    return "ERR";
  }

  uint16_t port_;
  Shard shard_;                                  // owned by worker_ thread only
  SPSCQueue<Msg> req_q_, resp_q_;
  std::atomic<bool> running_{false};
  int listen_fd_ = -1, wake_fd_ = -1;
  std::thread io_, worker_;
};

// ============================== Router ==============================
struct Endpoint { std::string host; uint16_t port; };

static int connect_to(const Endpoint& ep, int timeout_ms) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(ep.port);
  inet_pton(AF_INET, ep.host.c_str(), &a.sin_addr);
  if (connect(fd, (sockaddr*)&a, sizeof a) < 0) { close(fd); return -1; }
  return fd;
}

static std::optional<std::string> roundtrip(int fd, const std::string& line) {
  std::string msg = line + "\n";
  if (send(fd, msg.data(), msg.size(), MSG_NOSIGNAL) != (ssize_t)msg.size()) return std::nullopt;
  std::string resp;
  char buf[1024];
  while (resp.find('\n') == std::string::npos) {
    ssize_t n = recv(fd, buf, sizeof buf, 0);
    if (n <= 0) return std::nullopt;
    resp.append(buf, n);
  }
  resp.resize(resp.find('\n'));
  return resp;
}

static uint64_t hash64(const std::string& s) {     // FNV-1a + splitmix finalizer
  uint64_t h = 1469598103934665603ULL;
  for (unsigned char c : s) { h ^= c; h *= 1099511628211ULL; }
  h ^= h >> 30; h *= 0xbf58476d1ce4e5b9ULL; h ^= h >> 27; h *= 0x94d049bb133111ebULL; h ^= h >> 31;
  return h;
}

class Router {
 public:
  Router(std::vector<Endpoint> nodes, int vnodes = 100, std::chrono::milliseconds hb = 100ms)
      : nodes_(std::move(nodes)), alive_(nodes_.size()), hb_interval_(hb) {
    for (size_t i = 0; i < nodes_.size(); ++i) {
      alive_[i] = true;
      for (int v = 0; v < vnodes; ++v)
        ring_[hash64(nodes_[i].host + ":" + std::to_string(nodes_[i].port) + "#" + std::to_string(v))] = i;
    }
    running_ = true;
    hb_thread_ = std::thread(&Router::heartbeat_loop, this);
  }
  ~Router() { running_ = false; hb_thread_.join(); }

  // Node owning `key` = first alive node clockwise from hash(key). -1 if all are down.
  int node_for(const std::string& key) const {
    auto it = ring_.lower_bound(hash64(key));
    for (size_t step = 0; step < ring_.size(); ++step, ++it) {
      if (it == ring_.end()) it = ring_.begin();
      if (alive_[it->second]) return (int)it->second;
    }
    return -1;
  }
  bool is_alive(size_t i) const { return alive_[i]; }

  std::optional<std::string> get(const std::string& k) {
    auto r = send(k, "GET " + k);
    if (r && r->rfind("VALUE ", 0) == 0) return r->substr(6);
    return std::nullopt;
  }
  bool set(const std::string& k, const std::string& v) { auto r = send(k, "SET " + k + " " + v); return r && *r == "OK"; }
  bool del(const std::string& k) { auto r = send(k, "DEL " + k); return r && *r == "1"; }
  bool expire(const std::string& k, long s) { auto r = send(k, "EXPIRE " + k + " " + std::to_string(s)); return r && *r == "1"; }

 private:
  struct ConnCache {                             // one cached connection per (thread, node)
    std::unordered_map<size_t, int> fds;
    ~ConnCache() { for (auto& [n, fd] : fds) close(fd); }
  };

  std::optional<std::string> send(const std::string& key, const std::string& line) {
    int node = node_for(key);
    if (node < 0) return std::nullopt;
    static thread_local ConnCache cache;
    for (int attempt = 0; attempt < 2; ++attempt) {    // retry once on a stale connection
      auto it = cache.fds.find(node);
      if (it == cache.fds.end()) {
        int fd = connect_to(nodes_[node], 500);
        if (fd < 0) return std::nullopt;
        it = cache.fds.emplace(node, fd).first;
      }
      if (auto r = roundtrip(it->second, line)) return r;
      close(it->second);
      cache.fds.erase(it);
    }
    return std::nullopt;
  }

  bool ping(size_t i) {
    int fd = connect_to(nodes_[i], 200);
    if (fd < 0) return false;
    auto r = roundtrip(fd, "PING");
    close(fd);
    return r && *r == "PONG";
  }

  void heartbeat_loop() {
    std::vector<int> fails(nodes_.size(), 0);
    while (running_) {
      for (size_t i = 0; i < nodes_.size(); ++i) {
        if (ping(i)) { fails[i] = 0; alive_[i] = true; }
        else if (++fails[i] >= 2) alive_[i] = false;      // 2 missed beats => dead
      }
      for (auto waited = 0ms; waited < hb_interval_ && running_; waited += 10ms) std::this_thread::sleep_for(10ms);
    }
  }

  std::vector<Endpoint> nodes_;
  std::map<uint64_t, size_t> ring_;
  std::vector<std::atomic<bool>> alive_;
  std::chrono::milliseconds hb_interval_;
  std::atomic<bool> running_{false};
  std::thread hb_thread_;
};

// ============================== demo ==============================
static void demo() {
  const uint16_t base = 7101;
  std::vector<std::unique_ptr<Node>> nodes;
  std::vector<Endpoint> eps;
  for (int i = 0; i < 3; ++i) {
    nodes.push_back(std::make_unique<Node>(base + i));
    nodes.back()->start();
    eps.push_back({"127.0.0.1", uint16_t(base + i)});
  }
  Router router(eps);
  std::this_thread::sleep_for(150ms);

  // 1. correctness + distribution
  const int N = 3000;
  int per_node[3] = {0, 0, 0};
  for (int i = 0; i < N; ++i) { router.set("key" + std::to_string(i), "val" + std::to_string(i)); ++per_node[router.node_for("key" + std::to_string(i))]; }
  int ok = 0;
  for (int i = 0; i < N; ++i) { auto v = router.get("key" + std::to_string(i)); ok += v && *v == "val" + std::to_string(i); }
  std::cout << "[1] stored " << N << " keys across nodes: " << per_node[0] << "/" << per_node[1] << "/" << per_node[2]
            << ", read back correctly: " << ok << "/" << N << "\n";

  // 2. TTL
  router.set("session", "abc");
  router.expire("session", 1);
  bool before = router.get("session").has_value();
  std::this_thread::sleep_for(1200ms);
  std::cout << "[2] TTL: present before expiry=" << before << ", present after 1.2s=" << router.get("session").has_value() << "\n";

  // 3. benchmark (4 client threads, 90% GET / 10% SET)
  const int T = 4, OPS = 20000;
  std::vector<std::vector<double>> lat(T);
  auto t0 = Clock::now();
  std::vector<std::thread> ts;
  for (int t = 0; t < T; ++t) ts.emplace_back([&, t] {
    unsigned s = 12345 + t;
    for (int i = 0; i < OPS; ++i) {
      s = s * 1664525u + 1013904223u;
      std::string k = "key" + std::to_string(s % N);
      auto a = Clock::now();
      if (s % 10 == 0) router.set(k, "val" + std::to_string(s % N)); else router.get(k);
      lat[t].push_back(std::chrono::duration<double, std::micro>(Clock::now() - a).count());
    }
  });
  for (auto& th : ts) th.join();
  double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  std::vector<double> all;
  for (auto& v : lat) all.insert(all.end(), v.begin(), v.end());
  std::sort(all.begin(), all.end());
  std::printf("[3] benchmark: %.0f ops/s, p50=%.0f us, p99=%.0f us (%d threads, %zu ops)\n",
              all.size() / secs, all[all.size() / 2], all[size_t(all.size() * 0.99)], T, all.size());

  // 4. failure detection + failover
  nodes[1]->stop();
  std::this_thread::sleep_for(600ms);
  std::cout << "[4] killed node 1 -> router sees alive: " << router.is_alive(0) << router.is_alive(1) << router.is_alive(2) << "\n";
  int still = 0, moved = 0;
  for (int i = 0; i < N; ++i) { still += router.get("key" + std::to_string(i)).has_value(); }
  for (int i = 0; i < N; ++i) moved += router.set("key" + std::to_string(i), "new") ? 1 : 0;
  std::cout << "    keys still readable (those on surviving nodes): " << still << "/" << N
            << " (expected ~" << per_node[0] + per_node[2] << ")\n"
            << "    writes accepted after failover (rerouted to live nodes): " << moved << "/" << N << "\n";
}

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  if (argc >= 2 && std::string(argv[1]) == "demo") { demo(); return 0; }
  if (argc >= 3 && std::string(argv[1]) == "node") {
    Node n((uint16_t)std::stoi(argv[2]));
    n.start();
    std::cout << "node listening on 127.0.0.1:" << argv[2] << " (Ctrl-C to stop)\n";
    for (;;) std::this_thread::sleep_for(1h);
  }
  std::cerr << "usage: " << argv[0] << " demo | node <port>\n";
  return 1;
}
