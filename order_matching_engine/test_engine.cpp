// Correctness harness:
//  1. hand-written unit cases
//  2. differential test: engine vs. a deliberately naive O(n) reference, on seeded random flow
//  3. SPSC pipeline test: ingestion thread -> queue -> matching thread must equal single-thread replay
#include <cassert>
#include <chrono>
#include <cstdio>
#include <random>
#include <thread>

#include "engine.hpp"
#include "spsc_queue.hpp"

#define CHECK(c) do { if (!(c)) { std::printf("FAIL %s:%d  %s\n", __FILE__, __LINE__, #c); std::exit(1);} } while (0)

// ---------------- naive reference model ----------------
class NaiveEngine {
  struct R { uint64_t id; Side side; int64_t price, qty; uint64_t seq; };
  std::vector<R> book_;
  uint64_t seq_ = 0;
 public:
  size_t resting_orders() const { return book_.size(); }
  std::vector<Trade> process(Order o) {
    std::vector<Trade> out;
    if (o.type == OrderType::Cancel) {
      book_.erase(std::remove_if(book_.begin(), book_.end(), [&](const R& r) { return r.id == o.id; }), book_.end());
      return out;
    }
    if (o.qty <= 0) return out;
    if (o.type == OrderType::Limit)
      for (auto& r : book_) if (r.id == o.id) return out;
    while (o.qty > 0) {
      int best = -1;
      for (int i = 0; i < (int)book_.size(); ++i) {
        const R& r = book_[i];
        if (r.side == o.side) continue;
        if (o.type == OrderType::Limit && (o.side == Side::Buy ? r.price > o.price : r.price < o.price)) continue;
        if (best < 0) { best = i; continue; }
        const R& b = book_[best];
        bool better = o.side == Side::Buy ? (r.price < b.price) : (r.price > b.price);
        if (r.price == b.price) better = r.seq < b.seq;
        if (better) best = i;
      }
      if (best < 0) break;
      R& r = book_[best];
      int64_t q = std::min(o.qty, r.qty);
      out.push_back(o.side == Side::Buy ? Trade{o.id, r.id, r.price, q} : Trade{r.id, o.id, r.price, q});
      o.qty -= q; r.qty -= q;
      if (r.qty == 0) book_.erase(book_.begin() + best);
    }
    if (o.type == OrderType::Limit && o.qty > 0) book_.push_back({o.id, o.side, o.price, o.qty, seq_++});
    return out;
  }
};

static std::vector<Order> gen_orders(uint64_t seed, size_t n) {
  std::mt19937_64 rng(seed);
  std::vector<Order> v; v.reserve(n);
  uint64_t next_id = 1;
  for (size_t i = 0; i < n; ++i) {
    int r = rng() % 100;
    Side s = (rng() & 1) ? Side::Buy : Side::Sell;
    int64_t px = 95 + rng() % 11, q = 1 + rng() % 20;
    if (r < 60)       v.push_back({next_id++, s, OrderType::Limit, px, q});
    else if (r < 75)  v.push_back({next_id++, s, OrderType::Market, 0, q});
    else              v.push_back({1 + rng() % next_id, s, OrderType::Cancel, 0, 0});
  }
  return v;
}

static uint64_t mix(uint64_t h, uint64_t x) { return (h ^ x) * 1099511628211ULL; }
static uint64_t hash_trade(uint64_t h, const Trade& t) {
  return mix(mix(mix(mix(h, t.buy_id), t.sell_id), (uint64_t)t.price), (uint64_t)t.qty);
}

static void unit_tests() {
  MatchingEngine e;
  CHECK(e.process({1, Side::Sell, OrderType::Limit, 100, 10}).empty());
  CHECK(e.process({2, Side::Sell, OrderType::Limit, 100, 5}).empty());
  CHECK(e.process({3, Side::Sell, OrderType::Limit, 99, 4}).empty());
  // buy 12 @100: takes 4 @99 first (best price), then 8 from order 1 (time priority)
  auto t = e.process({4, Side::Buy, OrderType::Limit, 100, 12});
  CHECK(t.size() == 2);
  CHECK((t[0] == Trade{4, 3, 99, 4}));
  CHECK((t[1] == Trade{4, 1, 100, 8}));
  CHECK(e.best_ask() == 100 && e.resting_orders() == 2);       // order1 has 2 left, order2 has 5
  // cancel order 1, then market buy sweeps order 2 only; remainder of market order is dropped
  e.process({1, Side::Buy, OrderType::Cancel, 0, 0});
  t = e.process({5, Side::Buy, OrderType::Market, 0, 100});
  CHECK(t.size() == 1 && (t[0] == Trade{5, 2, 100, 5}));
  CHECK(e.resting_orders() == 0 && !e.has_ask());
  // non-crossing limit rests; duplicate id rejected
  e.process({6, Side::Buy, OrderType::Limit, 90, 3});
  CHECK(e.process({6, Side::Buy, OrderType::Limit, 91, 3}).empty());
  CHECK(e.resting_orders() == 1 && e.best_bid() == 90);
  std::puts("unit tests ok");
}

static void differential_test() {
  for (uint64_t seed = 1; seed <= 40; ++seed) {
    MatchingEngine fast; NaiveEngine slow;
    for (const Order& o : gen_orders(seed, 20000)) {
      auto a = fast.process(o), b = slow.process(o);
      CHECK(a.size() == b.size());
      for (size_t i = 0; i < a.size(); ++i) CHECK(a[i] == b[i]);
      CHECK(fast.resting_orders() == slow.resting_orders());
    }
  }
  std::puts("differential test ok (40 seeds x 20000 orders)");
}

static void pipeline_test() {
  const auto orders = gen_orders(12345, 1'000'000);

  MatchingEngine ref; uint64_t ref_hash = 1469598103934665603ULL, ref_trades = 0;
  auto t0 = std::chrono::steady_clock::now();
  for (const Order& o : orders) for (const Trade& t : ref.process(o)) { ref_hash = hash_trade(ref_hash, t); ++ref_trades; }
  double single_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

  SPSCQueue<Order> q(1 << 16);
  MatchingEngine eng; uint64_t hash = 1469598103934665603ULL, trades = 0;
  t0 = std::chrono::steady_clock::now();
  std::thread consumer([&] {
    Order o; size_t got = 0;
    while (got < orders.size()) {
      if (!q.pop(o)) continue;
      ++got;
      for (const Trade& t : eng.process(o)) { hash = hash_trade(hash, t); ++trades; }
    }
  });
  for (const Order& o : orders) while (!q.push(o)) {}
  consumer.join();
  double pipe_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

  CHECK(hash == ref_hash && trades == ref_trades);
  std::printf("pipeline test ok: %llu trades, replay-identical\n", (unsigned long long)trades);
  std::printf("  single-thread: %.2f M orders/s   SPSC pipeline: %.2f M orders/s\n",
              orders.size() / single_s / 1e6, orders.size() / pipe_s / 1e6);
}

int main() { unit_tests(); differential_test(); pipeline_test(); std::puts("ALL PASSED"); }
