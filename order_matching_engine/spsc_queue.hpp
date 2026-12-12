#pragma once
// Lock-free single-producer / single-consumer ring buffer.
// Exactly ONE thread may call push() and exactly ONE (other) thread may call pop().
#include <atomic>
#include <cstddef>
#include <stdexcept>
#include <utility>
#include <vector>

template <class T>
class SPSCQueue {
 public:
  explicit SPSCQueue(size_t capacity_pow2) : mask_(capacity_pow2 - 1), buf_(capacity_pow2) {
    if (capacity_pow2 < 2 || (capacity_pow2 & (capacity_pow2 - 1)) != 0)
      throw std::invalid_argument("capacity must be a power of two");
  }

  // Returns false (and leaves `v` untouched) if the queue is full.
  template <class U>
  bool push(U&& v) {
    const size_t t = tail_.load(std::memory_order_relaxed);
    if (t - head_.load(std::memory_order_acquire) == buf_.size()) return false;
    buf_[t & mask_] = std::forward<U>(v);
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }

  bool pop(T& out) {
    const size_t h = head_.load(std::memory_order_relaxed);
    if (h == tail_.load(std::memory_order_acquire)) return false;
    out = std::move(buf_[h & mask_]);
    head_.store(h + 1, std::memory_order_release);
    return true;
  }

 private:
  const size_t mask_;
  std::vector<T> buf_;
  alignas(64) std::atomic<size_t> head_{0};  // written by consumer
  alignas(64) std::atomic<size_t> tail_{0};  // written by producer
};
