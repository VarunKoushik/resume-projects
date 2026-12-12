#pragma once
// Price-time-priority limit order book.
//  * Each side is a std::map of price levels  -> O(log n) level insert / lookup.
//  * Each level is a FIFO std::list           -> time priority, O(1) cancel via stored iterator.
#include <algorithm>
#include <cstdint>
#include <functional>
#include <iterator>
#include <list>
#include <map>
#include <unordered_map>
#include <vector>

enum class Side : uint8_t { Buy, Sell };
enum class OrderType : uint8_t { Limit, Market, Cancel };

struct Order {
  uint64_t id;      // for Cancel: id of the order to cancel
  Side side;
  OrderType type;
  int64_t price;    // ticks (ignored for Market / Cancel)
  int64_t qty;
};

struct Trade {
  uint64_t buy_id, sell_id;
  int64_t price, qty;
  bool operator==(const Trade& o) const {
    return buy_id == o.buy_id && sell_id == o.sell_id && price == o.price && qty == o.qty;
  }
};

class MatchingEngine {
 public:
  // Processes one order, returns the trades it generated.
  std::vector<Trade> process(const Order& in) {
    std::vector<Trade> out;
    if (in.type == OrderType::Cancel) {
      cancel(in.id);
      return out;
    }
    if (in.qty <= 0) return out;
    if (in.type == OrderType::Limit && index_.count(in.id)) return out;  // duplicate id rejected

    Order o = in;
    if (o.side == Side::Buy) match(o, asks_, out);
    else                     match(o, bids_, out);

    if (o.type == OrderType::Limit && o.qty > 0) {  // rest remainder; market remainder is dropped
      if (o.side == Side::Buy) rest(o, bids_);
      else                     rest(o, asks_);
    }
    return out;
  }

  size_t resting_orders() const { return index_.size(); }
  bool has_bid() const { return !bids_.empty(); }
  bool has_ask() const { return !asks_.empty(); }
  int64_t best_bid() const { return bids_.begin()->first; }
  int64_t best_ask() const { return asks_.begin()->first; }

 private:
  struct Resting { uint64_t id; int64_t qty; };
  using Level = std::list<Resting>;
  using Bids = std::map<int64_t, Level, std::greater<int64_t>>;
  using Asks = std::map<int64_t, Level>;
  struct Loc { Side side; int64_t price; Level::iterator it; };

  template <class Book>
  void match(Order& o, Book& book, std::vector<Trade>& out) {
    while (o.qty > 0 && !book.empty()) {
      auto lvl = book.begin();                      // best opposite price
      const int64_t px = lvl->first;
      if (o.type == OrderType::Limit && (o.side == Side::Buy ? px > o.price : px < o.price)) break;
      Level& level = lvl->second;
      while (o.qty > 0 && !level.empty()) {
        Resting& r = level.front();                 // oldest first = time priority
        const int64_t q = std::min(o.qty, r.qty);
        out.push_back(o.side == Side::Buy ? Trade{o.id, r.id, px, q} : Trade{r.id, o.id, px, q});
        o.qty -= q;
        r.qty -= q;
        if (r.qty == 0) { index_.erase(r.id); level.pop_front(); }
      }
      if (level.empty()) book.erase(lvl);
    }
  }

  template <class Book>
  void rest(const Order& o, Book& book) {
    Level& level = book[o.price];
    level.push_back({o.id, o.qty});
    index_[o.id] = {o.side, o.price, std::prev(level.end())};
  }

  void cancel(uint64_t id) {
    auto it = index_.find(id);
    if (it == index_.end()) return;
    const Loc loc = it->second;
    index_.erase(it);
    if (loc.side == Side::Buy) erase_from(bids_, loc);
    else                       erase_from(asks_, loc);
  }

  template <class Book>
  void erase_from(Book& book, const Loc& loc) {
    auto lvl = book.find(loc.price);
    lvl->second.erase(loc.it);
    if (lvl->second.empty()) book.erase(lvl);
  }

  Bids bids_;
  Asks asks_;
  std::unordered_map<uint64_t, Loc> index_;
};
