#ifndef MEMTABLE_H
#define MEMTABLE_H

#include "types.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <string>

class MemTable {
  public:
    bool put(const std::string &key, const std::string &value, uint64_t seqNumber);
    bool del(const std::string &key, uint64_t seqNumber);
    bool get(const std::string &key, Entry &out) const;
    // Returns all entries with startKey <= key <= endKey (inclusive on both ends)
    std::map<std::string, Entry> scan(const std::string &startKey, const std::string &endKey) const;
    const std::map<std::string, Entry> snapshot() const;
    void clear();
    size_t getSize() const;

  private:
    std::map<std::string, Entry> memtable_;
    mutable std::shared_mutex mutex_;
};

#endif
