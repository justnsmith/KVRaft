#include "lru_cache.h"

LRUCache::LRUCache(size_t capacity) : capacity_(capacity) {
}

std::optional<Entry> LRUCache::get(const std::string &key) {
    // Fast path: shared lock for miss check (common case with small cache / large key space)
    {
        std::shared_lock<std::shared_mutex> rlock(mutex_);
        if (cache_.find(key) == cache_.end()) {
            return std::nullopt;
        }
    }

    // Cache hit: upgrade to exclusive lock to update LRU order
    std::unique_lock<std::shared_mutex> wlock(mutex_);
    auto it = cache_.find(key);
    if (it == cache_.end()) {
        return std::nullopt; // evicted between the two lock acquisitions
    }

    lru_list_.splice(lru_list_.begin(), lru_list_, it->second.list_iter);
    return it->second.entry;
}

void LRUCache::put(const std::string &key, const Entry &entry) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    auto it = cache_.find(key);

    if (it != cache_.end()) {
        it->second.entry = entry;
        lru_list_.splice(lru_list_.begin(), lru_list_, it->second.list_iter);
        return;
    }

    if (cache_.size() >= capacity_) {
        const std::string &lru_key = lru_list_.back();
        cache_.erase(lru_key);
        lru_list_.pop_back();
    }

    lru_list_.push_front(key);
    cache_[key] = CacheNode{entry, lru_list_.begin()};
}

void LRUCache::clear() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    cache_.clear();
    lru_list_.clear();
}

void LRUCache::invalidate(const std::string &key) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    auto it = cache_.find(key);
    if (it != cache_.end()) {
        lru_list_.erase(it->second.list_iter);
        cache_.erase(it);
    }
}

size_t LRUCache::size() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return cache_.size();
}
