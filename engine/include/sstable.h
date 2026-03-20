#ifndef SSTABLE_H
#define SSTABLE_H

#include "bloom_filter.h"
#include "types.h"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

class SSTable {
  public:
    class Iterator {
      public:
        explicit Iterator(const SSTable &table);
        bool valid() const;
        const SSTableEntry &entry() const;
        void next();

      private:
        std::ifstream file_;
        uint64_t data_end_;
        bool valid_ = false;
        SSTableEntry current_;
        void readNext();
    };

    explicit SSTable(const std::string &path);
    ~SSTable();

    // Disable copy, enable move
    SSTable(const SSTable &) = delete;
    SSTable &operator=(const SSTable &) = delete;
    SSTable(SSTable &&other) noexcept;
    SSTable &operator=(SSTable &&other) noexcept;

    static SSTable flush(const std::map<std::string, Entry> &snapshot, const std::string &dir_path, uint64_t flush_counter);
    std::optional<Entry> get(const std::string &key) const;
    // Returns all entries with startKey <= key <= endKey (inclusive on both ends)
    std::map<std::string, Entry> scan(const std::string &startKey, const std::string &endKey) const;
    const std::string &filename() const;
    std::map<std::string, Entry> getData() const;

  private:
    std::string path_;
    std::string min_key_;
    std::string max_key_;
    uint64_t metadata_offset_;
    std::vector<IndexEntry> index_;
    std::unique_ptr<BloomFilter> bloom_filter_;

    // Shared read-only file descriptor for concurrent pread() calls in get()
    int read_fd_{-1};

    // Cached ifstream for sequential access (getData, getFile)
    mutable std::unique_ptr<std::ifstream> cached_file_;
    mutable std::mutex file_mutex_;

    static constexpr size_t INDEX_INTERVAL = 16;
    static constexpr double BLOOM_FP_RATE = 0.01;

    void loadMetadata();
    std::ifstream &getFile() const;
    void closeFile() const;

    friend class Iterator;
};

#endif
