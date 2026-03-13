#ifndef DISTRIBUTED_RAFT_PERSISTENCE_H
#define DISTRIBUTED_RAFT_PERSISTENCE_H

#include "replication_types.h"
#include <string>

namespace distributed {

// Persists and loads the two Raft fields that must survive crashes:
// current_term and voted_for (Raft §5.1, Figure 2).
//
// Writes are atomic: data is written to a temp file, fsynced, then
// renamed over the target. On POSIX, rename(2) is atomic within a
// filesystem, so readers always see either the old or new complete
// state — never a partial write.
//
// File format (21 bytes, native byte order):
//   [4]  magic   = 0x52414654  ('R','A','F','T') — sanity sentinel
//   [1]  version = 1
//   [8]  current_term (uint64_t)
//   [4]  voted_for    (int32_t,  -1 means no vote cast this term)
//   [4]  checksum     (uint32_t, additive byte sum of the preceding 17 bytes)
class RaftPersistence {
  public:
    // data_dir: directory where raft_state.bin will be written.
    // The directory must already exist (owned by the caller/config layer).
    explicit RaftPersistence(const std::string &data_dir);

    // Load persisted state from disk.
    // Returns a zero-initialized RaftPersistentState (term=0, voted_for=-1)
    // if no file exists yet — correct initial state for a brand-new node.
    // Throws std::runtime_error if the file exists but is corrupt or truncated.
    RaftPersistentState load() const;

    // Atomically persist state to disk.
    // Throws std::runtime_error on any I/O failure.
    // Safe to call from any single thread; callers are responsible for
    // external synchronisation if called concurrently.
    void save(const RaftPersistentState &state) const;

  private:
    std::string path_;     // e.g. "/data1/raft_state.bin"
    std::string tmp_path_; // e.g. "/data1/raft_state.bin.tmp"

    static constexpr uint32_t kMagic   = 0x52414654u; // 'R','A','F','T'
    static constexpr uint8_t  kVersion = 1;
    static constexpr size_t   kFileSize = 21; // 4+1+8+4+4 bytes

    static uint32_t computeChecksum(uint32_t magic, uint8_t version,
                                    uint64_t term, int32_t voted_for);
};

} // namespace distributed

#endif
