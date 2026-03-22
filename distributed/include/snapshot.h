#ifndef DISTRIBUTED_SNAPSHOT_H
#define DISTRIBUTED_SNAPSHOT_H

#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace distributed {

// Metadata for the most recent snapshot — records which log entry the
// snapshot covers so the Raft protocol knows where compaction ends and
// normal replication begins.
struct SnapshotMetadata {
    uint64_t last_included_index = 0;
    uint64_t last_included_term  = 0;
};

// Manages snapshot persistence on disk.
//
// A snapshot captures the full state-machine state (all live KV pairs) at a
// given log index.  Two files are written:
//
//   data_dir/snapshot_meta.bin  — fixed-size header with index, term, checksum
//   data_dir/snapshot_data.bin  — serialized KV pairs
//
// Both writes are atomic (write-tmp + fsync + rename).
class SnapshotManager {
  public:
    explicit SnapshotManager(const std::string &data_dir);

    // Save a snapshot to disk.  |data| is the pre-serialized KV payload
    // (produced by serializeData).
    void save(uint64_t last_included_index, uint64_t last_included_term,
              const std::string &data) const;

    // Load snapshot metadata from disk.
    // Returns nullopt if no snapshot has been taken yet.
    std::optional<SnapshotMetadata> loadMetadata() const;

    // Load the raw snapshot data blob from disk.
    // Returns nullopt if the data file does not exist.
    std::optional<std::string> loadData() const;

    // ── data serialisation helpers ──────────────────────────────────────────

    // Serialize a map of KV pairs into a compact string suitable for
    // on-disk storage and wire transfer.
    //
    // Format:  num_pairs|k1_len|k1|v1_len|v1|k2_len|k2|v2_len|v2|...
    static std::string serializeData(const std::map<std::string, std::string> &pairs);

    // Deserialize a string produced by serializeData back into a map.
    static std::map<std::string, std::string> deserializeData(const std::string &blob);

  private:
    std::string meta_path_;
    std::string meta_tmp_path_;
    std::string data_path_;
    std::string data_tmp_path_;

    // Metadata file layout (29 bytes, native byte order):
    //   [4] magic   = 0x534E4150  ('S','N','A','P')
    //   [1] version = 1
    //   [8] last_included_index
    //   [8] last_included_term
    //   [4] checksum (additive byte sum of preceding 21 bytes)
    static constexpr uint32_t kMagic    = 0x534E4150u;
    static constexpr uint8_t  kVersion  = 1;
    static constexpr size_t   kMetaSize = 4 + 1 + 8 + 8 + 4; // 25 bytes

    static uint32_t computeChecksum(uint32_t magic, uint8_t version,
                                    uint64_t index, uint64_t term);
};

} // namespace distributed

#endif
