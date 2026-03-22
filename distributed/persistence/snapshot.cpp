#include "snapshot.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <unistd.h>

namespace distributed {

// ── checksum ─────────────────────────────────────────────────────────────────

uint32_t SnapshotManager::computeChecksum(uint32_t magic, uint8_t version,
                                           uint64_t index, uint64_t term) {
    uint32_t sum = 0;
    const uint8_t *p;

    p = reinterpret_cast<const uint8_t *>(&magic);
    for (size_t i = 0; i < sizeof(magic); ++i) sum += p[i];

    sum += version;

    p = reinterpret_cast<const uint8_t *>(&index);
    for (size_t i = 0; i < sizeof(index); ++i) sum += p[i];

    p = reinterpret_cast<const uint8_t *>(&term);
    for (size_t i = 0; i < sizeof(term); ++i) sum += p[i];

    return sum;
}

// ── construction ─────────────────────────────────────────────────────────────

SnapshotManager::SnapshotManager(const std::string &data_dir) {
    std::string dir = data_dir;
    if (!dir.empty() && dir.back() != '/') dir += '/';

    meta_path_     = dir + "snapshot_meta.bin";
    meta_tmp_path_ = dir + "snapshot_meta.bin.tmp";
    data_path_     = dir + "snapshot_data.bin";
    data_tmp_path_ = dir + "snapshot_data.bin.tmp";
}

// ── save ─────────────────────────────────────────────────────────────────────

void SnapshotManager::save(uint64_t last_included_index,
                            uint64_t last_included_term,
                            const std::string &data) const {
    // 1. Write snapshot data file atomically.
    {
        FILE *f = std::fopen(data_tmp_path_.c_str(), "wb");
        if (!f) throw std::runtime_error("[Snapshot] Cannot open data tmp: " + std::string(std::strerror(errno)));

        if (std::fwrite(data.data(), 1, data.size(), f) != data.size()) {
            std::fclose(f);
            throw std::runtime_error("[Snapshot] Short write to data tmp");
        }
        fsync(fileno(f));
        std::fclose(f);

        if (std::rename(data_tmp_path_.c_str(), data_path_.c_str()) != 0)
            throw std::runtime_error("[Snapshot] rename data failed");
    }

    // 2. Write metadata file atomically.
    {
        uint32_t magic    = kMagic;
        uint8_t  version  = kVersion;
        uint32_t checksum = computeChecksum(magic, version, last_included_index, last_included_term);

        uint8_t buf[kMetaSize];
        size_t off = 0;
        std::memcpy(buf + off, &magic,                sizeof(magic));                off += sizeof(magic);
        std::memcpy(buf + off, &version,              sizeof(version));              off += sizeof(version);
        std::memcpy(buf + off, &last_included_index,  sizeof(last_included_index));  off += sizeof(last_included_index);
        std::memcpy(buf + off, &last_included_term,   sizeof(last_included_term));   off += sizeof(last_included_term);
        std::memcpy(buf + off, &checksum,             sizeof(checksum));

        FILE *f = std::fopen(meta_tmp_path_.c_str(), "wb");
        if (!f) throw std::runtime_error("[Snapshot] Cannot open meta tmp");

        if (std::fwrite(buf, 1, kMetaSize, f) != kMetaSize) {
            std::fclose(f);
            throw std::runtime_error("[Snapshot] Short write to meta tmp");
        }
        fsync(fileno(f));
        std::fclose(f);

        if (std::rename(meta_tmp_path_.c_str(), meta_path_.c_str()) != 0)
            throw std::runtime_error("[Snapshot] rename meta failed");
    }
}

// ── loadMetadata ─────────────────────────────────────────────────────────────

std::optional<SnapshotMetadata> SnapshotManager::loadMetadata() const {
    FILE *f = std::fopen(meta_path_.c_str(), "rb");
    if (!f) return std::nullopt; // no snapshot yet

    uint8_t buf[kMetaSize];
    size_t n = std::fread(buf, 1, kMetaSize, f);
    std::fclose(f);

    if (n != kMetaSize)
        throw std::runtime_error("[Snapshot] meta file is truncated");

    size_t off = 0;
    uint32_t magic;
    uint8_t  version;
    uint64_t index, term;
    uint32_t stored_checksum;

    std::memcpy(&magic,           buf + off, sizeof(magic));           off += sizeof(magic);
    std::memcpy(&version,         buf + off, sizeof(version));         off += sizeof(version);
    std::memcpy(&index,           buf + off, sizeof(index));           off += sizeof(index);
    std::memcpy(&term,            buf + off, sizeof(term));            off += sizeof(term);
    std::memcpy(&stored_checksum, buf + off, sizeof(stored_checksum));

    if (magic != kMagic)
        throw std::runtime_error("[Snapshot] meta has wrong magic");
    if (version != kVersion)
        throw std::runtime_error("[Snapshot] meta has unsupported version");

    uint32_t expected = computeChecksum(magic, version, index, term);
    if (stored_checksum != expected)
        throw std::runtime_error("[Snapshot] meta checksum mismatch");

    return SnapshotMetadata{index, term};
}

// ── loadData ─────────────────────────────────────────────────────────────────

std::optional<std::string> SnapshotManager::loadData() const {
    std::ifstream ifs(data_path_, std::ios::binary);
    if (!ifs.is_open()) return std::nullopt;

    std::ostringstream oss;
    oss << ifs.rdbuf();
    return oss.str();
}

// ── data serialisation ───────────────────────────────────────────────────────

std::string SnapshotManager::serializeData(const std::map<std::string, std::string> &pairs) {
    std::ostringstream oss;
    oss << pairs.size();
    for (const auto &[k, v] : pairs) {
        oss << "|" << k.size() << "|" << k << "|" << v.size() << "|" << v;
    }
    return oss.str();
}

std::map<std::string, std::string> SnapshotManager::deserializeData(const std::string &blob) {
    std::map<std::string, std::string> pairs;
    if (blob.empty()) return pairs;

    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = blob.find('|', pos);
        if (delim == std::string::npos)
            throw std::runtime_error("[Snapshot] malformed data blob");
        std::string token = blob.substr(pos, delim - pos);
        pos = delim + 1;
        return token;
    };

    // First token before any '|' is num_pairs.
    size_t first_delim = blob.find('|', pos);
    size_t num_pairs;
    if (first_delim == std::string::npos) {
        // No '|' at all — could be "0" (empty snapshot).
        num_pairs = std::stoull(blob.substr(pos));
        return pairs;
    }
    num_pairs = std::stoull(blob.substr(pos, first_delim - pos));
    pos = first_delim + 1;

    for (size_t i = 0; i < num_pairs; ++i) {
        size_t key_len = std::stoull(nextToken());
        std::string key = blob.substr(pos, key_len);
        pos += key_len + 1; // skip past key + '|'

        size_t val_len = std::stoull(nextToken());
        std::string val = blob.substr(pos, val_len);
        pos += val_len;

        // Skip trailing '|' if present (between entries).
        if (pos < blob.size() && blob[pos] == '|') ++pos;

        pairs[key] = val;
    }

    return pairs;
}

} // namespace distributed
