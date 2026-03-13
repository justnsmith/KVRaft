#include "raft_persistence.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <unistd.h> // fsync, fileno

namespace distributed {

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// Additive byte checksum over the 17 bytes that precede the checksum field.
// Simple but sufficient: our main threat model is detecting truncated or
// partially overwritten files, not adversarial corruption.
uint32_t RaftPersistence::computeChecksum(uint32_t magic, uint8_t version,
                                          uint64_t term, int32_t voted_for) {
    uint32_t sum = 0;

    // Walk each field byte-by-byte in the order they appear in the file.
    const uint8_t *p;

    p = reinterpret_cast<const uint8_t *>(&magic);
    for (size_t i = 0; i < sizeof(magic); ++i) sum += p[i];

    sum += version;

    p = reinterpret_cast<const uint8_t *>(&term);
    for (size_t i = 0; i < sizeof(term); ++i) sum += p[i];

    p = reinterpret_cast<const uint8_t *>(&voted_for);
    for (size_t i = 0; i < sizeof(voted_for); ++i) sum += p[i];

    return sum;
}

// ---------------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------------

RaftPersistence::RaftPersistence(const std::string &data_dir) {
    // Normalise trailing slash so callers don't have to think about it.
    std::string dir = data_dir;
    if (!dir.empty() && dir.back() != '/') {
        dir += '/';
    }
    path_     = dir + "raft_state.bin";
    tmp_path_ = dir + "raft_state.bin.tmp";
}

// ---------------------------------------------------------------------------
// load
// ---------------------------------------------------------------------------

RaftPersistentState RaftPersistence::load() const {
    FILE *f = std::fopen(path_.c_str(), "rb");

    if (f == nullptr) {
        if (errno == ENOENT) {
            // No file yet — first boot, return clean initial state.
            return RaftPersistentState{};
        }
        throw std::runtime_error(
            std::string("[RaftPersistence] Cannot open '") + path_ + "': " + std::strerror(errno));
    }

    // Read exactly kFileSize bytes.
    uint8_t buf[kFileSize];
    size_t  n = std::fread(buf, 1, kFileSize, f);
    std::fclose(f);

    if (n != kFileSize) {
        throw std::runtime_error(
            std::string("[RaftPersistence] '") + path_ + "' is truncated (" +
            std::to_string(n) + "/" + std::to_string(kFileSize) + " bytes)");
    }

    // Unpack fields from the buffer.
    size_t   off = 0;
    uint32_t magic;
    uint8_t  version;
    uint64_t term;
    int32_t  voted_for;
    uint32_t stored_checksum;

    std::memcpy(&magic,           buf + off, sizeof(magic));           off += sizeof(magic);
    std::memcpy(&version,         buf + off, sizeof(version));         off += sizeof(version);
    std::memcpy(&term,            buf + off, sizeof(term));            off += sizeof(term);
    std::memcpy(&voted_for,       buf + off, sizeof(voted_for));       off += sizeof(voted_for);
    std::memcpy(&stored_checksum, buf + off, sizeof(stored_checksum)); off += sizeof(stored_checksum);

    // Validate magic.
    if (magic != kMagic) {
        throw std::runtime_error(
            std::string("[RaftPersistence] '") + path_ + "' has wrong magic (got " +
            std::to_string(magic) + ")");
    }

    // Validate version — only version 1 is understood right now.
    if (version != kVersion) {
        throw std::runtime_error(
            std::string("[RaftPersistence] '") + path_ + "' has unsupported version " +
            std::to_string(version));
    }

    // Validate checksum.
    uint32_t expected_checksum = computeChecksum(magic, version, term, voted_for);
    if (stored_checksum != expected_checksum) {
        throw std::runtime_error(
            std::string("[RaftPersistence] '") + path_ + "' checksum mismatch — file is corrupt");
    }

    RaftPersistentState state;
    state.current_term = term;
    state.voted_for    = voted_for;
    return state;
}

// ---------------------------------------------------------------------------
// save
// ---------------------------------------------------------------------------

void RaftPersistence::save(const RaftPersistentState &state) const {
    uint32_t magic    = kMagic;
    uint8_t  version  = kVersion;
    uint64_t term     = state.current_term;
    int32_t  voted    = state.voted_for;
    uint32_t checksum = computeChecksum(magic, version, term, voted);

    // Pack into a fixed-size buffer.
    uint8_t buf[kFileSize];
    size_t  off = 0;

    std::memcpy(buf + off, &magic,    sizeof(magic));    off += sizeof(magic);
    std::memcpy(buf + off, &version,  sizeof(version));  off += sizeof(version);
    std::memcpy(buf + off, &term,     sizeof(term));     off += sizeof(term);
    std::memcpy(buf + off, &voted,    sizeof(voted));     off += sizeof(voted);
    std::memcpy(buf + off, &checksum, sizeof(checksum)); off += sizeof(checksum);

    // --- Atomic write: write to tmp, fsync, rename ---

    FILE *f = std::fopen(tmp_path_.c_str(), "wb");
    if (f == nullptr) {
        throw std::runtime_error(
            std::string("[RaftPersistence] Cannot open temp file '") + tmp_path_ +
            "': " + std::strerror(errno));
    }

    if (std::fwrite(buf, 1, kFileSize, f) != kFileSize) {
        std::fclose(f);
        throw std::runtime_error(
            std::string("[RaftPersistence] Short write to '") + tmp_path_ + "'");
    }

    // fsync ensures the data reaches the storage device before we rename.
    // Without this, a crash after rename but before the OS flushes its page
    // cache could leave the target file with zero bytes on some filesystems.
    if (fsync(fileno(f)) != 0) {
        std::fclose(f);
        throw std::runtime_error(
            std::string("[RaftPersistence] fsync failed on '") + tmp_path_ +
            "': " + std::strerror(errno));
    }

    std::fclose(f);

    // rename(2) is atomic within a filesystem on POSIX: the target either
    // refers to the old file or the new one — never a partially written state.
    if (std::rename(tmp_path_.c_str(), path_.c_str()) != 0) {
        throw std::runtime_error(
            std::string("[RaftPersistence] rename failed '") + tmp_path_ +
            "' -> '" + path_ + "': " + std::strerror(errno));
    }
}

} // namespace distributed
