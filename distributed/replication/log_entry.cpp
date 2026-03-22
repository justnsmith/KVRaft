#include "replication_types.h"
#include <iostream>
#include <sstream>
#include <stdexcept>

namespace distributed {

std::string LogEntry::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << index << "|" << static_cast<int>(op) << "|" << key.size() << "|" << key << "|" << value.size() << "|" << value;
    return oss.str();
}

LogEntry LogEntry::deserialize(const std::string &data) {
    LogEntry entry;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        if (delim == std::string::npos) {
            throw std::runtime_error("Malformed log entry: delimiter not found at pos " + std::to_string(pos));
        }
        std::string token = data.substr(pos, delim - pos);
        pos = delim + 1;
        return token;
    };

    try {
        std::string termStr = nextToken();
        std::string indexStr = nextToken();
        std::string opStr = nextToken();

        entry.term = std::stoull(termStr);
        entry.index = std::stoull(indexStr);
        entry.op = static_cast<ReplicationOp>(std::stoi(opStr));

        size_t keyLen = std::stoull(nextToken());
        entry.key = data.substr(pos, keyLen);
        pos += keyLen + 1; // +1 for delimiter

        size_t valueLen = std::stoull(nextToken());
        entry.value = data.substr(pos, valueLen);

    } catch (const std::exception &e) {
        std::cerr << "[LogEntry] Deserialization failed: " << e.what() << std::endl;
        std::cerr << "[LogEntry] Data: '" << data << "'" << std::endl;
        std::cerr << "[LogEntry] Data length: " << data.length() << std::endl;
        throw;
    }

    return entry;
}

std::string ReplicationMessage::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << leader_commit << "|" << entries.size();

    for (const auto &entry : entries) {
        std::string serialized = entry.serialize();
        oss << "|" << serialized.size() << "|" << serialized;
    }

    return oss.str();
}

ReplicationMessage ReplicationMessage::deserialize(const std::string &data) {
    ReplicationMessage msg;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        if (delim == std::string::npos) {
            throw std::runtime_error("Malformed replication message: delimiter not found");
        }
        std::string token = data.substr(pos, delim - pos);
        pos = delim + 1;
        return token;
    };

    try {
        msg.term = std::stoull(nextToken());
        msg.leader_commit = std::stoull(nextToken());

        size_t numEntries = std::stoull(nextToken());

        for (size_t i = 0; i < numEntries; ++i) {
            size_t entryLen = std::stoull(nextToken());
            std::string entryData = data.substr(pos, entryLen);
            pos += entryLen + 1;
            msg.entries.push_back(LogEntry::deserialize(entryData));
        }

    } catch (const std::exception &e) {
        std::cerr << "[ReplicationMessage] Deserialization failed: " << e.what() << std::endl;
        std::cerr << "[ReplicationMessage] Data: '" << data << "'" << std::endl;
        throw;
    }

    return msg;
}

// ── RequestVoteArgs ───────────────────────────────────────────────────────────

std::string RequestVoteArgs::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << candidate_id << "|" << last_log_index << "|" << last_log_term;
    return oss.str();
}

RequestVoteArgs RequestVoteArgs::deserialize(const std::string &data) {
    RequestVoteArgs args;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        std::string token = (delim == std::string::npos) ? data.substr(pos) : data.substr(pos, delim - pos);
        pos = (delim == std::string::npos) ? data.size() : delim + 1;
        return token;
    };

    args.term           = std::stoull(nextToken());
    args.candidate_id   = static_cast<uint32_t>(std::stoul(nextToken()));
    args.last_log_index = std::stoull(nextToken());
    args.last_log_term  = std::stoull(nextToken());

    return args;
}

// ── RequestVoteReply ──────────────────────────────────────────────────────────

std::string RequestVoteReply::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << (vote_granted ? 1 : 0);
    return oss.str();
}

RequestVoteReply RequestVoteReply::deserialize(const std::string &data) {
    RequestVoteReply reply;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        std::string token = (delim == std::string::npos) ? data.substr(pos) : data.substr(pos, delim - pos);
        pos = (delim == std::string::npos) ? data.size() : delim + 1;
        return token;
    };

    reply.term         = std::stoull(nextToken());
    reply.vote_granted = (std::stoi(nextToken()) != 0);

    return reply;
}

// ── AppendEntriesArgs ─────────────────────────────────────────────────────────

std::string AppendEntriesArgs::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << leader_id << "|" << prev_log_index << "|" << prev_log_term
        << "|" << leader_commit << "|" << entries.size();

    for (const auto &entry : entries) {
        std::string serialized = entry.serialize();
        oss << "|" << serialized.size() << "|" << serialized;
    }

    return oss.str();
}

AppendEntriesArgs AppendEntriesArgs::deserialize(const std::string &data) {
    AppendEntriesArgs args;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        std::string token = (delim == std::string::npos) ? data.substr(pos) : data.substr(pos, delim - pos);
        pos = (delim == std::string::npos) ? data.size() : delim + 1;
        return token;
    };

    args.term           = std::stoull(nextToken());
    args.leader_id      = static_cast<uint32_t>(std::stoul(nextToken()));
    args.prev_log_index = std::stoull(nextToken());
    args.prev_log_term  = std::stoull(nextToken());
    args.leader_commit  = std::stoull(nextToken());

    size_t num_entries = std::stoull(nextToken());
    args.entries.reserve(num_entries);

    for (size_t i = 0; i < num_entries; ++i) {
        size_t entry_len  = std::stoull(nextToken());
        std::string entry_data = data.substr(pos, entry_len);
        pos += entry_len + 1; // +1 for the '|' delimiter after the entry blob
        args.entries.push_back(LogEntry::deserialize(entry_data));
    }

    return args;
}

// ── AppendEntriesReply ────────────────────────────────────────────────────────

std::string AppendEntriesReply::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << (success ? 1 : 0) << "|" << conflict_index << "|" << conflict_term;
    return oss.str();
}

AppendEntriesReply AppendEntriesReply::deserialize(const std::string &data) {
    AppendEntriesReply reply;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = data.find('|', pos);
        std::string token = (delim == std::string::npos) ? data.substr(pos) : data.substr(pos, delim - pos);
        pos = (delim == std::string::npos) ? data.size() : delim + 1;
        return token;
    };

    reply.term           = std::stoull(nextToken());
    reply.success        = (std::stoi(nextToken()) != 0);
    reply.conflict_index = std::stoull(nextToken());
    reply.conflict_term  = std::stoull(nextToken());

    return reply;
}

// ── InstallSnapshotArgs ──────────────────────────────────────────────────────

std::string InstallSnapshotArgs::serialize() const {
    std::ostringstream oss;
    oss << term << "|" << leader_id << "|" << last_included_index << "|"
        << last_included_term << "|" << data.size() << "|" << data;
    return oss.str();
}

InstallSnapshotArgs InstallSnapshotArgs::deserialize(const std::string &raw) {
    InstallSnapshotArgs args;
    size_t pos = 0;

    auto nextToken = [&]() -> std::string {
        size_t delim = raw.find('|', pos);
        if (delim == std::string::npos)
            throw std::runtime_error("Malformed InstallSnapshotArgs");
        std::string token = raw.substr(pos, delim - pos);
        pos = delim + 1;
        return token;
    };

    args.term                = std::stoull(nextToken());
    args.leader_id           = static_cast<uint32_t>(std::stoul(nextToken()));
    args.last_included_index = std::stoull(nextToken());
    args.last_included_term  = std::stoull(nextToken());

    size_t data_len          = std::stoull(nextToken());
    args.data                = raw.substr(pos, data_len);

    return args;
}

// ── InstallSnapshotReply ─────────────────────────────────────────────────────

std::string InstallSnapshotReply::serialize() const {
    return std::to_string(term);
}

InstallSnapshotReply InstallSnapshotReply::deserialize(const std::string &raw) {
    InstallSnapshotReply reply;
    reply.term = std::stoull(raw);
    return reply;
}

} // namespace distributed
