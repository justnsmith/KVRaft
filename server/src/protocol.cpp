#include "protocol.h"

kv::Response kv::Response::ok(const std::string &msg) {
    return {true, msg, std::nullopt, {}, false};
}

kv::Response kv::Response::okWithValue(const std::string &value) {
    return {true, "OK", value, {}, false};
}

kv::Response kv::Response::scanResult(const std::vector<std::pair<std::string, std::string>> &entries) {
    return {true, "SCAN", std::nullopt, entries, true};
}

kv::Response kv::Response::notFound() {
    return {false, "NOT_FOUND", std::nullopt, {}, false};
}

kv::Response kv::Response::error(const std::string &msg) {
    return {false, msg, std::nullopt, {}, false};
}

std::string kv::Response::serialize() const {
    if (is_scan_result) {
        // *<count>\r\n followed by key\r\n val\r\n pairs
        std::string out = "*" + std::to_string(entries.size()) + "\r\n";
        for (const auto &[k, v] : entries) {
            out += k + "\r\n";
            out += v + "\r\n";
        }
        return out;
    }
    if (value.has_value()) {
        return "+VALUE " + *value + "\r\n";
    }
    if (success) {
        return "+OK " + message + "\r\n";
    }
    return "-ERR " + message + "\r\n";
}
