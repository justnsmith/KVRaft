#include "config_parser.h"

namespace kv {

std::optional<ServerConfig> ConfigParser::load(const std::string &filepath) {
    std::ifstream file(filepath);
    if (!file.is_open()) {
        std::cerr << "[ConfigParser] Failed to open: " << filepath << std::endl;
        return std::nullopt;
    }

    ServerConfig config;
    std::unordered_map<std::string, std::string> values;

    std::string current_section;
    bool        in_peers     = false;
    bool        in_list_item = false;

    // Fields accumulated for the peer currently being parsed.
    uint32_t    peer_node_id   = 0;
    std::string peer_host;
    uint16_t    peer_repl_port = 0;
    uint16_t    peer_cli_port  = 0;

    auto flush_peer = [&]() {
        if (!peer_host.empty() && peer_repl_port != 0) {
            PeerConfig p;
            p.node_id          = peer_node_id;
            p.host             = peer_host;
            p.replication_port = peer_repl_port;
            p.client_port      = peer_cli_port;
            config.peers.push_back(p);
        }
        peer_node_id   = 0;
        peer_host.clear();
        peer_repl_port = 0;
        peer_cli_port  = 0;
    };

    std::string line;
    while (std::getline(file, line)) {
        std::string trimmed = trim(line);
        if (trimmed.empty() || trimmed[0] == '#') continue;

        // Measure indent depth to detect section-level keys.
        size_t indent = line.find_first_not_of(" \t");
        if (indent == std::string::npos) indent = 0;

        bool starts_with_dash = (trimmed[0] == '-');

        size_t colon = trimmed.find(':');
        if (colon == std::string::npos) continue;

        std::string key, value;

        if (starts_with_dash) {
            // New list item — possibly starts a peer block.
            std::string rest = trim(trimmed.substr(1));
            colon = rest.find(':');
            if (colon == std::string::npos) continue;
            key   = trim(rest.substr(0, colon));
            value = trim(rest.substr(colon + 1));
            in_list_item = true;
        } else {
            key   = trim(trimmed.substr(0, colon));
            value = trim(trimmed.substr(colon + 1));
        }

        // Strip surrounding quotes.
        if (value.size() >= 2 && value.front() == '"' && value.back() == '"')
            value = value.substr(1, value.size() - 2);

        // Top-level section header (indent 0, no value, no dash).
        if (!starts_with_dash && value.empty() && indent == 0) {
            if (in_peers) flush_peer(); // commit last peer before switching
            current_section = key;
            in_peers        = (key == "peers");
            in_list_item    = false;
            continue;
        }

        // Peer list entries.
        if (in_peers && (starts_with_dash || (in_list_item && indent > 2))) {
            if (starts_with_dash && in_list_item) flush_peer(); // new peer block

            if      (key == "node_id")          peer_node_id   = static_cast<uint32_t>(std::stoi(value));
            else if (key == "host")              peer_host      = value;
            else if (key == "replication_port")  peer_repl_port = static_cast<uint16_t>(std::stoi(value));
            else if (key == "client_port")       peer_cli_port  = static_cast<uint16_t>(std::stoi(value));
            continue;
        }

        // Regular key-value pair under a named section.
        if (!current_section.empty() && !in_peers) {
            values[current_section + "." + key] = value;
        }

        if (indent == 0 && !starts_with_dash) in_list_item = false;
    }

    if (in_peers) flush_peer(); // commit the final peer

    // ── map parsed values into ServerConfig ──────────────────────────────────

    auto get = [&](const std::string &k) -> std::optional<std::string> {
        auto it = values.find(k);
        if (it == values.end()) return std::nullopt;
        return it->second;
    };

    if (auto v = get("server.host"))    config.host        = *v;
    if (auto v = get("server.port"))    config.port        = static_cast<uint16_t>(std::stoi(*v));
    if (auto v = get("server.threads")) config.num_threads = std::stoi(*v);

    if (auto v = get("storage.data_dir"))   config.data_dir   = *v;
    if (auto v = get("storage.cache_size")) config.cache_size = static_cast<size_t>(std::stoi(*v));

    if (auto v = get("node.id"))  config.node_id = static_cast<uint32_t>(std::stoi(*v));

    if (auto v = get("replication.port"))
        config.replication_port = static_cast<uint16_t>(std::stoi(*v));

    if (auto v = get("replication.read_consistency")) {
        if (*v == "linearizable")
            config.read_consistency = distributed::ReadConsistency::LINEARIZABLE;
        // else leave as STALE (default)
    }

    if (auto v = get("metrics.port"))
        config.metrics_port = static_cast<uint16_t>(std::stoi(*v));

    // ── log summary ──────────────────────────────────────────────────────────

    std::cout << "[ConfigParser] Loaded node " << config.node_id
              << " with " << config.peers.size() << " peer(s)" << std::endl;
    for (const auto &p : config.peers) {
        std::cout << "[ConfigParser]   Peer " << p.node_id << ": "
                  << p.host << "  repl=" << p.replication_port
                  << "  client=" << p.client_port << std::endl;
    }

    return config;
}

std::string ConfigParser::trim(const std::string &s) {
    size_t start = s.find_first_not_of(" \t\r\n");
    if (start == std::string::npos) return "";
    size_t end = s.find_last_not_of(" \t\r\n");
    return s.substr(start, end - start + 1);
}

} // namespace kv
