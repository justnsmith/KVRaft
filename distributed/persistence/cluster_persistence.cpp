#include "cluster_persistence.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>

namespace distributed {

ClusterPersistence::ClusterPersistence(const std::string &data_dir)
    : path_(data_dir + "/cluster_peers.conf") {}

bool ClusterPersistence::save(const std::vector<PeerInfo> &peers) const {
    const std::string tmp = path_ + ".tmp";

    std::ofstream out(tmp, std::ios::trunc);
    if (!out) {
        std::cerr << "[ClusterPersistence] Cannot write " << tmp
                  << ": " << strerror(errno) << std::endl;
        return false;
    }

    out << "# KV cluster peer list — auto-generated, do not edit while node is running\n";
    out << "# Format: node_id host replication_port client_port\n";
    for (const auto &p : peers) {
        out << p.node_id << " "
            << p.host   << " "
            << p.port   << " "       // replication port
            << p.client_port << "\n";
    }
    out.close();

    if (std::rename(tmp.c_str(), path_.c_str()) != 0) {
        std::cerr << "[ClusterPersistence] rename() failed: " << strerror(errno) << std::endl;
        std::remove(tmp.c_str());
        return false;
    }

    return true;
}

std::vector<PeerInfo> ClusterPersistence::load() const {
    std::ifstream in(path_);
    if (!in) return {};  // file not present — not an error on first boot

    std::vector<PeerInfo> peers;
    std::string line;
    while (std::getline(in, line)) {
        // Strip leading whitespace and skip comments / empty lines.
        size_t start = line.find_first_not_of(" \t\r\n");
        if (start == std::string::npos || line[start] == '#') continue;

        std::istringstream ss(line.substr(start));
        PeerInfo p;
        uint32_t repl_port = 0, client_port = 0;
        ss >> p.node_id >> p.host >> repl_port >> client_port;
        if (ss.fail()) {
            std::cerr << "[ClusterPersistence] Skipping malformed line: " << line << std::endl;
            continue;
        }
        p.port        = static_cast<uint16_t>(repl_port);
        p.client_port = static_cast<uint16_t>(client_port);
        p.socket_fd   = -1;
        p.connected   = false;
        peers.push_back(std::move(p));
    }

    std::cout << "[ClusterPersistence] Loaded " << peers.size()
              << " peer(s) from " << path_ << std::endl;
    return peers;
}

} // namespace distributed
