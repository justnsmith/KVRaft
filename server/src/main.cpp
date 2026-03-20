#include "config_parser.h"
#include "tcp_server.h"

#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>

static kv::TcpServer *g_server = nullptr;

void signalHandler(int signum) {
    std::cout << "\n[Main] Received signal " << signum << ", shutting down..." << std::endl;
    if (g_server) g_server->shutdown();
}

void printUsage(const char *prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  -f, --config FILE    Config file path (default: server.yaml)\n"
              << "  -p, --port PORT      Client-facing port (default: 9000)\n"
              << "  -h, --host HOST      Host to bind to (default: 127.0.0.1)\n"
              << "  -t, --threads NUM    Number of worker threads (default: 4)\n"
              << "  -c, --cache SIZE     LRU cache size (default: 1000)\n"
              << "  -d, --data DIR       Data directory (default: data)\n"
              << "  --node-id ID         Raft node ID\n"
              << "  --repl-port PORT     Raft replication port\n"
              << "  --help               Show this help message\n"
              << "\nConfig file (server.yaml) is loaded first; CLI args override.\n"
              << std::endl;
}

int main(int argc, char *argv[]) {
    std::string config_file;

    // First pass: locate the config file argument.
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if ((arg == "-f" || arg == "--config") && i + 1 < argc)
            config_file = argv[++i];
    }

    // Auto-search common locations if not specified.
    if (config_file.empty()) {
        for (const auto &p : {"server.yaml", "../server.yaml", "../server/server.yaml"}) {
            if (std::filesystem::exists(p)) { config_file = p; break; }
        }
    }

    kv::ServerConfig config;
    if (!config_file.empty() && std::filesystem::exists(config_file)) {
        auto loaded = kv::ConfigParser::load(config_file);
        if (loaded) {
            config = *loaded;
            std::cout << "[Config] Loaded from " << config_file << std::endl;
        } else {
            std::cerr << "[Config] Warning: Failed to parse " << config_file << std::endl;
        }
    }

    // Second pass: CLI arguments override config file values.
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if      (arg == "--help")                          { printUsage(argv[0]); return 0; }
        else if ((arg == "-f" || arg == "--config") && i + 1 < argc) ++i;
        else if ((arg == "-p" || arg == "--port")   && i + 1 < argc) config.port        = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if ((arg == "-h" || arg == "--host")   && i + 1 < argc) config.host        = argv[++i];
        else if ((arg == "-t" || arg == "--threads")&& i + 1 < argc) config.num_threads = std::stoi(argv[++i]);
        else if ((arg == "-c" || arg == "--cache")  && i + 1 < argc) config.cache_size  = static_cast<size_t>(std::stoi(argv[++i]));
        else if ((arg == "-d" || arg == "--data")   && i + 1 < argc) config.data_dir    = argv[++i];
        else if (arg == "--node-id"                 && i + 1 < argc) config.node_id     = static_cast<uint32_t>(std::stoi(argv[++i]));
        else if (arg == "--repl-port"               && i + 1 < argc) config.replication_port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else { std::cerr << "Unknown argument: " << arg << std::endl; printUsage(argv[0]); return 1; }
    }

    signal(SIGINT,  signalHandler);
    signal(SIGTERM, signalHandler);
    signal(SIGPIPE, SIG_IGN);

    std::cout << "========================================\n"
              << "   KV Storage Engine Server\n"
              << "========================================\n"
              << "  Node ID:          " << config.node_id        << "\n"
              << "  Host:             " << config.host            << "\n"
              << "  Client Port:      " << config.port            << "\n"
              << "  Replication Port: " << config.replication_port << "\n"
              << "  Threads:          " << config.num_threads      << "\n"
              << "  Cache Size:       " << config.cache_size       << "\n"
              << "  Data Dir:         " << config.data_dir         << "\n"
              << "  Read Consistency: "
              << (config.read_consistency == distributed::ReadConsistency::LINEARIZABLE
                  ? "linearizable" : "stale")
              << "\n"
              << "  Peers:            " << config.peers.size()    << "\n";
    for (const auto &p : config.peers)
        std::cout << "    - node " << p.node_id << "  " << p.host
                  << "  repl=" << p.replication_port
                  << "  client=" << p.client_port << "\n";
    std::cout << "========================================" << std::endl;

    try {
        kv::TcpServer server(config);
        g_server = &server;
        server.run();
    } catch (const std::exception &e) {
        std::cerr << "[Main] Fatal error: " << e.what() << std::endl;
        return 1;
    }

    std::cout << "[Main] Server terminated" << std::endl;
    return 0;
}
