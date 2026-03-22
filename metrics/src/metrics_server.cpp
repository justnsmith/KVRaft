#include "metrics_server.h"
#include "metrics.h"

#include <arpa/inet.h>
#include <cstring>
#include <iostream>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

namespace metrics {

MetricsServer::MetricsServer(uint16_t port) : port_(port) {}

MetricsServer::~MetricsServer() { stop(); }

void MetricsServer::start() {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        std::cerr << "[MetricsServer] Failed to create socket: "
                  << strerror(errno) << std::endl;
        return;
    }

    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // 500ms accept timeout so the loop can check shutdown_.
    struct timeval tv{0, 500000};
    setsockopt(listen_fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port        = htons(port_);

    if (::bind(listen_fd_, reinterpret_cast<struct sockaddr *>(&addr),
               sizeof(addr)) < 0) {
        std::cerr << "[MetricsServer] Failed to bind port " << port_
                  << ": " << strerror(errno) << std::endl;
        ::close(listen_fd_);
        listen_fd_ = -1;
        return;
    }

    if (::listen(listen_fd_, 8) < 0) {
        std::cerr << "[MetricsServer] Failed to listen: "
                  << strerror(errno) << std::endl;
        ::close(listen_fd_);
        listen_fd_ = -1;
        return;
    }

    std::cout << "[MetricsServer] Serving /metrics on :" << port_ << std::endl;
    server_thread_ = std::thread(&MetricsServer::serverLoop, this);
}

void MetricsServer::stop() {
    shutdown_ = true;
    if (listen_fd_ >= 0) {
        ::shutdown(listen_fd_, SHUT_RDWR);
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
    if (server_thread_.joinable()) server_thread_.join();
}

void MetricsServer::serverLoop() {
    while (!shutdown_) {
        struct sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd_,
                                 reinterpret_cast<struct sockaddr *>(&client_addr),
                                 &client_len);
        if (client_fd < 0) {
            if (shutdown_) break;
            continue; // timeout or transient error
        }

        // Set a short timeout on the client socket.
        struct timeval tv{2, 0};
        setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(client_fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        handleRequest(client_fd);
        ::close(client_fd);
    }
}

void MetricsServer::handleRequest(int client_fd) {
    // Read just enough of the HTTP request to determine the method.
    // We don't need to parse the full request — just respond with metrics.
    char buf[1024];
    ssize_t n = ::recv(client_fd, buf, sizeof(buf) - 1, 0);
    if (n <= 0) return;
    buf[n] = '\0';

    // Check for GET method.
    if (strncmp(buf, "GET", 3) != 0) {
        const char *resp = "HTTP/1.1 405 Method Not Allowed\r\n"
                           "Content-Length: 0\r\n"
                           "Connection: close\r\n\r\n";
        ::send(client_fd, resp, strlen(resp), 0);
        return;
    }

    // Serialize metrics.
    std::string body = Registry::instance().serialize();
    std::string response =
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
        "Content-Length: " + std::to_string(body.size()) + "\r\n"
        "Connection: close\r\n"
        "\r\n" + body;

    // Send in a loop (large metric bodies may need multiple sends).
    size_t total_sent = 0;
    while (total_sent < response.size()) {
        ssize_t sent = ::send(client_fd, response.data() + total_sent,
                              response.size() - total_sent, 0);
        if (sent <= 0) break;
        total_sent += static_cast<size_t>(sent);
    }
}

} // namespace metrics
