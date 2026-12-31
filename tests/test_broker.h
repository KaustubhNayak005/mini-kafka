#pragma once

#include <memory>
#include <thread>

#include "broker/broker.h"
#include "client/client.h"
#include "network/server.h"
#include "test_util.h"

namespace mk::test {

// A real broker on a free port, inside the test program.
class TestBroker {
public:
    explicit TestBroker(BrokerOptions options, uint16_t port = 0) : broker_(std::move(options)) {
        net::ServerOptions network;
        network.port = port;
        server_ = std::make_unique<net::Server>(network, broker_);
        broker_.set_wake([this] { server_->wake(); });
        thread_ = std::thread([this] { server_->run(); });
    }

    explicit TestBroker(const std::filesystem::path& data_dir, uint16_t port = 0)
        : TestBroker(options_for(data_dir), port) {}

    ~TestBroker() {
        server_->stop();
        thread_.join();
        server_.reset();
    }

    uint16_t port() const { return server_->port(); }
    size_t connection_count() const { return server_->connection_count(); }

    client::ClientOptions client_options() const {
        client::ClientOptions options;
        options.port = port();
        return options;
    }
    client::Client client() const { return client::Client(client_options()); }

    static BrokerOptions options_for(const std::filesystem::path& data_dir) {
        BrokerOptions options;
        options.data_dir = data_dir;
        return options;
    }

private:
    Broker broker_;
    std::unique_ptr<net::Server> server_;
    std::thread thread_;
};

}  // namespace mk::test
