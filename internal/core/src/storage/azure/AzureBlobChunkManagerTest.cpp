// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <azure/identity/workload_identity_credential.hpp>
#include <gtest/gtest.h>
#include <cstdlib>
#include <cstdlib>
#include <sstream>
#include <string>

#include "AzureBlobChunkManager.h"

#if defined(__linux__) || defined(__APPLE__)
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <atomic>
#include <cstring>
#include <thread>
#include <vector>
#endif

#include "gtest/gtest.h"

using namespace azure;

void
SetTenantId(const char* value) {
    setenv("AZURE_TENANT_ID", value, 1);
}
void
SetClientId(const char* value) {
    setenv("AZURE_CLIENT_ID", value, 1);
}
void
SetTokenFilePath(const char* value) {
    setenv("AZURE_FEDERATED_TOKEN_FILE", value, 1);
}

std::string
GetTenantId() {
    return std::getenv("AZURE_TENANT_ID");
}
std::string
GetClientId() {
    return std::getenv("AZURE_CLIENT_ID");
}
std::string
GetTokenFilePath() {
    return std::getenv("AZURE_FEDERATED_TOKEN_FILE");
}

class AzureBlobChunkManagerTest : public testing::Test {
 protected:
    void
    SetUp() override {
    }

    // void TearDown() override {}
};

TEST(AzureBlobChunkManagerTest, Options) {
    SetTenantId("tenant_id");
    SetClientId("client_id");
    SetTokenFilePath("token_file_path");

    Azure::Identity::WorkloadIdentityCredentialOptions options;
    Azure::Identity::WorkloadIdentityCredential const cred(options);
    EXPECT_EQ(cred.GetCredentialName(), "WorkloadIdentityCredential");

    EXPECT_EQ(options.TenantId, GetTenantId());
    EXPECT_EQ(options.TenantId, "tenant_id");
    EXPECT_EQ(options.ClientId, GetClientId());
    EXPECT_EQ(options.AuthorityHost, "https://login.microsoftonline.com/");
    EXPECT_EQ(options.TokenFilePath, GetTokenFilePath());
}

#if defined(__linux__) || defined(__APPLE__)
namespace {

class ScopedEnv {
 public:
    ScopedEnv(const char* name, const std::string& value)
        : name_(name), had_(false) {
        if (const char* prev = std::getenv(name_)) {
            had_ = true;
            old_ = prev;
        }
        setenv(name_, value.c_str(), 1);
    }

    ~ScopedEnv() {
        if (had_) {
            setenv(name_, old_.c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

 private:
    const char* name_;
    bool had_;
    std::string old_;
};

std::string
ReadHttpRequest(int fd) {
    std::string req;
    char buf[4096];

    while (req.find("\r\n\r\n") == std::string::npos) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) {
            break;
        }
        req.append(buf, static_cast<size_t>(n));
    }

    return req;
}

size_t
ParseRangeStart(const std::string& req) {
    auto pos = req.find("Range:");
    if (pos == std::string::npos) {
        return 0;
    }

    auto eq = req.find('=', pos);
    auto dash = req.find('-', eq);

    if (eq == std::string::npos ||
        dash == std::string::npos) {
        return 0;
    }

    return static_cast<size_t>(
        std::stoul(req.substr(eq + 1, dash - eq - 1)));
}

void
SendTruncatedRangeResponse(
    int fd,
    const std::vector<uint8_t>& payload,
    size_t send_len) {
    const size_t total = payload.size();

    std::ostringstream hdr;
    hdr << "HTTP/1.1 206 Partial Content\r\n"
        << "ETag: \"retry-etag\"\r\n"
        << "Content-Type: application/octet-stream\r\n"
        << "x-ms-version: 2020-10-02\r\n"
        << "Content-Length: " << send_len << "\r\n"
        << "Content-Range: bytes 0-" << (send_len - 1)
        << "/" << total << "\r\n"
        << "Connection: close\r\n\r\n";

    auto header = hdr.str();

    send(fd, header.data(), header.size(), 0);
    send(fd, payload.data(), send_len, 0);

    ::shutdown(fd, SHUT_RDWR);
}

void
SendRangeResponse(
    int fd,
    const std::vector<uint8_t>& payload,
    size_t start) {
    const size_t total = payload.size();
    const size_t len = total - start;

    std::ostringstream hdr;
    hdr << "HTTP/1.1 206 Partial Content\r\n"
        << "ETag: \"retry-etag\"\r\n"
        << "Content-Type: application/octet-stream\r\n"
        << "x-ms-version: 2020-10-02\r\n"
        << "Content-Length: " << len << "\r\n"
        << "Content-Range: bytes " << start << "-"
        << (total - 1) << "/" << total << "\r\n"
        << "Connection: close\r\n\r\n";

    auto header = hdr.str();

    send(fd, header.data(), header.size(), 0);
    send(fd, payload.data() + start, len, 0);
}

}  // namespace
#endif

#if defined(__linux__) || defined(__APPLE__)

TEST(AzureBlobChunkManagerTest,
     GetObjectBufferSurvivesMidStreamRetry) {
    constexpr size_t kPayloadSize = 4096;
    constexpr size_t kTruncated = 512;

    std::vector<uint8_t> payload(kPayloadSize);

    for (size_t i = 0; i < kPayloadSize; ++i) {
        payload[i] = static_cast<uint8_t>(i & 0xff);
    }

    // Create a local HTTP server.
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(listen_fd, 0);

    int opt = 1;
    setsockopt(
        listen_fd,
        SOL_SOCKET,
        SO_REUSEADDR,
        &opt,
        sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;

    ASSERT_EQ(
        bind(
            listen_fd,
            reinterpret_cast<sockaddr*>(&addr),
            sizeof(addr)),
        0);

    ASSERT_EQ(listen(listen_fd, 2), 0);

    socklen_t addr_len = sizeof(addr);

    ASSERT_EQ(
        getsockname(
            listen_fd,
            reinterpret_cast<sockaddr*>(&addr),
            &addr_len),
        0);

    const int port = ntohs(addr.sin_port);

    std::atomic<bool> stop(false);
    std::atomic<int> get_requests(0);

    std::thread server([&]() {
        while (!stop.load()) {
            int client = accept(listen_fd, nullptr, nullptr);

            if (client < 0) {
                break;
            }

            std::string req = ReadHttpRequest(client);

            if (req.find("GET ") == std::string::npos) {
                close(client);
                continue;
            }

            const int n = ++get_requests;

            if (n == 1) {
                SendTruncatedRangeResponse(
                    client, payload, kTruncated);
            } else {
                SendRangeResponse(
                    client,
                    payload,
                    ParseRangeStart(req));
            }

            close(client);
        }
    });

    // Configure Azure Blob Storage to use the local server.
    const std::string conn =
        "DefaultEndpointsProtocol=http;"
        "AccountName=devstoreaccount1;"
        "AccountKey=<AZURITE_ACCOUNT_KEY>;"
        "BlobEndpoint=http://127.0.0.1:" +
        std::to_string(port) +
        "/devstoreaccount1;";

    ScopedEnv env("AZURE_STORAGE_CONNECTION_STRING", conn);

    AzureBlobChunkManager mgr(
        "devstoreaccount1",
        "unused",
        "core.windows.net",
        60000,
        false);

    std::vector<uint8_t> buf(kPayloadSize);

    const uint64_t read = mgr.GetObjectBuffer(
        "container",
        "blob.bin",
        buf.data(),
        kPayloadSize);

    EXPECT_EQ(read, kPayloadSize);
    EXPECT_EQ(buf, payload);
    EXPECT_GE(get_requests.load(), 2);

    stop = true;
    ::shutdown(listen_fd, SHUT_RDWR);
    close(listen_fd);
    server.join();
}

#endif

