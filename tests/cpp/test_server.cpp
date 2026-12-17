// SPDX-License-Identifier: MIT
// Server channels: one server, many clients, replies routed to the right client.
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "helpers.hpp"

namespace shmsock::test {
namespace {

TEST(Server, RepliesReachOnlyTheClientThatAsked) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  auto c1 = setup(name, Role::Client);
  auto c2 = setup(name, Role::Client);

  c1.send(10);
  c2.send(20);
  for (int i = 0; i < 2; ++i) {
    const Message request = server.read();
    server.send_to(request.sender(), request.as<int>() * 10);
  }
  EXPECT_EQ(c1.read<int>(), 100);
  EXPECT_EQ(c2.read<int>(), 200);
  EXPECT_FALSE(c1.try_read().has_value());
  EXPECT_FALSE(c2.try_read().has_value());
}

TEST(Server, ManyClientThreadsRequestReply) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.capacity = 4096;
  auto server = setup(name, Role::Server, o);
  std::atomic<bool> stop{false};
  std::thread serve([&] {
    while (!stop) {
      if (auto request = server.read(20ms)) {
        server.send_to(request->sender(), request->as<std::uint64_t>() + 1);
      }
    }
  });

  std::vector<std::thread> clients;
  for (int t = 0; t < 4; ++t) {
    clients.emplace_back([&, t] {
      auto client = setup(name, Role::Client);
      for (std::uint64_t i = 0; i < 500; ++i) {
        const std::uint64_t value = static_cast<std::uint64_t>(t) * 1'000'000 + i;
        client.send(value);
        ASSERT_EQ(client.read<std::uint64_t>(), value + 1);
      }
    });
  }
  for (auto& c : clients)
    c.join();
  stop = true;
  serve.join();
}

TEST(Server, MisuseIsReportedClearly) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  auto client = setup(name, Role::Client);
  EXPECT_THROW(server.send(1), UsageError);
  EXPECT_THROW(client.send_to(server.id(), 1), UsageError);
  EXPECT_THROW(server.send_to(PeerId{0, 1}, 1), UsageError);
  EXPECT_THROW(server.send_to(PeerId{999, 1}, 1), UsageError);
  EXPECT_THROW((void)setup(name, Role::Server), ChannelFull);
}

TEST(Server, ReplyToADisconnectedClientThrowsPeerLost) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  auto client = setup(name, Role::Client);
  client.send(1);
  client.shutdown();
  const Message request = server.read();  // requests outlive their sender
  EXPECT_THROW(server.send_to(request.sender(), 2), PeerLost);
}

TEST(Server, NewClientInTheSameSlotNeverSeesOldReplies) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  PeerId old_id;
  {
    auto old_client = setup(name, Role::Client);
    old_id = old_client.id();
    old_client.send(1);
    const Message request = server.read();
    server.send_to(request.sender(), 111);  // never read by old_client
  }
  auto new_client = setup(name, Role::Client);
  EXPECT_EQ(new_client.id().slot, old_id.slot);
  EXPECT_NE(new_client.id().generation, old_id.generation);
  EXPECT_FALSE(new_client.read<int>(50ms).has_value());
  EXPECT_THROW(server.send_to(old_id, 222), PeerLost);

  new_client.send(2);
  server.send_to(server.read().sender(), 333);
  EXPECT_EQ(new_client.read<int>(), 333);
}

TEST(Server, ClientGetsPeerLostWhenTheServerGoes) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  auto client = setup(name, Role::Client);
  server.shutdown();
  EXPECT_THROW(client.read<int>(), PeerLost);
}

TEST(Server, ClientGetsPeerLostWhenTheServerCrashes) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto client = setup(name, Role::Client);
  const pid_t child = spawn([&] {
    auto server = setup(name, Role::Server);
    server.send_to(server.read().sender(), 7);
    ::_exit(0);  // crash after answering once
  });
  client.send(1);
  EXPECT_EQ(client.read<int>(), 7);
  EXPECT_THROW(client.read<int>(), PeerLost);
  EXPECT_EQ(wait_child(child), 0);
}

TEST(Server, RequestsWaitForAServerThatStartsLater) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto client = setup(name, Role::Client);
  client.send(5);
  auto server = setup(name, Role::Server);
  const Message request = server.read();
  EXPECT_EQ(request.as<int>(), 5);
  server.send_to(request.sender(), 6);
  EXPECT_EQ(client.read<int>(), 6);
}

TEST(Server, MaxClients) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.max_peers = 2;
  auto server = setup(name, Role::Server, o);
  auto c1 = setup(name, Role::Client);
  auto c2 = setup(name, Role::Client);
  EXPECT_THROW((void)setup(name, Role::Client), ChannelFull);
}

TEST(Server, LoanToAClient) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  auto server = setup(name, Role::Server);
  auto client = setup(name, Role::Client);
  client.send(1);
  const PeerId who = server.read().sender();
  Loan loan = server.loan_to(who, sizeof(Pose));
  loan.as<Pose>() = Pose{1, 2, 3, 4};
  loan.commit();
  EXPECT_EQ(client.read<Pose>().id, 4U);
}

TEST(Server, PollSendToWaitsForRoomInOneClientsReplyRing) {
  const auto name = unique_name();
  ChannelCleanup cleanup(name);
  Options o;
  o.capacity = 4096;
  auto server = setup(name, Role::Server, o);
  auto client = setup(name, Role::Client);
  client.send(1);
  const PeerId who = server.read().sender();

  const std::vector<std::byte> big(1024);
  EXPECT_TRUE(server.poll_send_to(who, big.size()));
  while (server.try_send_to(who, big)) {
  }
  EXPECT_FALSE(server.poll_send_to(who, big.size(), 10ms));
  (void)client.read();
  EXPECT_TRUE(server.poll_send_to(who, big.size(), 1s));
  EXPECT_THROW((void)server.poll_send(8), UsageError);
}

}  // namespace
}  // namespace shmsock::test
