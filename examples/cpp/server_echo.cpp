// SPDX-License-Identifier: MIT
// A request/reply server: clients send text, the server answers in upper case.
//
//   ./server_echo server
//   ./server_echo client "hello there"      (from as many terminals as you like)
#include <cctype>
#include <csignal>
#include <cstdio>
#include <string>

#include "shmsock/shmsock.hpp"

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) {
  g_stop = 1;
}

int serve() {
  auto server = shmsock::setup("example-echo", shmsock::Role::Server);
  std::printf("serving 'example-echo' (Ctrl+C stops)\n");
  while (g_stop == 0) {
    auto request = server.read(std::chrono::milliseconds(200));
    if (!request) continue;
    std::string reply(request->text());
    for (char& c : reply)
      c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    try {
      server.send_to(request->sender(), reply);  // routed to the client that asked
    } catch (const shmsock::PeerLost&) {
      std::printf("client left before we answered\n");
    }
  }
  return 0;
}

int ask(const std::string& text) {
  auto client = shmsock::setup("example-echo", shmsock::Role::Client);
  client.send(text);
  if (auto reply = client.read<std::string>(std::chrono::seconds(2))) {
    std::printf("%s\n", reply->c_str());
    return 0;
  }
  std::fprintf(stderr, "no answer within 2 s — is `server_echo server` running?\n");
  return 1;
}
}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, on_signal);
  const std::string mode = argc > 1 ? argv[1] : "";
  try {
    if (mode == "server") return serve();
    if (mode == "client" && argc > 2) return ask(argv[2]);
  } catch (const shmsock::Error& e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
  std::fprintf(stderr, "usage: %s server | client <text>\n", argv[0]);
  return 2;
}
