// SPDX-License-Identifier: MIT
// Two-way chat between two terminals over a Pair channel.
//
//   terminal 1:  ./pair_chat alice
//   terminal 2:  ./pair_chat bob
//
// Type a line and press Enter to send it. Ctrl+D quits.
#include <iostream>
#include <string>

#include "shmsock/shmsock.hpp"

int main(int argc, char** argv) {
  const std::string me = argc > 1 ? argv[1] : "anonymous";

  try {
    // Either side may start first: the first one creates the channel.
    auto chat = shmsock::setup("example-chat", shmsock::Role::Pair);

    // Incoming lines arrive on a background thread.
    chat.on_message([](const shmsock::Message& m) { std::cout << m.text() << std::endl; },
                    [](std::exception_ptr error) {
                      try {
                        std::rethrow_exception(error);
                      } catch (const shmsock::PeerLost&) {
                        std::cout << "* the other side left" << std::endl;
                      } catch (const std::exception& e) {
                        std::cerr << "* error: " << e.what() << std::endl;
                      }
                    });

    std::cout << "connected as " << me << " — type away (Ctrl+D quits)" << std::endl;
    for (std::string line; std::getline(std::cin, line);) {
      chat.send(me + ": " + line);
    }
    chat.shutdown();
  } catch (const shmsock::Error& e) {
    std::cerr << e.what() << std::endl;
    return 1;
  }
  return 0;
}
