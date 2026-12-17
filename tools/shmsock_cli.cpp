// SPDX-License-Identifier: MIT
// Copyright (c) 2026 sarkikarl — https://github.com/sarkikarl/shmsock
//
// shmsock: inspect, debug and poke shared-memory channels from the command line.
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "shmsock/shmsock.hpp"

namespace {

using namespace std::chrono_literals;
using shmsock::Message;
using shmsock::Pattern;
using shmsock::Role;

constexpr const char* kUsage = R"(shmsock — inspect and use shared-memory channels

usage:
  shmsock list                         list channels on this machine
  shmsock info <name>                  settings, participants and ring usage of a channel
  shmsock peek <name> [-n N] [--format F]
                                       show buffered messages without consuming them
  shmsock listen <name> [--role R] [-n N] [--timeout SEC] [--format F]
                                       join and print messages as they arrive (Ctrl+C stops)
  shmsock send <name> [--role R] [--tag N] [--hex HEX | --file PATH | TEXT...] [--reply SEC]
                                       join and send one message (stdin if nothing is given);
                                       --reply waits for a Client's reply
  shmsock rm <name>...                 remove channel names (connected sockets keep working)
  shmsock clean                        remove channels whose processes all died
  shmsock version

options:
  --role R      pair | publisher | subscriber | server | client | queue-writer | queue-reader
                (default: picked from the existing channel)
  --format F    auto | text | hex | raw     (default auto: text if printable, else hex)
  -n N          stop after N messages
)";

std::atomic<bool> g_interrupted{false};

void on_signal(int) {
  g_interrupted = true;
}

struct Args {
  std::string command;
  std::vector<std::string> positional;
  std::map<std::string, std::string> options;
};

[[noreturn]] void fail(const std::string& message) {
  std::cerr << "shmsock: " << message << "\n";
  std::exit(2);
}

Args parse_args(int argc, char** argv) {
  Args args;
  if (argc < 2) {
    std::cout << kUsage;
    std::exit(0);
  }
  args.command = argv[1];
  static const std::vector<std::string> kValueOptions = {"--role", "-n",    "--timeout", "--format",
                                                         "--tag",  "--hex", "--file",    "--reply"};
  for (int i = 2; i < argc; ++i) {
    const std::string a = argv[i];
    if (std::find(kValueOptions.begin(), kValueOptions.end(), a) != kValueOptions.end()) {
      if (i + 1 >= argc) fail("option " + a + " needs a value");
      args.options[a] = argv[++i];
    } else if (a == "-h" || a == "--help") {
      std::cout << kUsage;
      std::exit(0);
    } else if (a.size() > 1 && a[0] == '-' && a != "-") {
      fail("unknown option " + a + " (see `shmsock --help`)");
    } else {
      args.positional.push_back(a);
    }
  }
  return args;
}

std::optional<std::string> option(const Args& args, const std::string& name) {
  auto it = args.options.find(name);
  if (it == args.options.end()) return std::nullopt;
  return it->second;
}

long number_option(const Args& args, const std::string& name, long fallback) {
  const auto value = option(args, name);
  if (!value) return fallback;
  try {
    return std::stol(*value);
  } catch (...) {
    fail(name + " expects a number, got '" + *value + "'");
  }
}

const std::string& channel_name(const Args& args) {
  if (args.positional.empty()) fail("`shmsock " + args.command + "` needs a channel name");
  return args.positional.front();
}

std::string human_bytes(std::uint64_t bytes) {
  const char* units[] = {"B", "KiB", "MiB", "GiB", "TiB"};
  double value = static_cast<double>(bytes);
  int unit = 0;
  while (value >= 1024.0 && unit < 4) {
    value /= 1024.0;
    ++unit;
  }
  char buffer[32];
  std::snprintf(buffer, sizeof buffer, unit == 0 ? "%.0f %s" : "%.1f %s", value, units[unit]);
  return buffer;
}

Role parse_role(const std::string& text) {
  static const std::map<std::string, Role> kRoles = {
      {"pair", Role::Pair},          {"publisher", Role::Publisher},
      {"pub", Role::Publisher},      {"subscriber", Role::Subscriber},
      {"sub", Role::Subscriber},     {"server", Role::Server},
      {"client", Role::Client},      {"queue-writer", Role::QueueWriter},
      {"writer", Role::QueueWriter}, {"queue-reader", Role::QueueReader},
      {"reader", Role::QueueReader},
  };
  auto it = kRoles.find(text);
  if (it == kRoles.end()) fail("unknown role '" + text + "' (see `shmsock --help`)");
  return it->second;
}

/// The role to use: --role, or the natural reading/writing role for the existing channel.
Role pick_role(const Args& args, const std::string& name, bool for_sending) {
  if (const auto role = option(args, "--role")) return parse_role(*role);
  const auto info = shmsock::channel_info(name);
  if (!info) fail("no channel '" + name + "' (pass --role to create it)");
  switch (info->pattern) {
    case Pattern::Pair:
      return Role::Pair;
    case Pattern::PubSub:
      return for_sending ? Role::Publisher : Role::Subscriber;
    case Pattern::Queue:
      return for_sending ? Role::QueueWriter : Role::QueueReader;
    case Pattern::Server:
      if (for_sending) return Role::Client;
      fail("replies on server channel '" + name +
           "' are private to each client; use `shmsock peek` to look at requests");
  }
  fail("unknown channel pattern");
}

bool printable(std::span<const std::byte> bytes) {
  return std::all_of(bytes.begin(), bytes.end(), [](std::byte b) {
    const auto c = static_cast<unsigned char>(b);
    return c == '\n' || c == '\r' || c == '\t' || (c >= 0x20 && c != 0x7F);
  });
}

void print_hex(std::span<const std::byte> bytes) {
  for (std::size_t row = 0; row < bytes.size(); row += 16) {
    std::printf("    %08zx  ", row);
    for (std::size_t i = row; i < row + 16; ++i) {
      if (i < bytes.size()) {
        std::printf("%02x ", static_cast<unsigned>(bytes[i]));
      } else {
        std::printf("   ");
      }
    }
    std::printf(" |");
    for (std::size_t i = row; i < std::min(row + 16, bytes.size()); ++i) {
      const auto c = static_cast<unsigned char>(bytes[i]);
      std::putchar(std::isprint(c) != 0 ? c : '.');
    }
    std::printf("|\n");
  }
}

void print_message(const Message& m, const std::string& format, const std::string& prefix = "") {
  if (format == "raw") {
    std::fwrite(m.data(), 1, m.size(), stdout);
    std::fflush(stdout);
    return;
  }
  std::printf("%sseq=%llu tag=%u from=#%u.%u %zu bytes", prefix.c_str(),
              static_cast<unsigned long long>(m.seq()), m.tag(), m.sender().slot,
              m.sender().generation, m.size());
  if (m.missed() != 0)
    std::printf(" (missed %llu before)", static_cast<unsigned long long>(m.missed()));
  const bool as_text = format == "text" || (format == "auto" && printable(m.bytes()));
  if (as_text) {
    std::printf(": %.*s\n", static_cast<int>(m.size()), reinterpret_cast<const char*>(m.data()));
  } else {
    std::printf("\n");
    print_hex(m.bytes());
  }
  std::fflush(stdout);
}

std::string format_option(const Args& args) {
  const std::string format = option(args, "--format").value_or("auto");
  if (format != "auto" && format != "text" && format != "hex" && format != "raw") {
    fail("--format must be auto, text, hex or raw");
  }
  return format;
}

std::vector<std::byte> parse_hex(const std::string& hex) {
  std::string digits;
  for (const char c : hex) {
    if (std::isxdigit(static_cast<unsigned char>(c)) != 0) {
      digits += c;
    } else if (c != ' ' && c != ':' && c != '-') {
      fail(std::string("--hex: unexpected character '") + c + "'");
    }
  }
  if (digits.size() % 2 != 0) fail("--hex needs an even number of hex digits");
  std::vector<std::byte> out;
  for (std::size_t i = 0; i < digits.size(); i += 2) {
    out.push_back(static_cast<std::byte>(std::stoi(digits.substr(i, 2), nullptr, 16)));
  }
  return out;
}

// --- commands --------------------------------------------------------------------------------

int cmd_list() {
  const auto names = shmsock::list_channels();
  if (names.empty()) {
    std::printf("no channels in %s\n", std::string(shmsock::shm_directory()).c_str());
    return 0;
  }
  std::printf("%-32s %-8s %-11s %10s %7s %10s  %s\n", "NAME", "PATTERN", "ON FULL", "CAPACITY",
              "PEERS", "BUFFERED", "STATE");
  for (const auto& name : names) {
    std::optional<shmsock::ChannelInfo> info;
    try {
      info = shmsock::channel_info(name);
    } catch (const shmsock::Error& e) {
      std::printf("%-32s (unreadable: %s)\n", name.c_str(), e.what());
      continue;
    }
    if (!info) continue;
    std::uint64_t buffered = 0;
    for (std::size_t i = 0; i < info->rings.size(); ++i) {
      const auto& r = info->rings[i];
      buffered += info->pattern == Pattern::PubSub ? r.used : r.head - r.consumer_cursor;
    }
    const auto alive = std::count_if(info->peers.begin(), info->peers.end(),
                                     [](const shmsock::PeerInfo& p) { return p.alive; });
    std::printf("%-32s %-8s %-11s %10s %3ld/%-3zu %10s  %s\n", name.c_str(),
                std::string(shmsock::to_string(info->pattern)).c_str(),
                std::string(shmsock::to_string(info->on_full)).c_str(),
                human_bytes(info->capacity).c_str(), static_cast<long>(alive), info->peers.size(),
                human_bytes(buffered).c_str(), info->stale ? "stale (shmsock clean)" : "ok");
  }
  return 0;
}

int cmd_info(const Args& args) {
  const auto& name = channel_name(args);
  const auto info = shmsock::channel_info(name);
  if (!info) fail("no channel '" + name + "'");
  std::printf("channel      %s\n", info->name.c_str());
  std::printf("file         %s (%s, mode %03o)\n", info->path.c_str(),
              human_bytes(info->file_bytes).c_str(), info->permissions);
  std::printf("pattern      %s\n", std::string(shmsock::to_string(info->pattern)).c_str());
  std::printf("on full      %s\n", std::string(shmsock::to_string(info->on_full)).c_str());
  std::printf("capacity     %s per ring (largest message %zu bytes)\n",
              human_bytes(info->capacity).c_str(), info->capacity - 32);
  std::printf("max peers    %u\n", info->max_peers);
  std::printf("created by   pid %d\n", info->creator_pid);
  std::printf("state        %s\n", info->stale ? "stale: every participant died" : "ok");

  std::printf("\nparticipants (%zu)\n", info->peers.size());
  std::printf("  %-10s %-12s %8s %-6s %10s %10s %8s\n", "ID", "ROLE", "PID", "ALIVE", "SENT",
              "RECEIVED", "MISSED");
  for (const auto& p : info->peers) {
    const std::string id = "#" + std::to_string(p.id.slot) + "." + std::to_string(p.id.generation);
    std::printf("  %-10s %-12s %8d %-6s %10llu %10llu %8llu\n", id.c_str(),
                std::string(shmsock::to_string(p.role)).c_str(), p.pid, p.alive ? "yes" : "NO",
                static_cast<unsigned long long>(p.sent),
                static_cast<unsigned long long>(p.received),
                static_cast<unsigned long long>(p.missed));
  }

  std::printf("\nrings\n");
  std::printf("  %-14s %12s %12s %12s\n", "RING", "MESSAGES", "BUFFERED", "UNREAD");
  for (std::size_t i = 0; i < info->rings.size(); ++i) {
    const auto& r = info->rings[i];
    if (info->pattern == Pattern::Server && i > 0 && r.messages == 0) continue;
    std::string label;
    switch (info->pattern) {
      case Pattern::Pair:
        label = "from slot " + std::to_string(i);
        break;
      case Pattern::Server:
        label = i == 0 ? "requests" : "replies -> #" + std::to_string(i);
        break;
      default:
        label = "main";
    }
    const std::string unread =
        info->pattern == Pattern::PubSub ? "-" : human_bytes(r.head - r.consumer_cursor);
    std::printf("  %-14s %12llu %12s %12s\n", label.c_str(),
                static_cast<unsigned long long>(r.messages), human_bytes(r.used).c_str(),
                unread.c_str());
  }
  return 0;
}

int cmd_peek(const Args& args) {
  const auto& name = channel_name(args);
  if (!shmsock::channel_info(name)) fail("no channel '" + name + "'");
  const auto limit = number_option(args, "-n", 16);
  if (limit <= 0) fail("-n must be positive");
  const auto format = format_option(args);
  const auto messages = shmsock::peek_channel(name, static_cast<std::size_t>(limit));
  if (messages.empty()) {
    std::printf("no buffered messages in '%s'\n", name.c_str());
    return 0;
  }
  for (const auto& m : messages)
    print_message(m.message, format, "[ring " + std::to_string(m.ring) + "] ");
  return 0;
}

int cmd_listen(const Args& args) {
  const auto& name = channel_name(args);
  const Role role = pick_role(args, name, /*for_sending=*/false);
  const long limit = number_option(args, "-n", -1);
  const long timeout_s = number_option(args, "--timeout", -1);
  const auto format = format_option(args);

  auto socket = shmsock::setup(name, role);
  if (format != "raw") {
    std::fprintf(stderr, "listening on '%s' as %s (Ctrl+C to stop)\n", name.c_str(),
                 std::string(shmsock::to_string(role)).c_str());
  }
  long count = 0;
  auto last_message = std::chrono::steady_clock::now();
  while (!g_interrupted && (limit < 0 || count < limit)) {
    std::optional<Message> m;
    try {
      m = socket.read(100ms);
    } catch (const shmsock::PeerLost& e) {
      std::fprintf(stderr, "%s\n", e.what());
      continue;
    }
    if (m) {
      print_message(*m, format);
      ++count;
      last_message = std::chrono::steady_clock::now();
    } else if (timeout_s >= 0 &&
               std::chrono::steady_clock::now() - last_message > std::chrono::seconds(timeout_s)) {
      std::fprintf(stderr, "no message for %lds, giving up\n", timeout_s);
      return 1;
    }
  }
  return 0;
}

int cmd_send(const Args& args) {
  const auto& name = channel_name(args);
  const Role role = pick_role(args, name, /*for_sending=*/true);
  const auto tag = static_cast<std::uint32_t>(number_option(args, "--tag", 0));

  std::vector<std::byte> payload;
  if (const auto hex = option(args, "--hex")) {
    payload = parse_hex(*hex);
  } else if (const auto file = option(args, "--file")) {
    std::ifstream in(*file, std::ios::binary);
    if (!in) fail("cannot read " + *file);
    const std::string data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    const auto* bytes = reinterpret_cast<const std::byte*>(data.data());
    payload.assign(bytes, bytes + data.size());
  } else if (args.positional.size() > 1) {
    std::string text;
    for (std::size_t i = 1; i < args.positional.size(); ++i) {
      if (i > 1) text += ' ';
      text += args.positional[i];
    }
    const auto* bytes = reinterpret_cast<const std::byte*>(text.data());
    payload.assign(bytes, bytes + text.size());
  } else {
    const std::string data((std::istreambuf_iterator<char>(std::cin)),
                           std::istreambuf_iterator<char>());
    const auto* bytes = reinterpret_cast<const std::byte*>(data.data());
    payload.assign(bytes, bytes + data.size());
  }

  auto socket = shmsock::setup(name, role);
  socket.send_bytes(payload, tag);

  const auto peers = socket.peers();
  auto has = [&](Role r) {
    return std::any_of(peers.begin(), peers.end(),
                       [&](const shmsock::PeerInfo& p) { return p.role == r && p.alive; });
  };
  if (role == Role::Publisher && !has(Role::Subscriber)) {
    std::fprintf(stderr, "note: no subscribers are connected, so nobody received it\n");
  } else if (role == Role::QueueWriter && peers.size() == 1) {
    std::fprintf(stderr,
                 "warning: queue '%s' has no reader; the message is lost when this command exits\n",
                 name.c_str());
  } else if (role == Role::Pair && peers.size() == 1) {
    std::fprintf(stderr,
                 "warning: pair '%s' has no peer; the message is lost when this command exits\n",
                 name.c_str());
  }

  if (const auto reply_s = option(args, "--reply")) {
    if (role != Role::Client) fail("--reply only makes sense for a client of a server channel");
    const long seconds = number_option(args, "--reply", 5);
    auto reply = socket.read(std::chrono::seconds(seconds));
    if (!reply) {
      std::fprintf(stderr, "no reply within %lds\n", seconds);
      return 1;
    }
    print_message(*reply, format_option(args));
  }
  return 0;
}

int cmd_rm(const Args& args) {
  if (args.positional.empty()) fail("`shmsock rm` needs at least one channel name");
  int status = 0;
  for (const auto& name : args.positional) {
    if (shmsock::remove_channel(name)) {
      std::printf("removed %s\n", name.c_str());
    } else {
      std::fprintf(stderr, "no channel '%s'\n", name.c_str());
      status = 1;
    }
  }
  return status;
}

int cmd_clean() {
  const auto removed = shmsock::remove_stale_channels();
  std::printf("removed %zu stale channel%s\n", removed, removed == 1 ? "" : "s");
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const Args args = parse_args(argc, argv);
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  try {
    if (args.command == "list" || args.command == "ls") return cmd_list();
    if (args.command == "info") return cmd_info(args);
    if (args.command == "peek") return cmd_peek(args);
    if (args.command == "listen") return cmd_listen(args);
    if (args.command == "send") return cmd_send(args);
    if (args.command == "rm") return cmd_rm(args);
    if (args.command == "clean") return cmd_clean();
    if (args.command == "version" || args.command == "--version") {
      std::printf("shmsock %s\n", shmsock::kVersion);
      return 0;
    }
    if (args.command == "help" || args.command == "--help" || args.command == "-h") {
      std::cout << kUsage;
      return 0;
    }
    fail("unknown command '" + args.command + "' (see `shmsock --help`)");
  } catch (const shmsock::Error& e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
}
