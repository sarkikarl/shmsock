// SPDX-License-Identifier: MIT
// Stream 1080p RGB frames (6 MB each) without copying them: the camera writes straight into
// shared memory with a Loan, viewers read them in place with a View.
//
//   ./zero_copy_frames camera
//   ./zero_copy_frames viewer      (start several)
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

#include "shmsock/shmsock.hpp"

namespace {

constexpr std::uint32_t kWidth = 1920;
constexpr std::uint32_t kHeight = 1080;

struct FrameHeader {
  std::uint64_t number;
  std::uint32_t width;
  std::uint32_t height;
};
constexpr std::size_t kFrameBytes = sizeof(FrameHeader) + std::size_t{kWidth} * kHeight * 3;

volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) {
  g_stop = 1;
}

shmsock::Options channel_options() {
  shmsock::Options o;
  o.capacity = 4 * kFrameBytes;             // room for ~4 frames; rounded up to 32 MiB
  o.on_full = shmsock::OnFull::DropOldest;  // a slow viewer skips frames, the camera never waits
  return o;
}

int camera() {
  auto pub = shmsock::setup("example-frames", shmsock::Role::Publisher, channel_options());
  std::printf("camera: publishing %ux%u frames at 60 fps (Ctrl+C stops)\n", kWidth, kHeight);
  for (std::uint64_t n = 0; g_stop == 0; ++n) {
    shmsock::Loan loan = pub.loan(kFrameBytes);
    auto* header = reinterpret_cast<FrameHeader*>(loan.data());
    *header = FrameHeader{n, kWidth, kHeight};
    // "Render" directly into shared memory: one byte value per frame keeps it cheap.
    std::memset(loan.data() + sizeof(FrameHeader), static_cast<int>(n & 0xFF),
                kFrameBytes - sizeof(FrameHeader));
    loan.commit();
    std::this_thread::sleep_for(std::chrono::microseconds(16'667));
  }
  return 0;
}

int viewer() {
  auto sub = shmsock::setup("example-frames", shmsock::Role::Subscriber);
  std::printf("viewer: waiting for frames (Ctrl+C stops)\n");
  std::uint64_t frames = 0;
  std::uint64_t dropped = 0;
  auto window = std::chrono::steady_clock::now();
  while (g_stop == 0) {
    auto view = sub.read_view(std::chrono::milliseconds(200));
    if (!view) continue;
    const auto* header = reinterpret_cast<const FrameHeader*>(view->data());
    const auto first_pixel = static_cast<unsigned>(view->data()[sizeof(FrameHeader)]);
    const bool ok = view->intact() && first_pixel == (header->number & 0xFF);
    dropped += view->missed();
    ++frames;
    if (!ok)
      std::printf("frame %llu was overwritten while we looked at it\n",
                  static_cast<unsigned long long>(header->number));
    view->release();

    if (std::chrono::steady_clock::now() - window > std::chrono::seconds(1)) {
      std::printf("%llu fps, %llu frames skipped so far, %.1f MB/s without copying\n",
                  static_cast<unsigned long long>(frames), static_cast<unsigned long long>(dropped),
                  static_cast<double>(frames * kFrameBytes) / 1e6);
      frames = 0;
      window = std::chrono::steady_clock::now();
    }
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, on_signal);
  const std::string mode = argc > 1 ? argv[1] : "";
  try {
    if (mode == "camera") return camera();
    if (mode == "viewer") return viewer();
  } catch (const shmsock::Error& e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
  std::fprintf(stderr, "usage: %s camera|viewer\n", argv[0]);
  return 2;
}
