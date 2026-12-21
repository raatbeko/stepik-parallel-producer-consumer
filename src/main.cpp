#include <unistd.h>

#include <csignal>
#include <cstdio>
#include <cstring>

#include "producer_consumer.h"

namespace {

void on_sigterm(int) { g_stop_requested = 1; }

// Reads one decimal integer from fd 0 byte by byte, so nothing after the
// first line's numbers is consumed. Returns false on EOF/garbage.
bool read_int(int* out, bool* line_end) {
  char c;
  int v = 0;
  bool any = false;
  *line_end = false;
  for (;;) {
    ssize_t n = read(STDIN_FILENO, &c, 1);
    if (n <= 0) return any ? (*out = v, true) : false;
    if (c >= '0' && c <= '9') {
      v = v * 10 + (c - '0');
      any = true;
    } else if (any) {
      *line_end = (c == '\n');
      *out = v;
      return true;
    } else if (c != ' ' && c != '\t' && c != '\r' && c != '\n') {
      return false;
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "-debug") == 0) set_debug(true);
  }

  // Block SIGTERM in every thread; the producer unblocks it for itself.
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &set, nullptr);

  struct sigaction sa {};
  sa.sa_handler = on_sigterm;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;  // no SA_RESTART: blocking read() returns EINTR
  sigaction(SIGTERM, &sa, nullptr);

  int consumers = 0;
  int max_sleep = 0;
  bool line_end = false;
  if (!read_int(&consumers, &line_end) || line_end ||
      !read_int(&max_sleep, &line_end) || consumers <= 0) {
    std::fprintf(stderr, "usage: first line \"<consumers> <max_sleep_ms>\"\n");
    return 1;
  }
  if (!line_end) {
    // skip the rest of the first line
    char c;
    while (read(STDIN_FILENO, &c, 1) == 1 && c != '\n') {
    }
  }
  set_max_sleep_ms(max_sleep);

  bool ok = true;
  long long total = run_threads(consumers, STDIN_FILENO, &ok);
  if (!ok) return 2;
  std::printf("%lld\n", total);
  return 0;
}
