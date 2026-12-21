#include "producer_consumer.h"

#include <errno.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <cstdlib>
#include <vector>

volatile std::sig_atomic_t g_stop_requested = 0;

namespace {

int g_max_sleep_ms = 0;
bool g_debug = false;

// Arguments passed to the producer and interruptor.
struct ProducerArgs {
  SharedValue* shared;
  int input_fd;
};

struct InterruptorArgs {
  SharedValue* shared;
  std::vector<pthread_t>* consumers;
};

std::atomic<int> g_next_tid{0};
thread_local int t_tid = 0;

// Sleeps for `ms` milliseconds, resuming after signal interruptions.
void sleep_ms(int ms) {
  if (ms <= 0) return;
  timespec req{ms / 1000, static_cast<long>(ms % 1000) * 1000000L};
  timespec rem{};
  while (nanosleep(&req, &rem) == -1 && errno == EINTR) req = rem;
}

// Random number in [0, max] using a per-thread seed.
int random_upto(unsigned* seed, int max) {
  if (max <= 0) return 0;
  return static_cast<int>(rand_r(seed) % static_cast<unsigned>(max + 1));
}

// Publishes one value and waits until a consumer has taken it, so no value is
// counted twice and none is lost. Returns false if the run was stopped.
bool publish(SharedValue* s, long long v) {
  pthread_mutex_lock(&s->mutex);
  while (s->has_value && !stop_requested()) {
    pthread_cond_wait(&s->value_consumed, &s->mutex);
  }
  if (stop_requested()) {
    pthread_mutex_unlock(&s->mutex);
    return false;
  }
  s->value = v;
  s->has_value = true;
  pthread_cond_signal(&s->value_ready);
  pthread_mutex_unlock(&s->mutex);
  return true;
}

void finish(SharedValue* s) {
  pthread_mutex_lock(&s->mutex);
  // Let consumers drain the last value unless we are stopping.
  while (s->has_value && !stop_requested()) {
    pthread_cond_wait(&s->value_consumed, &s->mutex);
  }
  s->finished = true;
  pthread_cond_broadcast(&s->value_ready);
  pthread_cond_broadcast(&s->value_consumed);
  pthread_mutex_unlock(&s->mutex);
}

}  // namespace

void set_max_sleep_ms(int ms) { g_max_sleep_ms = ms < 0 ? 0 : ms; }
void set_debug(bool enabled) { g_debug = enabled; }

int get_tid() {
  if (t_tid == 0) t_tid = ++g_next_tid;
  return t_tid;
}

void* producer_routine(void* arg) {
  auto* a = static_cast<ProducerArgs*>(arg);
  SharedValue* s = a->shared;

  // Only this thread receives SIGTERM, so a blocking read() is interrupted.
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGTERM);
  pthread_sigmask(SIG_UNBLOCK, &set, nullptr);

  char buf[4096];
  long long current = 0;
  bool negative = false;
  bool in_number = false;
  bool done = false;

  while (!done && !stop_requested()) {
    ssize_t n = read(a->input_fd, buf, sizeof(buf));
    if (n < 0) {
      if (errno == EINTR) continue;  // signal: loop condition decides
      break;
    }
    if (n == 0) break;  // EOF
    for (ssize_t i = 0; i < n && !done; ++i) {
      char c = buf[i];
      if (c >= '0' && c <= '9') {
        current = current * 10 + (c - '0');
        in_number = true;
      } else if (c == '-' && !in_number) {
        negative = true;
      } else {
        if (in_number) {
          if (!publish(s, negative ? -current : current)) done = true;
        }
        current = 0;
        negative = false;
        in_number = false;
        if (c == '\n') done = true;
      }
    }
  }
  if (in_number && !stop_requested()) publish(s, negative ? -current : current);

  // Do not consume past '\n': remaining bytes stay in the kernel/file.
  finish(s);
  return nullptr;
}

void* consumer_routine(void* arg) {
  // Protect against pthread_cancel from the interruptor.
  pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, nullptr);

  auto* s = static_cast<SharedValue*>(arg);
  auto* sum = new long long(0);
  unsigned seed = static_cast<unsigned>(time(nullptr)) ^
                  static_cast<unsigned>(get_tid() * 2654435761u);

  for (;;) {
    pthread_mutex_lock(&s->mutex);
    while (!s->has_value && !s->finished) {
      pthread_cond_wait(&s->value_ready, &s->mutex);
    }
    if (!s->has_value) {  // finished and nothing left
      pthread_mutex_unlock(&s->mutex);
      break;
    }
    long long v = s->value;
    s->has_value = false;
    pthread_cond_signal(&s->value_consumed);
    pthread_mutex_unlock(&s->mutex);

    *sum += v;
    if (g_debug) fprintf(stderr, "(%d, %lld)\n", get_tid(), *sum);

    // Sleep outside the lock so other consumers keep working.
    sleep_ms(random_upto(&seed, g_max_sleep_ms));
  }
  return sum;
}

void* consumer_interruptor_routine(void* arg) {
  auto* a = static_cast<InterruptorArgs*>(arg);
  SharedValue* s = a->shared;
  unsigned seed = static_cast<unsigned>(time(nullptr)) ^ 0x9e3779b9u;
  const int n = static_cast<int>(a->consumers->size());

  for (;;) {
    pthread_mutex_lock(&s->mutex);
    bool finished = s->finished;
    pthread_mutex_unlock(&s->mutex);
    if (finished || n == 0) break;

    int idx = random_upto(&seed, n - 1);  // chosen before every attempt
    pthread_cancel((*a->consumers)[idx]);

    // Helper duty: forward a pending stop to the producer's waits.
    if (stop_requested()) {
      pthread_mutex_lock(&s->mutex);
      pthread_cond_broadcast(&s->value_consumed);
      pthread_mutex_unlock(&s->mutex);
    }
    sched_yield();
  }
  return nullptr;
}

long long run_threads(int consumers, int input_fd, bool* ok) {
  *ok = true;
  if (consumers <= 0) {
    *ok = false;
    return 0;
  }

  SharedValue shared;
  std::vector<pthread_t> consumer_threads(static_cast<size_t>(consumers));
  ProducerArgs pargs{&shared, input_fd};
  InterruptorArgs iargs{&shared, &consumer_threads};

  int created = 0;
  for (; created < consumers; ++created) {
    if (pthread_create(&consumer_threads[created], nullptr, consumer_routine,
                       &shared) != 0) {
      *ok = false;
      break;
    }
  }

  pthread_t producer{};
  pthread_t interruptor{};
  bool producer_started = false;
  bool interruptor_started = false;

  if (*ok) {
    consumer_threads.resize(static_cast<size_t>(created));
    producer_started =
        pthread_create(&producer, nullptr, producer_routine, &pargs) == 0;
    interruptor_started =
        producer_started && pthread_create(&interruptor, nullptr,
                                           consumer_interruptor_routine,
                                           &iargs) == 0;
    if (!producer_started || !interruptor_started) *ok = false;
  }

  if (!producer_started) finish(&shared);  // release consumers
  if (producer_started) pthread_join(producer, nullptr);
  if (interruptor_started) pthread_join(interruptor, nullptr);

  long long total = 0;
  for (int i = 0; i < created; ++i) {
    void* ret = nullptr;
    pthread_join(consumer_threads[i], &ret);
    if (ret != nullptr && ret != PTHREAD_CANCELED) {
      auto* part = static_cast<long long*>(ret);
      total += *part;
      delete part;
    } else {
      *ok = false;
    }
  }
  return total;
}
