#pragma once

#include <pthread.h>

#include <csignal>
#include <cstdio>

// Shared state between producer, consumers and interruptor.
struct SharedValue {
  pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
  pthread_cond_t value_ready = PTHREAD_COND_INITIALIZER;     // producer -> consumers
  pthread_cond_t value_consumed = PTHREAD_COND_INITIALIZER;  // consumers -> producer

  long long value = 0;    // the shared variable updated by the producer
  bool has_value = false; // value is published and not yet taken
  bool finished = false;  // producer made its last update
};

// Upper bound of consumer sleep in milliseconds (0 is allowed).
void set_max_sleep_ms(int ms);

// Turns on debug output of "(tid, partial_sum)" to stderr after each update.
void set_debug(bool enabled);

// Set from the SIGTERM handler; read by all threads. Accessed only through
// the lock-free (hence async-signal-safe) atomic helpers below.
extern volatile std::sig_atomic_t g_stop_requested;

inline void request_stop() { __atomic_store_n(&g_stop_requested, 1, __ATOMIC_SEQ_CST); }
inline bool stop_requested() { return __atomic_load_n(&g_stop_requested, __ATOMIC_SEQ_CST) != 0; }

// Producer reads space separated numbers from `input` (a raw fd) until '\n',
// EOF or SIGTERM and publishes them one by one.
void* producer_routine(void* arg);

// Consumer: takes values published by the producer and sums them.
// `arg` is a pointer to SharedValue. Returns heap allocated long long with
// the partial sum (caller frees).
void* consumer_routine(void* arg);

// Interruptor: keeps trying to cancel a random consumer while the producer
// is still updating the value.
void* consumer_interruptor_routine(void* arg);

// Starts producer, interruptor and `consumers` consumer threads reading from
// file descriptor `input_fd`, waits for them and returns the total sum.
// Returns 0 and sets *ok=false on errors.
long long run_threads(int consumers, int input_fd, bool* ok);

// Pieces exposed for tests.
int get_tid();
