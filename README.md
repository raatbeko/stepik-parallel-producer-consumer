# Producer / consumer on pthreads

Solution to the Stepik task 4.8 "Condition variables" of the course
"Параллельное программирование". GitHub Classroom, where the task used to be
submitted, was retired on 28 Aug 2026, so the solution lives here.

## Threads

- **main**: reads `<consumers> <max_sleep_ms>` from the first line, starts the
  threads with `run_threads`, prints the total sum.
- **producer**: reads space-separated numbers from stdin as a stream (4 KiB
  buffer, the file is never loaded into memory) up to `\n`, and publishes each
  value to the shared variable, waiting until a consumer has taken it.
- **consumers (N)**: `consumer_routine(SharedValue*)` waits on a condition
  variable, takes the value (so no two consumers count the same value), adds it
  to its partial sum, then sleeps a random `0..max_sleep_ms` ms outside the
  lock. Returns its partial sum. Cancellation is disabled, so the interruptor
  cannot stop it.
- **interruptor**: while updates go on, picks a random consumer before each
  attempt and calls `pthread_cancel` on it; exits after the producer's last
  update. It also wakes the producer's waits when a stop was requested.

## SIGTERM

SIGTERM is blocked in every thread except the producer. The handler only sets a
`volatile std::sig_atomic_t` flag (signal-safe). Without `SA_RESTART`, a
blocking `read()` in the producer returns `EINTR`, the producer finishes, and
the program prints the sum of what was read so far.

Only pthread API is used for synchronisation. Errors give a non-zero exit code;
`-debug` prints `(tid, partial_sum)` to stderr.

## Build and test

```sh
make test   # functional tests
make tsan   # same tests under ThreadSanitizer
make asan   # AddressSanitizer + UBSan
```
