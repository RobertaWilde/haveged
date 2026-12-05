/*
 * Water level state machine and strength aware take tests.
 */
#include "config.h"
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "havege.h"

#define CAPACITY   32768
#define THREADS    8
#define THREAD_TAKES 128
#define THREAD_SIZE  32

static int failures;
static int alert_count;

static void count_alert(const char *format, ...)
{
   va_list ap;

   (void)format;
   va_start(ap, format);
   va_end(ap);
   alert_count += 1;
}

static void check(int condition, const char *message)
{
   if (!condition) {
      fprintf(stderr, "FAIL: %s\n", message);
      failures += 1;
      }
}

static double milliseconds(void)
{
   struct timespec ts;

   (void)clock_gettime(CLOCK_MONOTONIC, &ts);
   return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}

static H_PTR create_handle(H_UINT low, H_UINT high)
{
   H_PARAMS params;
   H_PTR handle;

   memset(&params, 0, sizeof(params));
   params.collectSize   = CAPACITY;
   params.testSpec      = "";
   params.poolLowWater  = low;
   params.poolHighWater = high;
   params.strength      = H_STRENGTH_NORMAL;
   params.alert_out     = count_alert;
   handle = havege_create(&params);
   if (NULL == handle || H_NOERR != handle->error)
      return NULL;
   if (0 != havege_run(handle)) {
      havege_destroy(handle);
      return NULL;
      }
   return handle;
}

static void test_classifier(void)
{
   check(havege_pool_classify(1024, 64, 1024) == H_POOL_STATE_READY,
      "level exactly at high watermark is READY");
   check(havege_pool_classify(1023, 64, 1024) == H_POOL_STATE_LOW,
      "level just below high watermark is LOW");
   check(havege_pool_classify(64, 64, 1024) == H_POOL_STATE_LOW,
      "level exactly at low watermark is LOW");
   check(havege_pool_classify(63, 64, 1024) == H_POOL_STATE_CRITICAL,
      "level below low watermark is CRITICAL");
   check(havege_pool_classify(0, 64, 1024) == H_POOL_STATE_EMPTY,
      "level zero is EMPTY");
}

static void test_exact_watermarks(void)
{
   H_PTR handle;
   H_UINT *buffer;
   H_RNG_STATUS status;
   H_UINT capacity;

   handle = create_handle(64, 1024);
   check(NULL != handle, "create handle for watermark test");
   if (NULL == handle)
      return;
   buffer = (H_UINT *)malloc(CAPACITY * sizeof(H_UINT));
   check(NULL != buffer, "allocate take buffer");
   capacity = havege_pool_capacity(handle);

   check(havege_rng_ex(handle, buffer, capacity - 64,
         H_STRENGTH_BEST_EFFORT, &status) == (int)(capacity - 64),
      "fill pool to exact low watermark");
   check(havege_pool_level(handle) == 64, "water level equals low");
   check(havege_pool_state(handle) == H_POOL_STATE_LOW,
      "exact low watermark state is LOW");
   check(0 == havege_pool_would_block(handle, 1, H_STRENGTH_NORMAL),
      "normal take does not block at exact low watermark");
   check(havege_pool_would_block(handle, 1, H_STRENGTH_HIGH),
      "high take blocks at exact low watermark");
   check(havege_rng_ex(handle, buffer, 1, H_STRENGTH_NORMAL, &status) == 1,
      "normal take succeeds at exact low watermark");
   check(0 == status.degraded, "exact low watermark is not degraded");
   havege_destroy(handle);

   handle = create_handle(64, 1024);
   check(NULL != handle, "create handle for high watermark test");
   if (NULL == handle) {
      free(buffer);
      return;
      }
   capacity = havege_pool_capacity(handle);
   check(havege_rng_ex(handle, buffer, capacity - 1024,
         H_STRENGTH_BEST_EFFORT, &status) == (int)(capacity - 1024),
      "fill pool to exact high watermark");
   check(havege_pool_level(handle) == 1024, "water level equals high");
   check(havege_pool_state(handle) == H_POOL_STATE_READY,
      "exact high watermark state is READY");
   check(0 == havege_pool_would_block(handle, 1, H_STRENGTH_HIGH),
      "high take does not block at exact high watermark");
   check(havege_rng_ex(handle, buffer, 1, H_STRENGTH_HIGH, &status) == 1,
      "high take succeeds at exact high watermark");
   check(0 == status.degraded && 0 == status.blocked,
      "exact high watermark is neither degraded nor blocked");
   havege_destroy(handle);
   free(buffer);
}

static void test_drain_and_strength(void)
{
   H_PTR handle;
   H_UINT *buffer;
   H_RNG_STATUS status;
   H_POOL_STATUS pool;
   H_UINT capacity;
   H_UINT available;

   handle = create_handle(64, 1024);
   check(NULL != handle, "create handle for drain test");
   if (NULL == handle)
      return;
   buffer = (H_UINT *)malloc(CAPACITY * sizeof(H_UINT));
   check(NULL != buffer, "allocate drain buffer");
   capacity = havege_pool_capacity(handle);
   alert_count = 0;

   check(havege_rng_ex(handle, buffer, capacity, H_STRENGTH_BEST_EFFORT,
         &status) == (int)capacity, "drain the entire pool");
   check(0 == havege_pool_level(handle), "drained water level is zero");
   check(H_POOL_STATE_EMPTY == havege_pool_state(handle),
      "drained state is EMPTY");
   check(havege_pool_status(handle, &pool) && H_POOL_STATE_EMPTY == pool.state,
      "status reports EMPTY after drain");
   check(pool.alerts > 0 && alert_count > 0, "drain emitted an alert");
   check(havege_pool_would_block(handle, 1, H_STRENGTH_NORMAL),
      "empty pool blocks normal take");

   check(havege_rng_ex(handle, buffer, 1, H_STRENGTH_HIGH, &status) == 1,
      "high strength refills an empty pool");
   check(0 == status.degraded && 1 == status.blocked,
      "high strength records the refill decision");
   check(H_POOL_STATE_READY == havege_pool_state(handle),
      "high strength refill leaves READY state");

   available = havege_pool_level(handle);
   check(havege_rng_ex(handle, buffer, available, H_STRENGTH_BEST_EFFORT,
         &status) == (int)available, "drain pool before strict test");
   check(havege_rng_ex(handle, buffer, 1, H_STRENGTH_STRICT, &status) == -1,
      "strict strength fails on an empty pool");
   check(H_EBLOCKED == handle->error && 1 == status.blocked,
      "strict failure reports H_EBLOCKED");
   havege_destroy(handle);
   free(buffer);
}

static void *thread_take(void *argument)
{
   H_PTR handle = (H_PTR)argument;
   H_UINT *buffer;
   H_RNG_STATUS status;
   int i;

   buffer = (H_UINT *)malloc(THREAD_SIZE * sizeof(H_UINT));
   if (NULL == buffer)
      return (void *)1;
   for (i=0;i<THREAD_TAKES;i++) {
      if (havege_rng_ex(handle, buffer, THREAD_SIZE, H_STRENGTH_NORMAL,
            &status) != THREAD_SIZE) {
         free(buffer);
         return (void *)1;
         }
      }
   free(buffer);
   return NULL;
}

static void test_concurrent_takes(void)
{
   H_PTR handle;
   pthread_t threads[THREADS];
   void *result;
   int i;

   handle = create_handle(64, 1024);
   check(NULL != handle, "create handle for concurrent test");
   if (NULL == handle)
      return;
   for (i=0;i<THREADS;i++)
      check(0 == pthread_create(&threads[i], NULL, thread_take, handle),
         "start concurrent take thread");
   for (i=0;i<THREADS;i++) {
      check(0 == pthread_join(threads[i], &result), "join take thread");
      check(NULL == result, "concurrent take succeeded");
      }
   havege_destroy(handle);
}

static void test_performance(void)
{
   H_PTR handle;
   double start;
   double elapsed;
   int i;

   handle = create_handle(64, 1024);
   check(NULL != handle, "create handle for performance test");
   if (NULL == handle)
      return;
   start = milliseconds();
   for (i=0;i<1000000;i++)
      (void)havege_pool_state(handle);
   elapsed = milliseconds() - start;
   fprintf(stderr, "1M water level checks: %.3f ms\n", elapsed);
   check(elapsed < 100.0, "1M water level checks under 100 ms");
   havege_destroy(handle);
}

int main(void)
{
   test_classifier();
   test_exact_watermarks();
   test_drain_and_strength();
   test_concurrent_takes();
   test_performance();
   if (failures) {
      fprintf(stderr, "%d entropy pool test(s) failed\n", failures);
      return 1;
      }
   return 0;
}
