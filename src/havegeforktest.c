/*
 * Fork-safety and seed-record tests for libhavege.
 *
 * The tests exercise the process-bound seed record
 * (process_id / seed_generation / parent_pid) and the first-fetch
 * validation path:
 *
 *   1. take data immediately after fork() in the child
 *   2. consecutive forks (child and grandchild both inherit the record)
 *   3. take data after fork()+exec() (fresh process image)
 *   4. reseed failure (allocation denied) must stay visible and must not
 *      fall back to the inherited state
 *   5. fetch after 10000 forks must stay under the 1 second gate
 *
 * The program is self-contained: it links libhavege and reports failures
 * on stderr, exiting non-zero if any check fails.  With --exec-helper it
 * runs the exec() target used by the exec test.
 */
#include "config.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "havege.h"

#define TAKE_WORDS 16
#define FORK_COUNT 10000
#define MANY_CHILDREN 64
#define SEED_FAIL_EXTRA_BYTES (256UL * 1024UL)
#define SEED_FAIL_COLLECT_WORDS (4U * 1024U * 1024U)
#define PERF_LIMIT_MS 1000.0

typedef struct {
   int          ok;
   pid_t        process_id;
   pid_t        parent_pid;
   H_UINT       generation;
   H_UINT       inherited;
   H_UINT       reseeded;
   H_UINT       failed;
   H_UINT       unreset;
   H_UINT       error;
   H_UINT       data[TAKE_WORDS];
} TEST_RESULT;

static int failures;
static int checks;

static void check(int condition, const char *message)
{
   checks += 1;
   if (!condition) {
      failures += 1;
      fprintf(stderr, "FAIL: %s\n", message);
      }
}

static double milliseconds(void)
{
   struct timespec ts;

   (void)clock_gettime(CLOCK_MONOTONIC, &ts);
   return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}

static H_PTR create_handle(H_UINT collect_words)
{
   H_PARAMS params;
   H_PTR handle;

   memset(&params, 0, sizeof(params));
   params.collectSize = collect_words;
   params.ioSz        = TAKE_WORDS * sizeof(H_UINT);
   params.testSpec    = "";
   handle = havege_create(&params);
   if (NULL == handle || H_NOERR != handle->error) {
      if (NULL != handle)
         havege_destroy(handle);
      return NULL;
      }
   if (0 != havege_run(handle)) {
      havege_destroy(handle);
      return NULL;
      }
   return handle;
}

static H_PTR create_default_handle(void)
{
   return create_handle(1024);
}

/*
 * Perform one validated take and snapshot both the output words and the
 * seed record / counters.  Calling havege_fork_check() first makes a
 * forked multi-collector child install its private local collector so the
 * output buffer can be private; in the fleet owner it is a no-op and the
 * shared IPC buffer (handle->io_buf) is used.
 */
static TEST_RESULT take_result(H_PTR handle)
{
   TEST_RESULT result;
   H_SEED_STATUS status;
   H_UINT *buffer;
   int private_buffer = 0;

   memset(&result, 0, sizeof(result));
   (void)havege_fork_check(handle);
   if (NULL != handle->collector) {
      buffer = (H_UINT *)malloc(TAKE_WORDS * sizeof(H_UINT));
      if (NULL == buffer)
         return result;
      private_buffer = 1;
      }
   else {
      buffer = handle->io_buf;
      }
   if (0 == havege_seed_status(handle, &status)) {
      if (private_buffer)
         free(buffer);
      return result;
      }
   result.ok = (havege_rng(handle, buffer, TAKE_WORDS) == (int)TAKE_WORDS);
   memcpy(result.data, buffer, TAKE_WORDS * sizeof(H_UINT));
   if (private_buffer)
      free(buffer);
   (void)havege_seed_status(handle, &status);
   result.process_id  = status.record.process_id;
   result.parent_pid  = status.record.parent_pid;
   result.generation   = status.record.seed_generation;
   result.inherited   = status.inherited;
   result.reseeded    = status.reseeded;
   result.failed      = status.failed;
   result.unreset     = status.unreset;
   result.error       = handle->error;
   return result;
}

static int send_result(int fd, const TEST_RESULT *result)
{
   size_t total = 0;

   while (total < sizeof(*result)) {
      ssize_t written = write(fd, (const char *)result + total,
                              sizeof(*result) - total);
      if (written <= 0)
         return -1;
      total += (size_t)written;
      }
   return 0;
}

static int receive_result(int fd, TEST_RESULT *result)
{
   size_t total = 0;

   while (total < sizeof(*result)) {
      ssize_t got = read(fd, (char *)result + total, sizeof(*result) - total);
      if (got <= 0)
         return -1;
      total += (size_t)got;
      }
   return 0;
}

static int same_data(const TEST_RESULT *a, const TEST_RESULT *b)
{
   return 0 == memcmp(a->data, b->data, sizeof(a->data));
}

static int wait_child(pid_t child, int *exit_status)
{
   pid_t reaped;
   int status;

   reaped = waitpid(child, &status, 0);
   if (reaped != child)
      return -1;
   if (NULL != exit_status)
      *exit_status = status;
   return 0;
}

/* ------------------------------------------------------------------ */
/* Edge case 1: take immediately after fork                            */
/* ------------------------------------------------------------------ */
static void test_immediate_take_after_fork(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT parent;
   TEST_RESULT child;
   const pid_t driver_pid = getpid();
   pid_t child_pid;
   int fds[2];
   int status;

   check(NULL != handle, "immediate-fork: create handle");
   if (NULL == handle)
      return;
   check(0 == pipe(fds), "immediate-fork: create pipe");
   child_pid = fork();
   check(child_pid >= 0, "immediate-fork: fork child");
   if (child_pid == 0) {
      TEST_RESULT result = take_result(handle);
      (void)close(fds[0]);
      (void)send_result(fds[1], &result);
      _exit(0);
      }
   (void)close(fds[1]);
   parent = take_result(handle);
   check(0 == receive_result(fds[0], &child), "immediate-fork: receive child result");
   (void)close(fds[0]);
   check(0 == wait_child(child_pid, &status) && WIFEXITED(status),
      "immediate-fork: reap child");
   check(parent.ok && child.ok, "immediate-fork: both takes succeed");
   check(!same_data(&parent, &child),
      "immediate-fork: child output differs from parent inherited sequence");
   check(child.process_id == child_pid,
      "immediate-fork: record names the child process");
   check(child.parent_pid == driver_pid,
      "immediate-fork: record names the forking parent identifier");
   check(child.generation == parent.generation + 1,
      "immediate-fork: seed generation advances exactly one");
   check(child.inherited >= 1 && child.reseeded >= 1,
      "immediate-fork: inheritance detected and reseed counted");
   check(child.unreset == 0 && child.failed == 0,
      "immediate-fork: reset completed, no failure or unreset flag");
   check(parent.process_id == driver_pid && parent.generation == 1,
      "immediate-fork: parent record stays on generation 1");
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Edge case 1b: parent already consumed output before fork            */
/*                                                                     */
/* Without a reset the child inherits the filled collection buffer and */
/* the same read pointer, so its next words duplicate the parent's     */
/* continuation.  The fork validation must reseed the child instead.    */
/* ------------------------------------------------------------------ */
static void test_parent_takes_before_fork(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT pre;
   TEST_RESULT parent_post;
   TEST_RESULT child;
   const pid_t driver_pid = getpid();
   pid_t child_pid;
   int fds[2];
   int status;

   check(NULL != handle, "pre-fork-take: create handle");
   if (NULL == handle)
      return;
   pre = take_result(handle);
   check(pre.ok && pre.generation == 1, "pre-fork-take: parent consumes a batch");
   check(0 == pipe(fds), "pre-fork-take: create pipe");
   child_pid = fork();
   check(child_pid >= 0, "pre-fork-take: fork child");
   if (child_pid == 0) {
      TEST_RESULT result = take_result(handle);
      (void)close(fds[0]);
      (void)send_result(fds[1], &result);
      _exit(0);
      }
   (void)close(fds[1]);
   parent_post = take_result(handle);
   check(0 == receive_result(fds[0], &child), "pre-fork-take: receive child result");
   (void)close(fds[0]);
   check(0 == wait_child(child_pid, &status) && WIFEXITED(status),
      "pre-fork-take: reap child");
   check(parent_post.ok && child.ok, "pre-fork-take: both continues succeed");
   check(!same_data(&pre, &parent_post),
      "pre-fork-take: parent batches are sequential and distinct");
   check(!same_data(&child, &pre),
      "pre-fork-take: child does not repeat the parent's pre-fork batch");
   check(!same_data(&child, &parent_post),
      "pre-fork-take: child does not duplicate the parent's post-fork stream");
   check(child.process_id == child_pid && child.parent_pid == driver_pid,
      "pre-fork-take: child record identity and parent identifier");
   check(child.generation == pre.generation + 1,
      "pre-fork-take: child generation advances");
   check(child.inherited >= 1 && child.reseeded >= 1 && child.unreset == 0,
      "pre-fork-take: child detected inheritance and reset");
   check(parent_post.process_id == driver_pid && parent_post.generation == 1,
      "pre-fork-take: parent record unaffected by the fork");
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Edge case 2: consecutive forks (child then grandchild)             */
/* ------------------------------------------------------------------ */
static void test_consecutive_forks(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT parent;
   TEST_RESULT first;
   TEST_RESULT second;
   const pid_t driver_pid = getpid();
   pid_t child_pid;
   int fds[2];
   int status;

   check(NULL != handle, "consecutive-fork: create handle");
   if (NULL == handle)
      return;
   check(0 == pipe(fds), "consecutive-fork: create pipe");
   child_pid = fork();
   check(child_pid >= 0, "consecutive-fork: fork child");
   if (child_pid == 0) {
      pid_t grandchild_pid = fork();

      if (grandchild_pid == 0) {
         TEST_RESULT result = take_result(handle);
         (void)close(fds[0]);
         (void)send_result(fds[1], &result);
         _exit(0);
         }
      if (grandchild_pid > 0) {
         TEST_RESULT result = take_result(handle);
         int grand_status;

         (void)close(fds[0]);
         (void)send_result(fds[1], &result);
         (void)wait_child(grandchild_pid, &grand_status);
         _exit(0);
         }
      _exit(2);
      }
   (void)close(fds[1]);
   parent = take_result(handle);
   check(0 == receive_result(fds[0], &first), "consecutive-fork: receive result 1");
   check(0 == receive_result(fds[0], &second), "consecutive-fork: receive result 2");
   (void)close(fds[0]);
   check(0 == wait_child(child_pid, &status) && WIFEXITED(status),
      "consecutive-fork: reap child");
   check(first.ok && second.ok, "consecutive-fork: both descendants take succeed");
   check(!same_data(&parent, &first), "consecutive-fork: descendant 1 differs from parent");
   check(!same_data(&parent, &second), "consecutive-fork: descendant 2 differs from parent");
   check(!same_data(&first, &second), "consecutive-fork: descendants differ from each other");
   check(first.parent_pid == driver_pid && second.parent_pid == driver_pid,
      "consecutive-fork: both records name the owner of inherited state");
   check(first.generation == parent.generation + 1 &&
         second.generation == parent.generation + 1,
      "consecutive-fork: each unresolved inherited record advances one generation");
   check(first.inherited >= 1 && second.inherited >= 1,
      "consecutive-fork: both forks detected as inherited");
   check(first.unreset == 0 && second.unreset == 0,
      "consecutive-fork: both descendants finished resetting");
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Edge case 3: take after fork() + exec()                           */
/* ------------------------------------------------------------------ */
static void exec_helper(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT result;

   memset(&result, 0, sizeof(result));
   if (NULL != handle) {
      result = take_result(handle);
      havege_destroy(handle);
      }
   (void)send_result(STDOUT_FILENO, &result);
   _exit(result.ok ? 0 : 2);
}

static void test_exec_after_fork(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT parent;
   TEST_RESULT child;
   const pid_t driver_pid = getpid();
   pid_t child_pid;
   int fds[2];
   int status;

   check(NULL != handle, "exec-fork: create parent handle");
   if (NULL == handle)
      return;
   check(0 == pipe(fds), "exec-fork: create pipe");
   child_pid = fork();
   check(child_pid >= 0, "exec-fork: fork child");
   if (child_pid == 0) {
      (void)close(fds[0]);
      if (STDOUT_FILENO != dup2(fds[1], STDOUT_FILENO)) {
         TEST_RESULT failure;
         memset(&failure, 0, sizeof(failure));
         failure.error = (H_UINT)errno;
         (void)send_result(STDOUT_FILENO, &failure);
         _exit(2);
         }
      (void)close(fds[1]);
      execl("/proc/self/exe", "havegeforktest", "--exec-helper", (char *)NULL);
      {
         TEST_RESULT failure;
         memset(&failure, 0, sizeof(failure));
         failure.error = (H_UINT)errno;
         (void)send_result(STDOUT_FILENO, &failure);
      }
      _exit(2);
      }
   (void)close(fds[1]);
   parent = take_result(handle);
   check(0 == receive_result(fds[0], &child), "exec-fork: receive exec child result");
   (void)close(fds[0]);
   check(0 == wait_child(child_pid, &status) && WIFEXITED(status) &&
         0 == WEXITSTATUS(status),
      "exec-fork: exec helper exits successfully");
   check(child.ok, "exec-fork: exec child takes from a fresh seed");
   check(!same_data(&parent, &child), "exec-fork: exec output differs from parent");
   check(child.process_id == child_pid, "exec-fork: record names exec'd process");
   check(child.parent_pid == driver_pid, "exec-fork: record names the forking parent");
   check(1 == child.generation && 0 == child.inherited && 0 == child.unreset,
      "exec-fork: fresh image starts at generation 1 with no inheritance");
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Edge case 4: reseed failure must be detected and remain visible     */
/* ------------------------------------------------------------------ */
static unsigned long vm_bytes(void)
{
   FILE *file = fopen("/proc/self/statm", "r");
   unsigned long pages = 0;
   unsigned long resident = 0;

   if (NULL == file)
      return 0;
   if (2 != fscanf(file, "%lu %lu", &pages, &resident)) {
      (void)fclose(file);
      return 0;
      }
   (void)fclose(file);
   return pages * (unsigned long)sysconf(_SC_PAGESIZE);
}

static void test_seed_failure(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT parent;
   TEST_RESULT child;
   const pid_t driver_pid = getpid();
   pid_t child_pid;
   int fds[2];
   int status;

   check(NULL != handle, "seed-failure: create handle");
   if (NULL == handle)
      return;
   check(0 == pipe(fds), "seed-failure: create pipe");
   child_pid = fork();
   check(child_pid >= 0, "seed-failure: fork child");
   if (child_pid == 0) {
      struct rlimit limit;
      unsigned long current = vm_bytes();
      int limited = 0;
      TEST_RESULT result;

      (void)close(fds[0]);
      memset(&result, 0, sizeof(result));
      memset(&limit, 0, sizeof(limit));
      if (0 == current) {
         result.error = (H_UINT)errno;
         }
      else if (0 != getrlimit(RLIMIT_AS, &limit)) {
         result.error = (H_UINT)errno;
         }
      else {
         limit.rlim_cur = current + SEED_FAIL_EXTRA_BYTES;
         if (RLIM_INFINITY != limit.rlim_max &&
             limit.rlim_cur > limit.rlim_max)
            limit.rlim_cur = limit.rlim_max;
         if (0 != setrlimit(RLIMIT_AS, &limit))
            result.error = (H_UINT)errno;
         else
            limited = 1;
         }
      if (limited) {
         H_UINT word = 0;
         H_SEED_STATUS seed;

         /* Force the replacement collector allocation to exceed the limit. */
         handle->i_collectSz = SEED_FAIL_COLLECT_WORDS;
         result.ok = (havege_rng(handle, &word, 1) < 0);
         (void)havege_seed_status(handle, &seed);
         result.process_id = seed.record.process_id;
         result.parent_pid = seed.record.parent_pid;
         result.generation = seed.record.seed_generation;
         result.inherited  = seed.inherited;
         result.reseeded   = seed.reseeded;
         result.failed     = seed.failed;
         result.unreset    = seed.unreset;
         result.error      = handle->error;
         }
      (void)send_result(fds[1], &result);
      _exit(0);
      }
   (void)close(fds[1]);
   parent = take_result(handle);
   check(0 == receive_result(fds[0], &child), "seed-failure: receive child result");
   (void)close(fds[0]);
   check(0 == wait_child(child_pid, &status) && WIFEXITED(status),
      "seed-failure: reap child");
   check(parent.ok, "seed-failure: parent keeps serving after child failure");
   check(child.ok, "seed-failure: child reports the failed first take");
   check(child.error != H_NOERR, "seed-failure: non-zero error code recorded");
   check(child.inherited >= 1 && child.failed >= 1 && child.reseeded == 0,
      "seed-failure: inheritance counted, failure counted, no successful reseed");
   check(1 == child.unreset, "seed-failure: un-reset state remains externally visible");
   check(child.process_id == driver_pid,
      "seed-failure: failed reseed does not claim the child process");
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Performance gate: fetch after 10000 forks                           */
/* ------------------------------------------------------------------ */
static void test_ten_thousand_forks(void)
{
   H_PTR handle = create_default_handle();
   H_UINT *words;
   double start;
   double elapsed;
   int i;
   int rc;

   check(NULL != handle, "10k-fork: create handle");
   if (NULL == handle)
      return;
   words = handle->io_buf;
   for (i = 0; i < FORK_COUNT; i++) {
      pid_t child = fork();

      if (0 == child)
         _exit(0);
      if (child < 0) {
         check(0, "10k-fork: fork child");
         break;
         }
      if (0 != wait_child(child, NULL)) {
         check(0, "10k-fork: reap child");
         break;
         }
      }
   start = milliseconds();
   rc = havege_rng(handle, words, TAKE_WORDS);
   elapsed = milliseconds() - start;
   check(TAKE_WORDS == rc, "10k-fork: take after 10k forks succeeds");
   check(elapsed < PERF_LIMIT_MS, "10k-fork: first fetch under 1 second");
   printf("INFO: fetch after %d forks took %.3f ms (limit %.0f ms)\n",
      FORK_COUNT, elapsed, PERF_LIMIT_MS);
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Extra: many independent fork children all get distinct streams      */
/* ------------------------------------------------------------------ */
static void test_many_fork_children(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT parent;
   TEST_RESULT children[MANY_CHILDREN];
   int fds[2];
   pid_t pids[MANY_CHILDREN];
   int i;
   int j;

   check(NULL != handle, "many-children: create handle");
   if (NULL == handle)
      return;
   check(0 == pipe(fds), "many-children: create pipe");
   for (i = 0; i < MANY_CHILDREN; i++) {
      pids[i] = fork();
      if (pids[i] == 0) {
         TEST_RESULT result = take_result(handle);
         (void)close(fds[0]);
         (void)send_result(fds[1], &result);
         _exit(0);
         }
      if (pids[i] < 0) {
         check(0, "many-children: fork child");
         break;
         }
      }
   (void)close(fds[1]);
   parent = take_result(handle);
   for (i = 0; i < MANY_CHILDREN; i++) {
      if (0 != receive_result(fds[0], &children[i]))
         break;
      }
   (void)close(fds[0]);
   for (i = 0; i < MANY_CHILDREN; i++)
      (void)wait_child(pids[i], NULL);
   check(parent.ok, "many-children: parent take succeeds");
   for (i = 0; i < MANY_CHILDREN; i++) {
      check(children[i].ok, "many-children: child take succeeds");
      check(!same_data(&parent, &children[i]), "many-children: child differs from parent");
      check(children[i].generation == parent.generation + 1,
         "many-children: each child advances one generation");
      for (j = 0; j < i; j++)
         check(!same_data(&children[i], &children[j]),
            "many-children: child outputs are pairwise distinct");
      }
   havege_destroy(handle);
}

/* ------------------------------------------------------------------ */
/* Extra: same-process reuse and explicit reseed API                   */
/* ------------------------------------------------------------------ */
static void test_reuse_and_explicit_reseed(void)
{
   H_PTR handle = create_default_handle();
   TEST_RESULT first;
   TEST_RESULT second;
   H_SEED_STATUS status;
   H_UINT before[TAKE_WORDS];
   H_UINT after[TAKE_WORDS];
   int rc;

   check(NULL != handle, "reseed-api: create handle");
   if (NULL == handle)
      return;
   check(0 == havege_seed_status(handle, NULL), "reseed-api: null status rejected");
   check(0 == havege_seed_status(NULL, &status), "reseed-api: null handle rejected");
   check(-1 == havege_fork_check(NULL), "reseed-api: null fork_check rejected");

   first = take_result(handle);
   second = take_result(handle);
   check(first.ok && second.ok, "reseed-api: repeated takes succeed");
   check(first.process_id == getpid() && second.process_id == getpid(),
      "reseed-api: repeated takes stay in the same process record");
   check(first.inherited == 0 && first.reseeded == 0,
      "reseed-api: owner process never counts an inheritance");
   check(1 == havege_seed_status(handle, &status) && status.unreset == 0,
      "reseed-api: record is reset/clean in owner");

   memcpy(before, first.data, sizeof(before));
   if (NULL != handle->threads && NULL == handle->collector) {
      /*
       * Multi-collector fleet owner (--enable-threads): the anchor drives
       * collector processes through shared semaphores and cannot replace
       * that fleet in place.  Forked children instead get a private
       * reseeded collector automatically.
       */
      rc = havege_reseed(handle);
      check(-1 == rc && H_NOTSEED == handle->error,
         "reseed-api: fleet owner rejects in-place reseed");
      check(1 == havege_seed_status(handle, &status) &&
            status.failed >= 1 && H_NOTSEED == status.last_error,
         "reseed-api: fleet-owner rejection is recorded");
      check(TAKE_WORDS == havege_rng(handle, after, TAKE_WORDS),
         "reseed-api: fleet keeps serving after rejected reseed");
      }
   else {
      rc = havege_reseed(handle);
      check(0 == rc, "reseed-api: explicit reseed succeeds");
      check(TAKE_WORDS == havege_rng(handle, after, TAKE_WORDS),
         "reseed-api: take after explicit reseed succeeds");
      check(1 == havege_seed_status(handle, &status),
         "reseed-api: status after reseed");
      check(status.record.process_id == getpid(),
         "reseed-api: explicit reseed keeps the same process");
      check(status.record.seed_generation == first.generation + 1,
         "reseed-api: explicit reseed advances the generation");
      check(status.reseeded >= 1, "reseed-api: explicit reseed counted");
      check(memcmp(before, after, sizeof(before)) != 0,
         "reseed-api: output changes after explicit reseed");
      }
   havege_destroy(handle);
}

int main(int argc, char **argv)
{
   if (2 == argc && 0 == strcmp(argv[1], "--exec-helper")) {
      exec_helper();
      return 2;
      }

   test_immediate_take_after_fork();
   test_parent_takes_before_fork();
   test_consecutive_forks();
   test_exec_after_fork();
   test_seed_failure();
   test_ten_thousand_forks();
   test_many_fork_children();
   test_reuse_and_explicit_reseed();

   printf("INFO: %d checks, %d failure(s)\n", checks, failures);
   if (failures) {
      fprintf(stderr, "%d fork-safety check(s) failed\n", failures);
      return 1;
      }
   printf("PASS: all fork-safety checks succeeded\n");
   return 0;
}
