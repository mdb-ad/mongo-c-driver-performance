/*
 * Copyright 2016-present MongoDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef MONGO_AC_PERFORMANCE_H
#define MONGO_AC_PERFORMANCE_H

#include <bson/bson.h>
#include <mongoac/bson.h>
#include <mongoac/client.h>
#include <mongoac/collection.h>
#include <mongoac/cursor.h>
#include <mongoac/database.h>
#include <mongoac/error.h>
#include <mongoac/future.h>
#include <mongoac/insert_many_result.h>
#include <mongoac/insert_one_result.h>
#include <mongoac/runtime.h>
#include <mongoac/string.h>

#include <assert.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Benchmarking spec requires write concern w:1 for all operations. */
#define MONGOAC_PERF_URI "mongodb://localhost:27017/?w=1"

/* Slice duration (ms) for mongoac_runtime_make_progress_for() on the progress
 * worker thread. Tokio's current_thread reactor wakes immediately on spawn()
 * and socket I/O; this only bounds shutdown latency when stopping the driver. */
#define MONGOAC_PROGRESS_SLICE_MS 10

extern const int NUM_ITERATIONS;
extern const int NUM_DOCS;
extern char *g_test_dir;

typedef struct {
   mongoac_runtime_t *runtime;
   pthread_t thread;
   atomic_bool stop;
   bool running;
} ac_runtime_driver_t;

typedef struct _perf_test_t perf_test_t;

typedef void (*perf_callback_t) (perf_test_t *test);

struct _perf_test_t {
   const char *name;
   const char *data_path;
   int64_t data_sz;
   perf_callback_t setup;
   perf_callback_t before;
   perf_callback_t task;
   perf_callback_t after;
   perf_callback_t teardown;
};

static inline mongoac_string_view_t
ac_sv (const char *s)
{
   mongoac_string_view_t v = {s, strlen (s)};
   return v;
}

static inline mongoac_bson_view_t
ac_bv (const bson_t *doc)
{
   mongoac_bson_view_t v = {bson_get_data (doc), doc->len};
   return v;
}

static inline void
ac_await_future (mongoac_future_t *fut)
{
   int spin;

   for (spin = 0; !mongoac_future_poll (fut); spin++) {
      if (spin >= 16) {
         sched_yield ();
      }
   }
}

void
ac_runtime_driver_start (ac_runtime_driver_t *driver,
                         const mongoac_client_t *client);
void
ac_runtime_driver_stop (ac_runtime_driver_t *driver);
void
ac_check_error (const char *context, const mongoac_error_t *err);
void
ac_prep_tmp_dir (const char *path);
void
ac_parse_args (int argc, char **argv);
const char *
ac_get_ext (const char *filename);
void
ac_read_json_file (const char *data_path, bson_t *bson);
void
ac_run_test_as_utility (perf_test_t *test);
void
perf_test_init (perf_test_t *test,
                const char *name,
                const char *data_path,
                int64_t data_sz);
void
perf_test_teardown (perf_test_t *test);
void
perf_test_setup (perf_test_t *test);
void
perf_test_before (perf_test_t *test);
void
perf_test_task (perf_test_t *test);
void
perf_test_after (perf_test_t *test);
void
ac_open_output (void);
void
ac_close_output (void);
void
ac_print_header (void);
void
ac_print_footer (void);
void
ac_run_perf_tests (perf_test_t **tests);

#endif /* MONGO_AC_PERFORMANCE_H */
