/*
 * Copyright 2021-present MongoDB, Inc.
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

/* Async C driver counterpart of parallel-client-performance.c:
 *  - Parallel/Pool/Threads:N uses a single mongoac_client_t (with a dedicated
 *    make_progress_for() driver thread) keeping N concurrent ping futures in
 *    flight and harvesting them via mongoac_future_poll().
 *  - Parallel/Single/Threads:N uses N OS threads each with an independent
 *    mongoac_client_t and dedicated make_progress_for() driver thread.
 */

#include "mongo-ac-performance.h"

static const int PING_COMMAND_SIZE = 15;
static const int OPERATION_COUNT = 10000;
static const int DEFAULT_MAX_POOL_SIZE = 100;

/*
 *  -------- SINGLE CLIENT / POOL WITH N CONCURRENT ASYNC STREAMS ------------
 */

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   ac_runtime_driver_t driver;
   mongoac_database_t *db;
   mongoac_error_t *error;
   bson_t ping_cmd;
   int n_concurrent;
} parallel_pool_perf_test_t;

static void
parallel_pool_perf_setup (perf_test_t *test)
{
   parallel_pool_perf_test_t *t = (parallel_pool_perf_test_t *) test;
   mongoac_database_t *perftest_db;
   mongoac_future_t *drop_fut;
   mongoac_future_t **warmup;
   mongoac_bson_view_t cmd_view;
   int i;

   t->error = mongoac_error_new ();
   t->client =
      mongoac_client_new_with_uri_str (ac_sv (MONGOAC_PERF_URI), t->error);
   ac_check_error ("parallel_pool client_new", t->error);
   ac_runtime_driver_start (&t->driver, t->client);

   t->db = mongoac_client_get_database (t->client, ac_sv ("db"), NULL);

   perftest_db =
      mongoac_client_get_database (t->client, ac_sv ("perftest"), NULL);
   drop_fut = mongoac_database_drop_async (perftest_db, NULL, NULL);
   ac_await_future (drop_fut);
   mongoac_future_get_void (drop_fut, t->error);
   ac_check_error ("parallel_pool database_drop_async", t->error);
   mongoac_future_destroy (drop_fut);
   mongoac_database_destroy (perftest_db);

   bson_init (&t->ping_cmd);
   BSON_APPEND_INT32 (&t->ping_cmd, "ping", 1);
   cmd_view = ac_bv (&t->ping_cmd);

   /* Warm up connection pool with concurrent pings. */
   warmup = bson_malloc (DEFAULT_MAX_POOL_SIZE * sizeof (mongoac_future_t *));
   for (i = 0; i < DEFAULT_MAX_POOL_SIZE; i++) {
      warmup[i] =
         mongoac_database_run_command_async (t->db, NULL, cmd_view, NULL);
   }
   for (i = 0; i < DEFAULT_MAX_POOL_SIZE; i++) {
      ac_await_future (warmup[i]);
      (void) mongoac_future_get_bson (warmup[i], t->error);
      ac_check_error ("parallel_pool warmup reply", t->error);
      mongoac_future_destroy (warmup[i]);
   }
   bson_free (warmup);
}

static void
parallel_pool_perf_task (perf_test_t *test)
{
   parallel_pool_perf_test_t *t = (parallel_pool_perf_test_t *) test;
   mongoac_bson_view_t cmd_view = ac_bv (&t->ping_cmd);
   mongoac_future_t **active;
   int *remaining;
   int n_active = t->n_concurrent;
   int i;

   active = bson_malloc (n_active * sizeof (mongoac_future_t *));
   remaining = bson_malloc (n_active * sizeof (int));

   for (i = 0; i < n_active; i++) {
      active[i] =
         mongoac_database_run_command_async (t->db, NULL, cmd_view, NULL);
      remaining[i] = OPERATION_COUNT - 1;
   }

   while (n_active > 0) {
      bool made_progress = false;

      i = 0;
      while (i < n_active) {
         if (mongoac_future_poll (active[i])) {
            made_progress = true;
            (void) mongoac_future_get_bson (active[i], t->error);
            ac_check_error ("parallel_pool ping reply", t->error);
            mongoac_future_destroy (active[i]);

            if (remaining[i] > 0) {
               remaining[i]--;
               active[i] = mongoac_database_run_command_async (
                  t->db, NULL, cmd_view, NULL);
               i++;
            } else {
               n_active--;
               if (i < n_active) {
                  active[i] = active[n_active];
                  remaining[i] = remaining[n_active];
               }
            }
         } else {
            i++;
         }
      }

      if (!made_progress && n_active > 0) {
         sched_yield ();
      }
   }

   bson_free (remaining);
   bson_free (active);
}

static void
parallel_pool_perf_teardown (perf_test_t *test)
{
   parallel_pool_perf_test_t *t = (parallel_pool_perf_test_t *) test;

   bson_destroy (&t->ping_cmd);
   mongoac_database_destroy (t->db);
   ac_runtime_driver_stop (&t->driver);
   mongoac_client_shutdown (t->client);
   mongoac_client_destroy (t->client);
   mongoac_error_destroy (t->error);
}

static perf_test_t *
parallel_pool_perf_new (const char *name, int n_concurrent)
{
   parallel_pool_perf_test_t *t =
      bson_malloc0 (sizeof (parallel_pool_perf_test_t));
   int64_t data_size =
      (int64_t) PING_COMMAND_SIZE * OPERATION_COUNT * n_concurrent;

   assert (n_concurrent <= DEFAULT_MAX_POOL_SIZE);
   t->n_concurrent = n_concurrent;

   perf_test_init (&t->base, name, NULL, data_size);
   t->base.setup = parallel_pool_perf_setup;
   t->base.task = parallel_pool_perf_task;
   t->base.teardown = parallel_pool_perf_teardown;
   return (perf_test_t *) t;
}

/*
 *  -------- N THREADS EACH WITH AN INDEPENDENT CLIENT -----------------------
 */

typedef struct {
   pthread_t thread;
   mongoac_database_t *db;
   int n_operations_to_run;
} parallel_single_thread_context_t;

typedef struct {
   perf_test_t base;
   mongoac_client_t **clients;
   ac_runtime_driver_t *drivers;
   mongoac_database_t **dbs;
   int n_threads;
   parallel_single_thread_context_t *contexts;
} parallel_single_perf_test_t;

static void
parallel_single_perf_setup (perf_test_t *test)
{
   parallel_single_perf_test_t *t = (parallel_single_perf_test_t *) test;
   mongoac_error_t *err = mongoac_error_new ();
   mongoac_database_t *perftest_db;
   mongoac_future_t *fut;
   bson_t ping_cmd = BSON_INITIALIZER;
   int i;

   BSON_APPEND_INT32 (&ping_cmd, "ping", 1);

   t->clients = bson_malloc0 (t->n_threads * sizeof (mongoac_client_t *));
   t->drivers = bson_malloc0 (t->n_threads * sizeof (ac_runtime_driver_t));
   t->dbs = bson_malloc0 (t->n_threads * sizeof (mongoac_database_t *));
   t->contexts =
      bson_malloc0 (t->n_threads * sizeof (parallel_single_thread_context_t));

   for (i = 0; i < t->n_threads; i++) {
      t->clients[i] =
         mongoac_client_new_with_uri_str (ac_sv (MONGOAC_PERF_URI), err);
      ac_check_error ("parallel_single client_new", err);
      ac_runtime_driver_start (&t->drivers[i], t->clients[i]);
      t->dbs[i] =
         mongoac_client_get_database (t->clients[i], ac_sv ("db"), NULL);
   }

   perftest_db =
      mongoac_client_get_database (t->clients[0], ac_sv ("perftest"), NULL);
   fut = mongoac_database_drop_async (perftest_db, NULL, NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, err);
   ac_check_error ("parallel_single database_drop_async", err);
   mongoac_future_destroy (fut);
   mongoac_database_destroy (perftest_db);

   /* Warm up each client connection. */
   for (i = 0; i < t->n_threads; i++) {
      fut = mongoac_database_run_command_async (
         t->dbs[i], NULL, ac_bv (&ping_cmd), NULL);
      ac_await_future (fut);
      (void) mongoac_future_get_bson (fut, err);
      ac_check_error ("parallel_single warmup ping", err);
      mongoac_future_destroy (fut);
   }

   bson_destroy (&ping_cmd);
   mongoac_error_destroy (err);
}

static void
parallel_single_perf_before (perf_test_t *test)
{
   parallel_single_perf_test_t *t = (parallel_single_perf_test_t *) test;
   int i;

   for (i = 0; i < t->n_threads; i++) {
      t->contexts[i].db = t->dbs[i];
      t->contexts[i].n_operations_to_run = OPERATION_COUNT;
   }
}

static void *
_parallel_single_perf_thread (void *p)
{
   parallel_single_thread_context_t *ctx =
      (parallel_single_thread_context_t *) p;
   mongoac_error_t *err = mongoac_error_new ();
   bson_t cmd = BSON_INITIALIZER;
   mongoac_bson_view_t cmd_view;
   int i;

   BSON_APPEND_INT32 (&cmd, "ping", 1);
   cmd_view = ac_bv (&cmd);

   for (i = 0; i < ctx->n_operations_to_run; i++) {
      mongoac_future_t *fut =
         mongoac_database_run_command_async (ctx->db, NULL, cmd_view, NULL);
      ac_await_future (fut);
      (void) mongoac_future_get_bson (fut, err);
      ac_check_error ("parallel_single ping_async", err);
      mongoac_future_destroy (fut);
   }

   bson_destroy (&cmd);
   mongoac_error_destroy (err);
   return NULL;
}

static void
parallel_single_perf_task (perf_test_t *test)
{
   parallel_single_perf_test_t *t = (parallel_single_perf_test_t *) test;
   int i;

   for (i = 0; i < t->n_threads; i++) {
      if (pthread_create (&t->contexts[i].thread,
                          NULL,
                          _parallel_single_perf_thread,
                          &t->contexts[i]) != 0) {
         perror ("pthread_create");
         abort ();
      }
   }

   for (i = 0; i < t->n_threads; i++) {
      if (pthread_join (t->contexts[i].thread, NULL) != 0) {
         perror ("pthread_join");
         abort ();
      }
   }
}

static void
parallel_single_perf_teardown (perf_test_t *test)
{
   parallel_single_perf_test_t *t = (parallel_single_perf_test_t *) test;
   int i;

   for (i = 0; i < t->n_threads; i++) {
      mongoac_database_destroy (t->dbs[i]);
      ac_runtime_driver_stop (&t->drivers[i]);
      mongoac_client_shutdown (t->clients[i]);
      mongoac_client_destroy (t->clients[i]);
   }
   bson_free (t->contexts);
   bson_free (t->dbs);
   bson_free (t->drivers);
   bson_free (t->clients);
}

static perf_test_t *
parallel_single_perf_new (const char *name, int n_threads)
{
   parallel_single_perf_test_t *t =
      bson_malloc0 (sizeof (parallel_single_perf_test_t));
   int64_t data_size =
      (int64_t) PING_COMMAND_SIZE * OPERATION_COUNT * n_threads;

   assert (n_threads <= DEFAULT_MAX_POOL_SIZE);
   t->n_threads = n_threads;

   perf_test_init (&t->base, name, NULL, data_size);
   t->base.setup = parallel_single_perf_setup;
   t->base.before = parallel_single_perf_before;
   t->base.task = parallel_single_perf_task;
   t->base.teardown = parallel_single_perf_teardown;
   return (perf_test_t *) t;
}

void
ac_parallel_client_perf (void)
{
   perf_test_t *perf_tests[] = {
      parallel_pool_perf_new ("Parallel/Pool/Threads:1", 1),
      parallel_pool_perf_new ("Parallel/Pool/Threads:10", 10),
      parallel_pool_perf_new ("Parallel/Pool/Threads:100", 100),
      parallel_single_perf_new ("Parallel/Single/Threads:1", 1),
      parallel_single_perf_new ("Parallel/Single/Threads:10", 10),
      parallel_single_perf_new ("Parallel/Single/Threads:100", 100),
      NULL,
   };

   ac_run_perf_tests (perf_tests);
}
