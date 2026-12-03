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

#include "mongo-ac-performance.h"

/*
 *  -------- BENCHMARK BASE CODE ----------------------------------------------
 */

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   ac_runtime_driver_t driver;
   mongoac_database_t *db;
   mongoac_collection_t *collection;
   mongoac_error_t *error;
   bool drop_on_teardown;
} driver_test_t;

static void
_drop_database_async (const mongoac_database_t *db,
                      mongoac_error_t *error,
                      const char *context)
{
   mongoac_future_t *fut = mongoac_database_drop_async (db, NULL, NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, error);
   ac_check_error (context, error);
   mongoac_future_destroy (fut);
}

static void
driver_test_setup (perf_test_t *test)
{
   driver_test_t *driver_test = (driver_test_t *) test;

   perf_test_setup (test);

   driver_test->error = mongoac_error_new ();
   driver_test->client = mongoac_client_new_with_uri_str (
      ac_sv (MONGOAC_PERF_URI), driver_test->error);
   ac_check_error ("client_new_with_uri_str", driver_test->error);
   ac_runtime_driver_start (&driver_test->driver, driver_test->client);

   driver_test->db = mongoac_client_get_database (
      driver_test->client, ac_sv ("perftest"), NULL);
   driver_test->collection = mongoac_database_get_collection (
      driver_test->db, ac_sv ("corpus"), NULL);

   _drop_database_async (
      driver_test->db, driver_test->error, "database_drop");
}

static void
driver_test_teardown (perf_test_t *test)
{
   driver_test_t *driver_test = (driver_test_t *) test;

   if (driver_test->drop_on_teardown && driver_test->db) {
      _drop_database_async (
         driver_test->db, driver_test->error, "database_drop (teardown)");
   }

   if (driver_test->collection) {
      mongoac_collection_destroy (driver_test->collection);
      driver_test->collection = NULL;
   }
   if (driver_test->db) {
      mongoac_database_destroy (driver_test->db);
      driver_test->db = NULL;
   }

   /* Stop the progress thread before mongoac_client_shutdown() drives the
    * runtime during shutdown. */
   ac_runtime_driver_stop (&driver_test->driver);

   if (driver_test->client) {
      mongoac_client_shutdown (driver_test->client);
      mongoac_client_destroy (driver_test->client);
      driver_test->client = NULL;
   }
   if (driver_test->error) {
      mongoac_error_destroy (driver_test->error);
      driver_test->error = NULL;
   }

   perf_test_teardown (test);
}

static void
driver_test_init (driver_test_t *driver_test,
                  const char *name,
                  const char *data_path,
                  int64_t data_sz)
{
   perf_test_init (&driver_test->base, name, data_path, data_sz);

   driver_test->drop_on_teardown = true;
   driver_test->base.setup = driver_test_setup;
   driver_test->base.teardown = driver_test_teardown;
}

/*
 *  -------- RUN-COMMAND BENCHMARK -------------------------------------------
 */

typedef struct {
   driver_test_t base;
   mongoac_database_t *admin_db;
   bson_t hello;
} run_cmd_test_t;

static void
run_cmd_setup (perf_test_t *test)
{
   run_cmd_test_t *run_cmd_test = (run_cmd_test_t *) test;

   perf_test_setup (test);

   run_cmd_test->base.error = mongoac_error_new ();
   run_cmd_test->base.client = mongoac_client_new_with_uri_str (
      ac_sv (MONGOAC_PERF_URI), run_cmd_test->base.error);
   ac_check_error ("client_new_with_uri_str", run_cmd_test->base.error);
   ac_runtime_driver_start (&run_cmd_test->base.driver,
                            run_cmd_test->base.client);

   run_cmd_test->admin_db = mongoac_client_get_database (
      run_cmd_test->base.client, ac_sv ("admin"), NULL);

   bson_init (&run_cmd_test->hello);
   BSON_APPEND_BOOL (&run_cmd_test->hello, "hello", true);
}

static void
run_cmd_task (perf_test_t *test)
{
   run_cmd_test_t *run_cmd_test = (run_cmd_test_t *) test;
   mongoac_bson_view_t cmd_view = ac_bv (&run_cmd_test->hello);
   int i;

   for (i = 0; i < NUM_DOCS; i++) {
      mongoac_future_t *fut = mongoac_database_run_command_async (
         run_cmd_test->admin_db, NULL, cmd_view, NULL);
      ac_await_future (fut);
      (void) mongoac_future_get_bson (fut, run_cmd_test->base.error);
      ac_check_error ("run_command_async hello", run_cmd_test->base.error);
      mongoac_future_destroy (fut);
   }
}

static void
run_cmd_teardown (perf_test_t *test)
{
   run_cmd_test_t *run_cmd_test = (run_cmd_test_t *) test;

   bson_destroy (&run_cmd_test->hello);
   mongoac_database_destroy (run_cmd_test->admin_db);
   run_cmd_test->admin_db = NULL;

   driver_test_teardown (test);
}

static perf_test_t *
run_cmd_new (void)
{
   run_cmd_test_t *run_cmd_test = bson_malloc0 (sizeof (run_cmd_test_t));

   /* Per benchmarking spec: 10,000 * 13 bytes ({hello: true}) = 130,000 */
   driver_test_init (&run_cmd_test->base, "TestRunCommand", NULL, 130000);
   run_cmd_test->base.drop_on_teardown = false;
   run_cmd_test->base.base.setup = run_cmd_setup;
   run_cmd_test->base.base.task = run_cmd_task;
   run_cmd_test->base.base.teardown = run_cmd_teardown;

   return (perf_test_t *) run_cmd_test;
}

/*
 *  -------- FIND-ONE BENCHMARK ----------------------------------------------
 */

typedef driver_test_t find_one_test_t;

static void
find_one_setup (perf_test_t *test)
{
   find_one_test_t *find_one_test = (find_one_test_t *) test;
   bson_t tweet;
   bson_t *docs;
   mongoac_bson_view_t *views;
   mongoac_bson_view_array_t arr;
   mongoac_future_t *fut;
   int32_t i;

   driver_test_setup (test);

   ac_read_json_file (test->data_path, &tweet);

   docs = bson_malloc (NUM_DOCS * sizeof (bson_t));
   views = bson_malloc (NUM_DOCS * sizeof (mongoac_bson_view_t));

   for (i = 0; i < NUM_DOCS; i++) {
      bson_init (&docs[i]);
      /* Spec: sequential _id values 1 to 10,000 */
      BSON_APPEND_INT32 (&docs[i], "_id", i + 1);
      bson_concat (&docs[i], &tweet);
      views[i] = ac_bv (&docs[i]);
   }

   arr.ptr = views;
   arr.len = (uintptr_t) NUM_DOCS;
   fut = mongoac_collection_insert_many_async (
      find_one_test->collection, NULL, arr, NULL);
   ac_await_future (fut);
   (void) mongoac_future_get_insert_many_result (fut, find_one_test->error);
   ac_check_error ("find_one_setup insert_many_async", find_one_test->error);
   mongoac_future_destroy (fut);

   for (i = 0; i < NUM_DOCS; i++) {
      bson_destroy (&docs[i]);
   }
   bson_free (views);
   bson_free (docs);
   bson_destroy (&tweet);
}

static void
find_one_task (perf_test_t *test)
{
   find_one_test_t *driver_test = (find_one_test_t *) test;
   bson_t query;
   bson_iter_t iter;
   int32_t i;

   bson_init (&query);
   bson_append_int32 (&query, "_id", 3, 1);
   BSON_ASSERT (bson_iter_init_find (&iter, &query, "_id"));

   for (i = 1; i <= NUM_DOCS; i++) {
      mongoac_future_t *fut;
      mongoac_bson_view_t doc;

      bson_iter_overwrite_int32 (&iter, i);
      fut = mongoac_collection_find_one_async (
         driver_test->collection, NULL, ac_bv (&query), NULL);
      ac_await_future (fut);
      doc = mongoac_future_get_optional_bson (fut, driver_test->error);
      ac_check_error ("find_one_async", driver_test->error);
      if (!doc.ptr) {
         fprintf (
            stderr, "ERROR: find_one returned empty result for _id=%d\n", i);
         abort ();
      }
      mongoac_future_destroy (fut);
   }

   bson_destroy (&query);
}

static perf_test_t *
find_one_new (void)
{
   find_one_test_t *find_one_test = bson_malloc0 (sizeof (find_one_test_t));

   driver_test_init (find_one_test,
                     "TestFindOneByID",
                     "single_and_multi_document/tweet.json",
                     16220000);
   find_one_test->base.setup = find_one_setup;
   find_one_test->base.task = find_one_task;

   return (perf_test_t *) find_one_test;
}

/*
 *  -------- SINGLE-DOCUMENT BENCHMARKS --------------------------------------
 */

typedef struct {
   driver_test_t base;
   bson_t doc;
} single_doc_test_t;

static void
single_doc_setup (perf_test_t *test)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;

   driver_test_setup (test);
   assert (test->data_path);
   ac_read_json_file (test->data_path, &driver_test->doc);
}

static void
single_doc_before (perf_test_t *test)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;
   mongoac_future_t *fut;

   if (driver_test->base.collection) {
      fut = mongoac_collection_drop_async (
         driver_test->base.collection, NULL, NULL);
      ac_await_future (fut);
      mongoac_future_get_void (fut, driver_test->base.error);
      ac_check_error ("drop_async collection", driver_test->base.error);
      mongoac_future_destroy (fut);

      mongoac_collection_destroy (driver_test->base.collection);
      driver_test->base.collection = NULL;
   }

   fut = mongoac_database_create_collection_async (
      driver_test->base.db, NULL, ac_sv ("corpus"), NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, driver_test->base.error);
   ac_check_error ("create_collection_async", driver_test->base.error);
   mongoac_future_destroy (fut);

   driver_test->base.collection = mongoac_database_get_collection (
      driver_test->base.db, ac_sv ("corpus"), NULL);
}

static void
_single_doc_task (perf_test_t *test, int num_docs)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;
   mongoac_bson_view_t doc_view = ac_bv (&driver_test->doc);
   int i;

   for (i = 0; i < num_docs; i++) {
      mongoac_future_t *fut = mongoac_collection_insert_one_async (
         driver_test->base.collection, NULL, doc_view, NULL);
      ac_await_future (fut);
      (void) mongoac_future_get_insert_one_result (fut,
                                                   driver_test->base.error);
      ac_check_error ("insert_one_async", driver_test->base.error);
      mongoac_future_destroy (fut);
   }
}

static void
single_doc_teardown (perf_test_t *test)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;

   bson_destroy (&driver_test->doc);
   driver_test_teardown (test);
}

static void
single_doc_init (single_doc_test_t *single_doc_test,
                 const char *name,
                 const char *data_path,
                 int64_t data_sz)
{
   driver_test_init (&single_doc_test->base, name, data_path, data_sz);
   single_doc_test->base.base.setup = single_doc_setup;
   single_doc_test->base.base.before = single_doc_before;
   single_doc_test->base.base.teardown = single_doc_teardown;
}

/*
 *  -------- SMALL-DOC INSERT ONE BENCHMARK ----------------------------------
 */

static void
small_doc_task (perf_test_t *test)
{
   _single_doc_task (test, NUM_DOCS);
}

static perf_test_t *
small_doc_new (void)
{
   single_doc_test_t *small_doc_test =
      bson_malloc0 (sizeof (single_doc_test_t));

   single_doc_init (small_doc_test,
                    "TestSmallDocInsertOne",
                    "single_and_multi_document/small_doc.json",
                    2750000);
   small_doc_test->base.base.task = small_doc_task;

   return (perf_test_t *) small_doc_test;
}

/*
 *  -------- LARGE-DOC INSERT ONE BENCHMARK ----------------------------------
 */

static void
large_doc_task (perf_test_t *test)
{
   _single_doc_task (test, 10);
}

static perf_test_t *
large_doc_new (void)
{
   single_doc_test_t *large_doc_test =
      bson_malloc0 (sizeof (single_doc_test_t));

   single_doc_init (large_doc_test,
                    "TestLargeDocInsertOne",
                    "single_and_multi_document/large_doc.json",
                    27310890);
   large_doc_test->base.base.task = large_doc_task;

   return (perf_test_t *) large_doc_test;
}

/*
 *  -------- FIND-MANY AND EMPTY CURSOR BENCHMARK ----------------------------
 */

static void
find_many_setup (perf_test_t *test)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;
   mongoac_bson_view_t *views;
   mongoac_bson_view_t doc_view;
   mongoac_bson_view_array_t arr;
   mongoac_future_t *fut;
   int i;

   single_doc_setup (test);

   doc_view = ac_bv (&driver_test->doc);
   views = bson_malloc (NUM_DOCS * sizeof (mongoac_bson_view_t));
   for (i = 0; i < NUM_DOCS; i++) {
      views[i] = doc_view;
   }

   arr.ptr = views;
   arr.len = (uintptr_t) NUM_DOCS;
   fut = mongoac_collection_insert_many_async (
      driver_test->base.collection, NULL, arr, NULL);
   ac_await_future (fut);
   (void) mongoac_future_get_insert_many_result (fut, driver_test->base.error);
   ac_check_error ("find_many_setup insert_many_async",
                   driver_test->base.error);
   mongoac_future_destroy (fut);
   bson_free (views);
}

static void
find_many_task (perf_test_t *test)
{
   single_doc_test_t *driver_test = (single_doc_test_t *) test;
   bson_t query = BSON_INITIALIZER;
   mongoac_future_t *fut;
   const mongoac_cursor_t *borrowed;
   mongoac_cursor_t *cursor;
   int count = 0;

   fut = mongoac_collection_find_async (
      driver_test->base.collection, NULL, ac_bv (&query), NULL);
   ac_await_future (fut);
   borrowed = mongoac_future_get_cursor (fut, driver_test->base.error);
   ac_check_error ("find_many find_async", driver_test->base.error);
   cursor = mongoac_cursor_clone (borrowed);
   mongoac_future_destroy (fut);

   for (;;) {
      mongoac_bson_view_t doc;

      fut = mongoac_cursor_next_async (cursor);
      ac_await_future (fut);
      doc = mongoac_future_get_optional_bson (fut, driver_test->base.error);
      ac_check_error ("find_many cursor_next_async", driver_test->base.error);
      if (!doc.ptr) {
         mongoac_future_destroy (fut);
         break;
      }
      mongoac_future_destroy (fut);
      count++;
   }

   if (count != NUM_DOCS) {
      fprintf (stderr,
               "ERROR: find_many expected %d docs, got %d\n",
               NUM_DOCS,
               count);
      abort ();
   }

   mongoac_cursor_destroy (cursor);
   bson_destroy (&query);
}

static perf_test_t *
find_many_new (void)
{
   single_doc_test_t *find_many_test =
      bson_malloc0 (sizeof (single_doc_test_t));

   single_doc_init (find_many_test,
                    "TestFindManyAndEmptyCursor",
                    "single_and_multi_document/tweet.json",
                    16220000);
   find_many_test->base.base.setup = find_many_setup;
   find_many_test->base.base.before = perf_test_before; /* no "before" */
   find_many_test->base.base.task = find_many_task;

   return (perf_test_t *) find_many_test;
}

/*
 *  -------- BULK-INSERT (insertMany) BENCHMARKS -----------------------------
 */

typedef struct {
   single_doc_test_t base;
   int num_docs;
   mongoac_bson_view_t *views;
} bulk_insert_test_t;

static void
_bulk_insert_setup (perf_test_t *test, int num_docs)
{
   bulk_insert_test_t *driver_test = (bulk_insert_test_t *) test;
   mongoac_bson_view_t doc_view;
   int i;

   single_doc_setup (test);

   driver_test->num_docs = num_docs;
   doc_view = ac_bv (&driver_test->base.doc);
   driver_test->views = bson_malloc (num_docs * sizeof (mongoac_bson_view_t));
   for (i = 0; i < num_docs; i++) {
      driver_test->views[i] = doc_view;
   }
}

static void
bulk_insert_task (perf_test_t *test)
{
   bulk_insert_test_t *driver_test = (bulk_insert_test_t *) test;
   mongoac_bson_view_array_t arr = {driver_test->views,
                                    (uintptr_t) driver_test->num_docs};
   mongoac_future_t *fut;

   /* Ordered insertMany (default in libmongoac / Rust driver). */
   fut = mongoac_collection_insert_many_async (
      driver_test->base.base.collection, NULL, arr, NULL);
   ac_await_future (fut);
   (void) mongoac_future_get_insert_many_result (fut,
                                                 driver_test->base.base.error);
   ac_check_error ("insert_many_async", driver_test->base.base.error);
   mongoac_future_destroy (fut);
}

static void
bulk_insert_teardown (perf_test_t *test)
{
   bulk_insert_test_t *driver_test = (bulk_insert_test_t *) test;

   bson_free (driver_test->views);
   driver_test->views = NULL;
   single_doc_teardown (test);
}

static void
bulk_insert_init (bulk_insert_test_t *bulk_insert_test,
                  const char *name,
                  const char *data_path,
                  int64_t data_sz)
{
   single_doc_init (&bulk_insert_test->base, name, data_path, data_sz);
   bulk_insert_test->base.base.base.task = bulk_insert_task;
   bulk_insert_test->base.base.base.teardown = bulk_insert_teardown;
}

static void
bulk_insert_small_doc_setup (perf_test_t *test)
{
   _bulk_insert_setup (test, NUM_DOCS);
}

static perf_test_t *
bulk_insert_small_new (void)
{
   bulk_insert_test_t *bulk_insert_test =
      bson_malloc0 (sizeof (bulk_insert_test_t));

   bulk_insert_init (bulk_insert_test,
                     "TestSmallDocBulkInsert",
                     "single_and_multi_document/small_doc.json",
                     2750000);
   bulk_insert_test->base.base.base.setup = bulk_insert_small_doc_setup;

   return (perf_test_t *) bulk_insert_test;
}

static void
bulk_insert_large_doc_setup (perf_test_t *test)
{
   _bulk_insert_setup (test, 10);
}

static perf_test_t *
bulk_insert_large_new (void)
{
   bulk_insert_test_t *bulk_insert_test =
      bson_malloc0 (sizeof (bulk_insert_test_t));

   bulk_insert_init (bulk_insert_test,
                     "TestLargeDocBulkInsert",
                     "single_and_multi_document/large_doc.json",
                     27310890);
   bulk_insert_test->base.base.base.setup = bulk_insert_large_doc_setup;

   return (perf_test_t *) bulk_insert_test;
}

/*
 * TODO: Client BulkWrite benchmarks (Collection BulkWrite is intentionally
 * unsupported by libmongoac):
 *   - TestSmallDocClientBulkWriteInsert          (2,750,000 bytes)
 *   - TestLargeDocClientBulkWriteInsert          (27,310,890 bytes)
 *   - TestSmallDocClientBulkWriteMixedOperations (5,500,000 bytes)
 * Pending implementation of mongoac_client_bulk_write in libmongoac.
 */

void
ac_driver_perf (void)
{
   perf_test_t *tests[] = {
      run_cmd_new (),
      find_one_new (),
      small_doc_new (),
      large_doc_new (),
      find_many_new (),
      bulk_insert_small_new (),
      bulk_insert_large_new (),
      NULL,
   };

   ac_run_perf_tests (tests);
}
