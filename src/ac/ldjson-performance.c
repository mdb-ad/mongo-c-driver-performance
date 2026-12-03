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

#include <dirent.h>
#include <limits.h>

#define NUM_IMPORT_WORKERS 16
#define NUM_EXPORT_WORKERS 16

/*
 *  -------- LDJSON MULTI-FILE IMPORT BENCHMARK -------------------------------
 */

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   ac_runtime_driver_t driver;
   mongoac_database_t *db;
   mongoac_collection_t *collection;
   mongoac_error_t *error;
   int cnt;
   char **filenames;
   char **paths;
   bool add_file_id;
   bool keep_db_on_teardown;
} import_test_t;

typedef struct {
   import_test_t *test;
   atomic_int next_file;
} import_shared_t;

static void
import_setup (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   mongoac_future_t *fut;
   char *data_dir;
   DIR *dirp;
   struct dirent *dp;
   int i;

   perf_test_setup (test);

   import_test->error = mongoac_error_new ();
   import_test->client = mongoac_client_new_with_uri_str (
      ac_sv (MONGOAC_PERF_URI), import_test->error);
   ac_check_error ("import client_new", import_test->error);
   ac_runtime_driver_start (&import_test->driver, import_test->client);

   import_test->db = mongoac_client_get_database (
      import_test->client, ac_sv ("perftest"), NULL);
   import_test->collection = mongoac_database_get_collection (
      import_test->db, ac_sv ("corpus"), NULL);

   fut = mongoac_database_drop_async (import_test->db, NULL, NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, import_test->error);
   ac_check_error ("import database_drop_async", import_test->error);
   mongoac_future_destroy (fut);

   data_dir = bson_strdup_printf ("%s/%s", g_test_dir, test->data_path);
   dirp = opendir (data_dir);
   if (!dirp) {
      perror ("opening data path");
      abort ();
   }

   i = 0;
   while ((dp = readdir (dirp)) != NULL) {
      if (!strcmp (ac_get_ext (dp->d_name), "txt")) {
         ++i;
      }
   }

   import_test->cnt = i;
   import_test->filenames = (char **) bson_malloc0 (i * sizeof (char *));
   import_test->paths = (char **) bson_malloc0 (i * sizeof (char *));
   rewinddir (dirp);
   i = 0;

   while ((dp = readdir (dirp)) != NULL) {
      if (!strcmp (ac_get_ext (dp->d_name), "txt")) {
         import_test->filenames[i] = bson_strdup (dp->d_name);
         import_test->paths[i] = bson_strdup_printf (
            "%s/%s/%s", g_test_dir, test->data_path, dp->d_name);
         ++i;
      }
   }

   assert (i == import_test->cnt);
   closedir (dirp);
   bson_free (data_dir);
}

static void
import_before (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   mongoac_future_t *fut;

   perf_test_before (test);

   fut = mongoac_collection_drop_async (import_test->collection, NULL, NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, import_test->error);
   ac_check_error ("import drop_async collection", import_test->error);
   mongoac_future_destroy (fut);

   fut = mongoac_database_create_collection_async (
      import_test->db, NULL, ac_sv ("corpus"), NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, import_test->error);
   ac_check_error ("import create_collection_async", import_test->error);
   mongoac_future_destroy (fut);

   if (import_test->add_file_id) {
      bson_t *create_indexes = BCON_NEW ("createIndexes",
                                         BCON_UTF8 ("corpus"),
                                         "indexes",
                                         "[",
                                         "{",
                                         "key",
                                         "{",
                                         "file",
                                         BCON_INT32 (1),
                                         "}",
                                         "name",
                                         BCON_UTF8 ("file_1"),
                                         "}",
                                         "]");
      fut = mongoac_database_run_command_async (
         import_test->db, NULL, ac_bv (create_indexes), NULL);
      ac_await_future (fut);
      (void) mongoac_future_get_bson (fut, import_test->error);
      ac_check_error ("import createIndexes", import_test->error);
      mongoac_future_destroy (fut);
      bson_destroy (create_indexes);
   }
}

static void *
_import_worker (void *p)
{
   import_shared_t *shared = (import_shared_t *) p;
   import_test_t *test = shared->test;
   bool add_file_id = test->add_file_id;
   mongoac_error_t *err = mongoac_error_new ();
   size_t docs_cap = 5000;
   bson_t *docs = bson_malloc (docs_cap * sizeof (bson_t));
   mongoac_bson_view_t *views =
      bson_malloc (docs_cap * sizeof (mongoac_bson_view_t));
   /* Keep 1 insert_many_async in flight per worker while parsing the next file
    * from disk, overlapping file I/O + JSON parsing with network + server I/O
    * driven by the dedicated make_progress_for() thread. */
   mongoac_future_t *in_flight = NULL;

   for (;;) {
      int file_idx =
         atomic_fetch_add_explicit (&shared->next_file, 1, memory_order_relaxed);
      bson_json_reader_t *reader;
      bson_error_t berr;
      size_t n_docs = 0;
      size_t j;
      int r;
      mongoac_bson_view_array_t arr;

      if (file_idx >= test->cnt) {
         break;
      }

      reader = bson_json_reader_new_from_file (test->paths[file_idx], &berr);
      if (!reader) {
         fprintf (stderr,
                  "ERROR: open %s: %s\n",
                  test->paths[file_idx],
                  berr.message);
         abort ();
      }

      for (;;) {
         if (n_docs == docs_cap) {
            docs_cap *= 2;
            docs = bson_realloc (docs, docs_cap * sizeof (bson_t));
            views =
               bson_realloc (views, docs_cap * sizeof (mongoac_bson_view_t));
         }
         bson_init (&docs[n_docs]);
         r = bson_json_reader_read (reader, &docs[n_docs], &berr);
         if (r < 0) {
            fprintf (stderr, "ERROR: reader_read: %s\n", berr.message);
            abort ();
         }
         if (r == 0) {
            bson_destroy (&docs[n_docs]);
            break;
         }
         if (add_file_id) {
            BSON_APPEND_UTF8 (&docs[n_docs], "file", test->filenames[file_idx]);
         }
         views[n_docs] = ac_bv (&docs[n_docs]);
         n_docs++;
      }

      bson_json_reader_destroy (reader);

      if (in_flight) {
         ac_await_future (in_flight);
         (void) mongoac_future_get_insert_many_result (in_flight, err);
         ac_check_error ("import insert_many_async", err);
         mongoac_future_destroy (in_flight);
         in_flight = NULL;
      }

      arr.ptr = views;
      arr.len = (uintptr_t) n_docs;
      in_flight = mongoac_collection_insert_many_async (
         test->collection, NULL, arr, NULL);

      for (j = 0; j < n_docs; j++) {
         bson_destroy (&docs[j]);
      }
   }

   if (in_flight) {
      ac_await_future (in_flight);
      (void) mongoac_future_get_insert_many_result (in_flight, err);
      ac_check_error ("import insert_many_async", err);
      mongoac_future_destroy (in_flight);
   }

   bson_free (views);
   bson_free (docs);
   mongoac_error_destroy (err);
   return NULL;
}

static void
import_task (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   import_shared_t shared;
   pthread_t workers[NUM_IMPORT_WORKERS];
   int n_workers = BSON_MIN (NUM_IMPORT_WORKERS, import_test->cnt);
   int i;

   shared.test = import_test;
   atomic_init (&shared.next_file, 0);

   for (i = 0; i < n_workers; i++) {
      if (pthread_create (&workers[i], NULL, _import_worker, &shared) != 0) {
         perror ("pthread_create");
         abort ();
      }
   }

   for (i = 0; i < n_workers; i++) {
      if (pthread_join (workers[i], NULL) != 0) {
         perror ("pthread_join");
         abort ();
      }
   }
}

static void
import_teardown (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   int i;

   if (!import_test->keep_db_on_teardown) {
      mongoac_future_t *fut =
         mongoac_database_drop_async (import_test->db, NULL, NULL);
      ac_await_future (fut);
      mongoac_future_get_void (fut, import_test->error);
      ac_check_error ("import teardown database_drop_async",
                      import_test->error);
      mongoac_future_destroy (fut);
   }

   for (i = 0; i < import_test->cnt; i++) {
      bson_free (import_test->filenames[i]);
      bson_free (import_test->paths[i]);
   }
   bson_free (import_test->filenames);
   bson_free (import_test->paths);

   mongoac_collection_destroy (import_test->collection);
   mongoac_database_destroy (import_test->db);
   ac_runtime_driver_stop (&import_test->driver);
   mongoac_client_shutdown (import_test->client);
   mongoac_client_destroy (import_test->client);
   mongoac_error_destroy (import_test->error);

   perf_test_teardown (test);
}

static perf_test_t *
import_perf_new (void)
{
   import_test_t *import_test = bson_malloc0 (sizeof (import_test_t));

   perf_test_init (&import_test->base,
                   "TestJsonMultiImport",
                   "parallel/ldjson_multi",
                   565000000);
   import_test->base.setup = import_setup;
   import_test->base.before = import_before;
   import_test->base.task = import_task;
   import_test->base.teardown = import_teardown;

   return (perf_test_t *) import_test;
}

/*
 *  -------- LDJSON MULTI-FILE EXPORT BENCHMARK -------------------------------
 */

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   ac_runtime_driver_t driver;
   mongoac_database_t *db;
   mongoac_collection_t *collection;
   mongoac_error_t *error;
   int cnt;
} export_test_t;

typedef struct {
   export_test_t *test;
   atomic_int next_file;
} export_shared_t;

static int
_setup_load_docs (void)
{
   perf_test_t *import = import_perf_new ();
   int cnt;

   ((import_test_t *) import)->add_file_id = true;
   ((import_test_t *) import)->keep_db_on_teardown = true;
   ac_run_test_as_utility (import);
   cnt = ((import_test_t *) import)->cnt;
   bson_free (import);
   return cnt;
}

static void
export_setup (perf_test_t *test)
{
   export_test_t *export_test = (export_test_t *) test;

   export_test->cnt = _setup_load_docs ();
   perf_test_setup (test);

   export_test->error = mongoac_error_new ();
   export_test->client = mongoac_client_new_with_uri_str (
      ac_sv (MONGOAC_PERF_URI), export_test->error);
   ac_check_error ("export client_new", export_test->error);
   ac_runtime_driver_start (&export_test->driver, export_test->client);

   export_test->db = mongoac_client_get_database (
      export_test->client, ac_sv ("perftest"), NULL);
   export_test->collection = mongoac_database_get_collection (
      export_test->db, ac_sv ("corpus"), NULL);
}

static void
export_before (perf_test_t *test)
{
   ac_prep_tmp_dir (test->data_path);
   perf_test_before (test);
}

static void *
_export_worker (void *p)
{
   export_shared_t *shared = (export_shared_t *) p;
   export_test_t *test = shared->test;
   mongoac_error_t *err = mongoac_error_new ();
   char *io_buf = bson_malloc (65536);

   for (;;) {
      int file_idx =
         atomic_fetch_add_explicit (&shared->next_file, 1, memory_order_relaxed);
      char filename[64];
      char path[PATH_MAX];
      bson_t query = BSON_INITIALIZER;
      mongoac_future_t *fut;
      const mongoac_cursor_t *borrowed;
      mongoac_cursor_t *cursor;
      FILE *fp;
      size_t doc_count = 0;

      if (file_idx >= test->cnt) {
         break;
      }

      bson_snprintf (filename, sizeof (filename), "ldjson%03d.txt", file_idx);
      BSON_APPEND_UTF8 (&query, "file", filename);

      fut = mongoac_collection_find_async (
         test->collection, NULL, ac_bv (&query), NULL);
      bson_destroy (&query);
      ac_await_future (fut);
      borrowed = mongoac_future_get_cursor (fut, err);
      ac_check_error ("export find_async", err);
      cursor = mongoac_cursor_clone (borrowed);
      mongoac_future_destroy (fut);

      bson_snprintf (
         path, PATH_MAX, "%s/%s", test->base.data_path, filename);
      fp = fopen (path, "w");
      if (!fp) {
         perror ("fopen");
         abort ();
      }
      setvbuf (fp, io_buf, _IOFBF, 65536);

      for (;;) {
         mongoac_bson_view_t raw;
         bson_t doc;
         char *json;
         size_t sz;

         fut = mongoac_cursor_next_async (cursor);
         ac_await_future (fut);
         raw = mongoac_future_get_optional_bson (fut, err);
         ac_check_error ("export cursor_next_async", err);

         if (!raw.ptr) {
            mongoac_future_destroy (fut);
            break;
         }

         BSON_ASSERT (bson_init_static (&doc, raw.ptr, raw.len));
         json = bson_as_legacy_extended_json (&doc, &sz);
         mongoac_future_destroy (fut);

         if (fwrite (json, 1, sz, fp) < sz || fputc ('\n', fp) == EOF) {
            perror ("fwrite");
            abort ();
         }
         bson_free (json);
         doc_count++;
      }

      if (doc_count == 0) {
         fprintf (stderr, "ERROR: exported 0 docs for %s\n", filename);
         abort ();
      }

      if (fclose (fp) != 0) {
         perror ("fclose");
         abort ();
      }
      mongoac_cursor_destroy (cursor);
   }

   bson_free (io_buf);
   mongoac_error_destroy (err);
   return NULL;
}

static void
export_task (perf_test_t *test)
{
   export_test_t *export_test = (export_test_t *) test;
   export_shared_t shared;
   pthread_t workers[NUM_EXPORT_WORKERS];
   int n_workers = BSON_MIN (NUM_EXPORT_WORKERS, export_test->cnt);
   int i;

   shared.test = export_test;
   atomic_init (&shared.next_file, 0);

   for (i = 0; i < n_workers; i++) {
      if (pthread_create (&workers[i], NULL, _export_worker, &shared) != 0) {
         perror ("pthread_create");
         abort ();
      }
   }

   for (i = 0; i < n_workers; i++) {
      if (pthread_join (workers[i], NULL) != 0) {
         perror ("pthread_join");
         abort ();
      }
   }
}

static void
export_teardown (perf_test_t *test)
{
   export_test_t *export_test = (export_test_t *) test;
   mongoac_future_t *fut;

   fut = mongoac_database_drop_async (export_test->db, NULL, NULL);
   ac_await_future (fut);
   mongoac_future_get_void (fut, export_test->error);
   ac_check_error ("export teardown database_drop_async", export_test->error);
   mongoac_future_destroy (fut);

   mongoac_collection_destroy (export_test->collection);
   mongoac_database_destroy (export_test->db);
   ac_runtime_driver_stop (&export_test->driver);
   mongoac_client_shutdown (export_test->client);
   mongoac_client_destroy (export_test->client);
   mongoac_error_destroy (export_test->error);

   perf_test_teardown (test);
}

static perf_test_t *
export_perf_new (void)
{
   export_test_t *export_test = bson_malloc0 (sizeof (export_test_t));

   perf_test_init (&export_test->base,
                   "TestJsonMultiExport",
                   "/tmp/TestJsonMultiExport",
                   565000000);
   export_test->base.setup = export_setup;
   export_test->base.before = export_before;
   export_test->base.task = export_task;
   export_test->base.teardown = export_teardown;

   return (perf_test_t *) export_test;
}

void
ac_parallel_perf (void)
{
   perf_test_t *tests[] = {
      import_perf_new (),
      export_perf_new (),
      NULL,
   };

   ac_run_perf_tests (tests);
}
