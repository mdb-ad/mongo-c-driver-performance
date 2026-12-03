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
#include <pthread.h>

#define NUM_IMPORT_WORKERS 16
#define MAX_IMPORT_IN_FLIGHT 24

#define NUM_EXPORT_WRITERS 16
#define MAX_EXPORT_CURSORS 16
#define MAX_EXPORT_WRITE_QUEUE 24
#define EXPORT_FILE_INIT_BUF_CAP (6 * 1024 * 1024)

/*
 *  -------- LDJSON MULTI-FILE IMPORT BENCHMARK -------------------------------
 */

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   mongoac_runtime_t *runtime;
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
   pthread_mutex_t mu;
   pthread_cond_t can_produce;
   pthread_cond_t can_consume;
   int next_file;
   int in_flight;
   mongoac_future_t **queue;
   int queue_len;
   int queue_cap;
} import_coord_t;

static void
import_setup (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   char *data_dir;
   DIR *dirp;
   struct dirent *dp;
   int i;

   perf_test_setup (test);

   import_test->error = mongoac_error_new ();
   import_test->client = mongoac_client_new_with_uri_str (
      ac_sv (MONGOAC_PERF_URI), import_test->error);
   ac_check_error ("import client_new", import_test->error);

   import_test->runtime = mongoac_client_get_runtime (import_test->client);
   import_test->db = mongoac_client_get_database (
      import_test->client, ac_sv ("perftest"), NULL);
   import_test->collection = mongoac_database_get_collection (
      import_test->db, ac_sv ("corpus"), NULL);

   mongoac_database_drop (import_test->db, NULL, NULL, import_test->error);
   ac_check_error ("import database_drop", import_test->error);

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

   perf_test_before (test);

   mongoac_collection_drop (
      import_test->collection, NULL, NULL, import_test->error);
   ac_check_error ("import drop collection", import_test->error);

   mongoac_database_create_collection (
      import_test->db, NULL, ac_sv ("corpus"), NULL, import_test->error);
   ac_check_error ("import create collection", import_test->error);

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
      mongoac_bson_t reply = mongoac_database_run_command (
         import_test->db, NULL, ac_bv (create_indexes), NULL, import_test->error);
      ac_check_error ("import createIndexes", import_test->error);
      mongoac_bson_destroy (reply);
      bson_destroy (create_indexes);
   }
}

static void *
_import_worker (void *p)
{
   import_coord_t *coord = (import_coord_t *) p;
   import_test_t *test = coord->test;
   bool add_file_id = test->add_file_id;
   size_t docs_cap = 5000;
   bson_t *docs = bson_malloc (docs_cap * sizeof (bson_t));
   mongoac_bson_view_t *views =
      bson_malloc (docs_cap * sizeof (mongoac_bson_view_t));

   for (;;) {
      int file_idx;
      bson_json_reader_t *reader;
      bson_error_t berr;
      size_t n_docs = 0;
      size_t j;
      int r;
      mongoac_bson_view_array_t arr;
      mongoac_future_t *fut;

      pthread_mutex_lock (&coord->mu);
      file_idx = coord->next_file++;
      pthread_mutex_unlock (&coord->mu);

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
            views = bson_realloc (views, docs_cap * sizeof (mongoac_bson_view_t));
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

      /* Bound total in-flight batches to limit peak memory usage. */
      pthread_mutex_lock (&coord->mu);
      while (coord->in_flight >= MAX_IMPORT_IN_FLIGHT) {
         pthread_cond_wait (&coord->can_produce, &coord->mu);
      }
      coord->in_flight++;
      pthread_mutex_unlock (&coord->mu);

      arr.ptr = views;
      arr.len = (uintptr_t) n_docs;
      /* Spawns onto the single client's Tokio runtime and copies raw BSON. */
      fut = mongoac_collection_insert_many_async (
         test->collection, NULL, arr, NULL);

      for (j = 0; j < n_docs; j++) {
         bson_destroy (&docs[j]);
      }

      pthread_mutex_lock (&coord->mu);
      coord->queue[coord->queue_len++] = fut;
      pthread_cond_signal (&coord->can_consume);
      pthread_mutex_unlock (&coord->mu);
   }

   bson_free (views);
   bson_free (docs);
   return NULL;
}

static void
import_task (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   import_coord_t coord;
   pthread_t workers[NUM_IMPORT_WORKERS];
   int n_workers = BSON_MIN (NUM_IMPORT_WORKERS, import_test->cnt);
   mongoac_future_t *active[MAX_IMPORT_IN_FLIGHT];
   int n_active = 0;
   int completed = 0;
   int i;

   memset (&coord, 0, sizeof (coord));
   coord.test = import_test;
   coord.queue_cap = import_test->cnt;
   coord.queue = bson_malloc (coord.queue_cap * sizeof (mongoac_future_t *));
   pthread_mutex_init (&coord.mu, NULL);
   pthread_cond_init (&coord.can_produce, NULL);
   pthread_cond_init (&coord.can_consume, NULL);

   for (i = 0; i < n_workers; i++) {
      if (pthread_create (&workers[i], NULL, _import_worker, &coord) != 0) {
         perror ("pthread_create");
         abort ();
      }
   }

   while (completed < import_test->cnt) {
      int harvested = 0;

      pthread_mutex_lock (&coord.mu);
      while (n_active == 0 && coord.queue_len == 0) {
         pthread_cond_wait (&coord.can_consume, &coord.mu);
      }
      while (coord.queue_len > 0 && n_active < MAX_IMPORT_IN_FLIGHT) {
         active[n_active++] = coord.queue[--coord.queue_len];
      }
      pthread_mutex_unlock (&coord.mu);

      mongoac_runtime_block_on_any_with_timeout (
         import_test->runtime, active, (uintptr_t) n_active, 2, import_test->error);
      if (mongoac_error_category (import_test->error) !=
          MONGOAC_ERROR_CATEGORY_NONE) {
         if (mongoac_error_category (import_test->error) ==
                MONGOAC_ERROR_CATEGORY_MONGOAC &&
             mongoac_error_code (import_test->error) ==
                MONGOAC_ERROR_CODE_TIMEOUT) {
            mongoac_error_clear (import_test->error);
         } else {
            ac_check_error ("import block_on_any", import_test->error);
         }
      }

      i = 0;
      while (i < n_active) {
         if (mongoac_future_is_ready (active[i])) {
            (void) mongoac_future_get_insert_many_result (active[i],
                                                          import_test->error);
            ac_check_error ("import insert_many_async", import_test->error);
            mongoac_future_destroy (active[i]);
            active[i] = active[--n_active];
            harvested++;
            completed++;
         } else {
            i++;
         }
      }

      if (harvested > 0) {
         pthread_mutex_lock (&coord.mu);
         coord.in_flight -= harvested;
         pthread_cond_broadcast (&coord.can_produce);
         pthread_mutex_unlock (&coord.mu);
      }
   }

   for (i = 0; i < n_workers; i++) {
      if (pthread_join (workers[i], NULL) != 0) {
         perror ("pthread_join");
         abort ();
      }
   }

   pthread_cond_destroy (&coord.can_consume);
   pthread_cond_destroy (&coord.can_produce);
   pthread_mutex_destroy (&coord.mu);
   bson_free (coord.queue);
}

static void
import_teardown (perf_test_t *test)
{
   import_test_t *import_test = (import_test_t *) test;
   int i;

   if (!import_test->keep_db_on_teardown) {
      mongoac_database_drop (import_test->db, NULL, NULL, import_test->error);
      ac_check_error ("import teardown database_drop", import_test->error);
   }

   for (i = 0; i < import_test->cnt; i++) {
      bson_free (import_test->filenames[i]);
      bson_free (import_test->paths[i]);
   }
   bson_free (import_test->filenames);
   bson_free (import_test->paths);

   mongoac_collection_destroy (import_test->collection);
   mongoac_database_destroy (import_test->db);
   mongoac_client_shutdown (import_test->client);
   mongoac_client_destroy (import_test->client);
   mongoac_runtime_destroy (import_test->runtime);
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
   int file_idx;
   uint8_t *data;
   size_t len;
   size_t doc_count;
} export_file_buf_t;

typedef struct {
   pthread_mutex_t mu;
   pthread_cond_t not_empty;
   pthread_cond_t not_full;
   export_file_buf_t items[MAX_EXPORT_WRITE_QUEUE];
   int head;
   int tail;
   int count;
   bool done;
   const char *out_dir;
} export_write_queue_t;

typedef enum {
   SLOT_FINDING = 0,
   SLOT_NEXT = 1,
} export_slot_state_t;

typedef struct {
   export_slot_state_t state;
   int file_idx;
   mongoac_cursor_t *cursor;
   uint8_t *buf;
   size_t len;
   size_t cap;
   size_t doc_count;
} export_cursor_slot_t;

typedef struct {
   perf_test_t base;
   mongoac_client_t *client;
   mongoac_runtime_t *runtime;
   mongoac_database_t *db;
   mongoac_collection_t *collection;
   mongoac_error_t *error;
   int cnt;
} export_test_t;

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

   export_test->runtime = mongoac_client_get_runtime (export_test->client);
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

static void
write_queue_push (export_write_queue_t *q, export_file_buf_t item)
{
   pthread_mutex_lock (&q->mu);
   while (q->count == MAX_EXPORT_WRITE_QUEUE) {
      pthread_cond_wait (&q->not_full, &q->mu);
   }
   q->items[q->tail] = item;
   q->tail = (q->tail + 1) % MAX_EXPORT_WRITE_QUEUE;
   q->count++;
   pthread_cond_signal (&q->not_empty);
   pthread_mutex_unlock (&q->mu);
}

static bool
write_queue_pop (export_write_queue_t *q, export_file_buf_t *out)
{
   pthread_mutex_lock (&q->mu);
   while (q->count == 0 && !q->done) {
      pthread_cond_wait (&q->not_empty, &q->mu);
   }
   if (q->count == 0 && q->done) {
      pthread_mutex_unlock (&q->mu);
      return false;
   }
   *out = q->items[q->head];
   q->head = (q->head + 1) % MAX_EXPORT_WRITE_QUEUE;
   q->count--;
   pthread_cond_signal (&q->not_full);
   pthread_mutex_unlock (&q->mu);
   return true;
}

static void *
_export_writer_thread (void *p)
{
   export_write_queue_t *q = (export_write_queue_t *) p;
   export_file_buf_t item;
   char *io_buf = bson_malloc (65536);

   while (write_queue_pop (q, &item)) {
      char path[PATH_MAX];
      FILE *fp;
      size_t off = 0;
      size_t written_docs = 0;

      bson_snprintf (
         path, PATH_MAX, "%s/ldjson%03d.txt", q->out_dir, item.file_idx);
      fp = fopen (path, "w");
      if (!fp) {
         perror ("fopen");
         abort ();
      }
      setvbuf (fp, io_buf, _IOFBF, 65536);

      while (off < item.len) {
         uint32_t doc_len;
         bson_t doc;
         char *json;
         size_t sz;

         assert (off + 4 <= item.len);
         memcpy (&doc_len, item.data + off, 4);
         doc_len = BSON_UINT32_FROM_LE (doc_len);
         assert (doc_len >= 5 && off + doc_len <= item.len);

         BSON_ASSERT (bson_init_static (&doc, item.data + off, doc_len));
         json = bson_as_legacy_extended_json (&doc, &sz);
         if (fwrite (json, 1, sz, fp) < sz || fputc ('\n', fp) == EOF) {
            perror ("fwrite");
            abort ();
         }
         bson_free (json);
         off += doc_len;
         written_docs++;
      }

      if (written_docs != item.doc_count) {
         fprintf (stderr,
                  "ERROR: expected %zu docs, wrote %zu\n",
                  item.doc_count,
                  written_docs);
         abort ();
      }

      if (fclose (fp) != 0) {
         perror ("fclose");
         abort ();
      }
      bson_free (item.data);
   }

   bson_free (io_buf);
   return NULL;
}

static mongoac_future_t *
_start_export_find (export_test_t *test, export_cursor_slot_t *slot, int file_idx)
{
   char filename[64];
   bson_t query = BSON_INITIALIZER;
   mongoac_future_t *fut;

   bson_snprintf (filename, sizeof (filename), "ldjson%03d.txt", file_idx);
   BSON_APPEND_UTF8 (&query, "file", filename);

   slot->state = SLOT_FINDING;
   slot->file_idx = file_idx;
   slot->cursor = NULL;
   slot->cap = EXPORT_FILE_INIT_BUF_CAP;
   slot->buf = bson_malloc (slot->cap);
   slot->len = 0;
   slot->doc_count = 0;

   fut = mongoac_collection_find_async (
      test->collection, NULL, ac_bv (&query), NULL);
   bson_destroy (&query);
   return fut;
}

static void
export_task (perf_test_t *test)
{
   export_test_t *export_test = (export_test_t *) test;
   export_write_queue_t wq;
   pthread_t writers[NUM_EXPORT_WRITERS];
   export_cursor_slot_t slots[MAX_EXPORT_CURSORS];
   mongoac_future_t *futures[MAX_EXPORT_CURSORS];
   int n_active = 0;
   int next_file = 0;
   int i;

   memset (&wq, 0, sizeof (wq));
   wq.out_dir = test->data_path;
   pthread_mutex_init (&wq.mu, NULL);
   pthread_cond_init (&wq.not_empty, NULL);
   pthread_cond_init (&wq.not_full, NULL);

   for (i = 0; i < NUM_EXPORT_WRITERS; i++) {
      if (pthread_create (&writers[i], NULL, _export_writer_thread, &wq) != 0) {
         perror ("pthread_create");
         abort ();
      }
   }

   while (n_active < MAX_EXPORT_CURSORS && next_file < export_test->cnt) {
      futures[n_active] =
         _start_export_find (export_test, &slots[n_active], next_file++);
      n_active++;
   }

   while (n_active > 0) {
      (void) mongoac_runtime_block_on_any (
         export_test->runtime, futures, (uintptr_t) n_active, export_test->error);
      ac_check_error ("export block_on_any", export_test->error);

      i = 0;
      while (i < n_active) {
         if (!mongoac_future_is_ready (futures[i])) {
            i++;
            continue;
         }

         if (slots[i].state == SLOT_FINDING) {
            const mongoac_cursor_t *borrowed =
               mongoac_future_get_cursor (futures[i], export_test->error);
            ac_check_error ("export find_async", export_test->error);
            slots[i].cursor = mongoac_cursor_clone (borrowed);
            mongoac_future_destroy (futures[i]);
            slots[i].state = SLOT_NEXT;
            futures[i] = mongoac_cursor_next_async (slots[i].cursor);
            i++;
         } else {
            mongoac_bson_view_t doc =
               mongoac_future_get_optional_bson (futures[i], export_test->error);
            ac_check_error ("export cursor_next_async", export_test->error);

            if (doc.ptr != NULL) {
               if (slots[i].len + doc.len > slots[i].cap) {
                  while (slots[i].len + doc.len > slots[i].cap) {
                     slots[i].cap *= 2;
                  }
                  slots[i].buf = bson_realloc (slots[i].buf, slots[i].cap);
               }
               memcpy (slots[i].buf + slots[i].len, doc.ptr, doc.len);
               slots[i].len += doc.len;
               slots[i].doc_count++;

               mongoac_future_destroy (futures[i]);
               futures[i] = mongoac_cursor_next_async (slots[i].cursor);
               i++;
            } else {
               export_file_buf_t completed_file;

               assert (slots[i].doc_count > 0);
               mongoac_future_destroy (futures[i]);
               mongoac_cursor_destroy (slots[i].cursor);

               completed_file.file_idx = slots[i].file_idx;
               completed_file.data = slots[i].buf;
               completed_file.len = slots[i].len;
               completed_file.doc_count = slots[i].doc_count;
               write_queue_push (&wq, completed_file);

               if (next_file < export_test->cnt) {
                  futures[i] =
                     _start_export_find (export_test, &slots[i], next_file++);
                  i++;
               } else {
                  n_active--;
                  if (i < n_active) {
                     futures[i] = futures[n_active];
                     slots[i] = slots[n_active];
                  }
               }
            }
         }
      }
   }

   pthread_mutex_lock (&wq.mu);
   wq.done = true;
   pthread_cond_broadcast (&wq.not_empty);
   pthread_mutex_unlock (&wq.mu);

   for (i = 0; i < NUM_EXPORT_WRITERS; i++) {
      if (pthread_join (writers[i], NULL) != 0) {
         perror ("pthread_join");
         abort ();
      }
   }

   pthread_cond_destroy (&wq.not_full);
   pthread_cond_destroy (&wq.not_empty);
   pthread_mutex_destroy (&wq.mu);
}

static void
export_teardown (perf_test_t *test)
{
   export_test_t *export_test = (export_test_t *) test;

   mongoac_database_drop (export_test->db, NULL, NULL, export_test->error);
   ac_check_error ("export teardown database_drop", export_test->error);

   mongoac_collection_destroy (export_test->collection);
   mongoac_database_destroy (export_test->db);
   mongoac_client_shutdown (export_test->client);
   mongoac_client_destroy (export_test->client);
   mongoac_runtime_destroy (export_test->runtime);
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
