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

extern void
ac_bson_perf (void);
extern void
ac_driver_perf (void);
extern void
ac_parallel_perf (void);
extern void
ac_parallel_client_perf (void);

int
main (int argc, char **argv)
{
   ac_parse_args (argc, argv);

   ac_open_output ();
   ac_print_header ();

   ac_bson_perf ();
   ac_driver_perf ();
   ac_parallel_perf ();
   ac_parallel_client_perf ();

   ac_print_footer ();
   ac_close_output ();

   return 0;
}
