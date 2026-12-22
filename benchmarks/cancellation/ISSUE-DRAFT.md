<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Draft supplement to #6295

Target: <https://github.com/apache/datafusion-comet/issues/6295>.
Attach `cancellation-evidence.zip` from the local experiment's `phase2/drafts/`
directory before posting. The zip includes the unchanged-engine reproducer,
experimental source patches and raw evidence. The full draft below remains unposted.

A short result comment was posted at https://github.com/apache/datafusion-comet/issues/6295#issuecomment-6444621871.
Fork branch `research/cancellation-resource-return` is published at `b519b74b7`.
The short comment links to the committed prototype and results.

---

I reproduced this on `main` at `c4a0b1f2b`, and measured how long a short task waits
when submitted immediately after cancelling the long job.

The long job reads 16M rows with 32 long columns from two Parquet files and runs
`sortWithinPartitions("c0")`. Both task slots are occupied before cancellation,
and neither sort has produced its first row. The sink consumes all rows and
asserts that Comet uses native scan and sort. Cancellation uses
`cancelJobGroup` with `interruptOnCancel = true`.

Three runs per engine, with the default Comet batch size of 8192:

| Observation | Comet | Spark |
| --- | ---: | ---: |
| Cancel request to driver failure | 5.2–6.9 ms | 56.0–61.2 ms |
| Cancel request to last TaskEnd notification | 9.68–14.85 s | 85.7–104.1 ms |
| Short submission to first task-launch notification | 9.27–14.66 s | 77.0–101.8 ms |

Both cancelled Comet tasks still consumed their full 8M-row partitions. The first
long task's completion was followed by the short task's launch notification about
4–8 ms later. The short task also entered its executor consumer late, so this is
not just a delayed listener notification. Without a competing long job, the short
task was admitted in about 9 ms and completed in about 13 ms.

I also compared two local prototypes in a separate round with the same data and
one common probe. A fresh unchanged-engine run admitted the short task after
7.42 s. Checking Spark's interrupted flag immediately before and after
`executePlan` stopped cancelled output reaching the consumer, but short-task
admission still took 8.57–9.32 s (two runs). Adding a 25 ms watcher that cancels an
independent native token and wakes the native wait reduced admission to 23 ms
and 1.82 s (two runs). These small samples do not establish a latency bound or
normal-query overhead.

The remaining delay can be after signal delivery. In a separate diagnostic run,
the native cancel calls had returned by 27.0 ms after cancellation, and both
waiting `executePlan` calls had returned by 27.3 ms. The two `releasePlan` calls
then took 1.47–1.48 s; short-task admission took 1.50 s. This locates that run's
remaining delay inside native cleanup, but does not yet separate in-flight
polling, stream destruction, child tasks and reservation cleanup. A fast
diagnostic run completed both release calls by 25.8 ms after cancellation.

This was a release build with Spark 4.1.3, JDK 21.0.12, `local[2]`, two Tokio
workers, a 3 GiB heap and a 2 GiB off-heap pool, on an M3 Pro. Comet shuffle was
disabled to isolate the partition-local sort. The short DataFrame reused its
warm-up shuffle output, so its measured work was one aggregate-result task.
Task launch/end durations use monotonic listener receipt times and include
notification delay. Debug tracing was disabled for timing runs and enabled only
for the separate diagnostic runs. This is a constructed saturated-slot case; I
have not measured its frequency in a natural workload or physical memory reuse.

The `cancellation-reproducer.patch` in the attachment adds the baseline standalone
probe and runner to this commit. It needs Python 3.11+ and JDK 21. From
the repository root, build and run the commands in
`benchmarks/cancellation/README.md`, using `--rows 16000000` for preparation and
each run. It retains the executed plans, raw events, memory/CPU samples and
artifact hashes. That patch contains no production cancellation changes. The
prototype source patches and newer common probe are separate in the attachment;
they are experimental and have not been checked across supported Spark profiles.
