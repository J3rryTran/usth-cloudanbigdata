# Experimental Evaluation of Data Compression in Apache Spark on HDFS

USTH InfraCloud project — technical report

## 1. Objective and summary

This study measures what storage-level compression (files compressed in HDFS) and communication-level compression (Spark shuffle data) cost and save on a small distributed cluster. It covers four codecs (Snappy, LZ4, Gzip, Zstandard) against an uncompressed baseline, three workloads with different resource profiles, and four dataset sizes from 256 MiB to 2 GiB. Every configuration ran at least three times, and five times where the effects were closest to the noise. Execution time, CPU, memory, disk and network were recorded for every run.

Compression is usually recommended as a way to make I/O-bound jobs faster, but every byte it removes costs CPU, and this cluster had only two executor cores. Its outcome therefore depended on which resource limited the job:

- **The cost grew with every byte.** gzip-6 was the slowest codec. Its CPU cost matched the single-core benchmark within about 10 %, and it made the I/O-bound job take 6–48 % longer at every size. Zstandard reached gzip's compression ratio with one eighth of the CPU, which makes it the best ratio-for-CPU trade-off.
- **A fast codec cost less CPU than it saved.** Every byte removed also saved CPU in the DataNodes, the kernel and the network encryption, about 3–6 s per GB moved. With LZ4 at both levels, the workers used 14 % less CPU in total on the I/O-bound job. Run time followed a simple balance between the CPU a codec adds to the tasks and the waiting it removes from them, which predicts the measured time changes within 0.4 s at the median.
- **The benefit appeared only beyond executor memory, and only for the I/O-bound job.** Up to 1 GiB, no configuration was measurably faster than no compression. At 2 GiB, where each executor held twice its heap, every LZ4 and Snappy configuration made the I/O-bound job 4–10 % faster on average, and LZ4 at both levels was faster in all five repetitions. The balanced job gained nothing measurable even though it spilled to disk. Storage compression saved it as many seconds as the I/O-bound job, but in a run twice as long, and compressing its spill cost more CPU than it saved.
- **The CPU-bound job was unaffected.** It stayed within ±6 % of the baseline with every configuration, so compressing its input only saved space.
- **Storage compression saved more traffic than shuffle compression.** It saved 28–44 % of network traffic against 14–24 %, because HDFS replication moves more data between the workers than the shuffle does.
- **Combining both levels depended on the codec.** With zstd at both levels, the jobs were slower than with either level alone. With fast codecs, combining was as good as the better single level.

On a small, virtualised cluster, compression is first a storage optimisation. A fast codec costs almost nothing, so it is a safe default. Speed gains should not be expected until the data no longer fits in memory, and then only for jobs that spend most of their time moving data.

## 2. Experimental infrastructure

### 2.1 Cluster

| Node | Role | Resources | Software |
| --- | --- | --- | --- |
| node332 (remote server) | HDFS NameNode, Spark standalone Master | 2 GB memory cap for project containers (`usthcluster.slice`) | Hadoop 3.5.0, Spark 4.2.1 |
| worker-1, worker-2 (KVM guests on one laptop) | HDFS DataNode, Spark Worker (one executor each) | 2 vCPU, 3 GB RAM, 60 GB disk per VM; 512 MiB DataNode + 1,536 MiB Spark Worker inside a 2 GB cgroup slice | Ubuntu 22.04, Docker 29.1, OpenJDK 21 (IBM Semeru) |
| laptop (KVM host) | Monitoring (Prometheus), experiment driver | Intel Core i5-11320H, 4 cores / 8 threads, 16 GB RAM | Prometheus 3.16, Python 3.14 |

All machines are joined by a Tailscale WireGuard mesh, and every service binds to its Tailscale address. The two workers reach each other directly over the host bridge: about 1 ms latency and 287 MB/s measured with a TCP stream. node332 is reachable only through a Tailscale DERP relay, at about 100 ms and 2–3 MB/s.

Each worker runs one Spark executor with 1 core and a 512 MiB heap. That gives 2 cores and 1 GiB of executor memory in total, so the datasets range from a quarter of the cluster's executor memory (256 MiB) to twice it (2 GiB). The driver runs in client mode on worker-1, outside the resource slice. HDFS uses replication 2.

Experiment data is kept on the two workers. Their DataNode volumes carry the HDFS storage type tag `SSD`, the experiment directories use the `ALL_SSD` placement policy, and the workers reject connections to node332's DataNode port. Without these measures, about half of the second replicas landed on node332. A 128 MB block then took 50–60 s to write across the relay, and the slowest link would have dominated every measurement. The NameNode and the Spark Master stay on node332. Their RPC traffic is light and the same in every configuration. Section 2 of [the VM setup report](vm_setup_report.md) and [the HDFS README](../hdfs/README.md) document the deployment.

### 2.2 Monitoring

node_exporter runs on each worker and Prometheus scrapes it every second from the laptop, outside the cluster. For each run, [runmetrics.py](../monitoring/runmetrics.py) combines two sources:

- **Node counters over the run window:** CPU seconds by mode (user, system, iowait, steal), average and peak memory, disk bytes, operations and busy time, and bytes on the Tailscale interface (`tailscale0`, the application payload) and on the NIC.
- **The Spark event log:** application and stage wall time, executor CPU and run time, HDFS input and output bytes, shuffle bytes written and read (local and remote), shuffle write time, shuffle fetch wait, spill and GC time, and the compression settings in force.

"Shuffle execution time" is the wall time of the stages that write or read shuffle data. Network traffic is the sum of bytes received on `tailscale0` by both workers.

## 3. Dataset

The input is the English Wikipedia dump of 1 November 2026 (`pages-articles` parts 1–4, 1.62 GB of bzip2; SHA-1 checked). [prepare_wiki.py](../datasets/wiki/prepare_wiki.py) keeps main-namespace articles and strips templates, tables, references, file and category links, markup and headings. It writes one paragraph per line as `page_id<TAB>title<TAB>text`. The corpus has 216,872 articles, 8.99 million paragraphs and 2.61 GB of UTF-8 text.

Natural-language text is used deliberately. Synthetic random data either does not compress at all or compresses unrealistically well, and either would distort the trade-off under study.

| Dataset | Bytes | Lines (paragraphs) | Articles | Words |
| --- | --- | --- | --- | --- |
| wiki-256m | 268,435,437 | 850,870 | 10,987 | 41.5 M |
| wiki-512m | 536,870,207 | 1,760,767 | 25,664 | 83.1 M |
| wiki-1g | 1,073,741,228 | 3,642,965 | 67,681 | 166.2 M |
| wiki-2g | 2,147,483,570 | 7,328,757 | 166,281 | 333.8 M |

The four datasets are nested prefixes of the same ordered corpus, cut at line boundaries, so no line is duplicated. Sizes stop at 2 GiB because of the 20 GB HDFS quota. With replication 2, the five storage variants of a 2 GiB dataset plus its job output occupy about 15 GB. The brief allows sizes to be chosen "depending on the available infrastructure". The 8× range spans the regimes that matter here: data that fits in executor memory and data that must spill.

## 4. Workloads

All three applications use the Spark DataFrame API, so all computation stays in the JVM and no Python workers are involved ([benchmark.py](../jobs/benchmark.py)). Each reads one storage variant of a dataset and writes its output with the same storage codec. The workloads were calibrated on the 2 GiB dataset without compression before the campaign.

| App | Profile | Logic | Executor CPU / run time | Input → shuffle → output (2 GiB, C0) |
| --- | --- | --- | --- | --- |
| `shufflecopy` | I/O-bound | Read every line, hash-repartition all of it by `page_id`, write it back | 43 % | 2.1 GB → 2.4 GB → 2.1 GB |
| `textstats` | Balanced | Tokenise every paragraph to compute per-article word and paragraph counts; join the statistics back onto every paragraph (forced shuffle-merge join); write the enriched paragraphs | 71 % | 4.3 GB (input read twice) → 2.4 GB → 2.2 GB; 1.9 GB spilled |
| `fingerprint` | CPU-bound | Eight rounds of SHA-256 over every paragraph, then a 256-bucket histogram | 92 % | 2.1 GB → ≈0 → ≈0 |

A first candidate for the balanced profile, word count, was dropped. Map-side partial aggregation shrank its shuffle to 4 % of the input, and executor CPU was 87 % of run time, so it behaved as a second CPU-bound job. Section 7 characterises the three workloads with the campaign's own measurements.

## 5. Compression configurations and procedure

### 5.1 Codecs

| Codec | Storage level (Hadoop codec in HDFS) | Communication level (Spark `spark.io.compression.codec`) |
| --- | --- | --- |
| none | uncompressed text | `spark.shuffle.compress=false`, `spark.shuffle.spill.compress=false` |
| Snappy | `SnappyCodec` (snappy-java) | `snappy`, 32 KiB blocks |
| LZ4 | `Lz4Codec` (lz4-java) | `lz4`, 32 KiB blocks (Spark's default) |
| Gzip | `GzipCodec`, native zlib, default level 6 | not supported by Spark |
| Zstandard | `ZStandardCodec`, native libzstd, level 3 | `zstd`, level 1 |

Spark's distribution does not ship `libhadoop.so`, and Hadoop's `ZStandardCodec` cannot run without it. The Spark image therefore copies the native library from the Hadoop 3.5.0 image; with it, gzip also uses native zlib.

### 5.2 Configuration matrix

| Configuration | Storage | Shuffle | Instances |
| --- | --- | --- | --- |
| C0 | none | off | 1 |
| C1-x | x ∈ {snappy, lz4, gzip, zstd} | off | 4 |
| C2-y | none | y ∈ {lz4, snappy, zstd} | 3 |
| C3-x | x ∈ {snappy, lz4, zstd} | same codec x | 3 |

That makes 11 configurations × 3 applications × 4 sizes × 3 repetitions = 396 measured runs. At 2 GiB, the differences between fast codecs and C0 turned out to be of the same order as the run-to-run noise, so `shufflecopy` and `textstats` received two more repetitions of all 11 configurations, run in a new shuffled order (44 runs, 440 in total). In addition, 20 `prepare` runs wrote each dataset once per storage codec.

### 5.3 Procedure

- **Storage variants.** For each size, the `prepare` job rewrote the uploaded text once per storage codec under `/data/wiki/<size>/<codec>`. Its duration and CPU give the in-cluster cost of compressing. Every variant has 16 part files (one per input split). All codecs here produce non-splittable files, so each file is read by exactly one task and every variant is read with the same 16-way parallelism.
- **Fixed Spark settings.** Adaptive query execution is disabled, so that compressed shuffle sizes cannot change partition coalescing. `spark.rdd.compress` is off; Spark 4 turns it on by default. There are 16 shuffle partitions, and the event logs are compressed with zstd in every run alike.
- **Cold reads.** Before each run, both workers flush and drop the page cache, so every run reads its input from disk.
- **Order.** Sizes are processed one at a time so the data fits the HDFS quota. Within each size and repetition, the order of the 33 (application, configuration) runs is shuffled with a fixed seed, so slow drift on the shared host is not confounded with any configuration.
- **Recording.** Each run is stored as one JSON file in [results/raw/](../results/raw/). [analyze.py](../experiments/analyze.py) aggregates them as mean ± standard deviation over the repetitions.
- **Paired comparison.** Each repetition runs every configuration of a size within one block of about 45 minutes, so slow changes in the host's speed affect all configurations of a repetition alike. At 2 GiB, where the effects are smallest, each configuration is therefore also compared with the C0 run of the same repetition. The reported value is the geometric mean of the per-repetition speed-ups, with a 95 % t interval on the log ratio ([report_tables.py](../experiments/report_tables.py)).

### 5.4 Intrinsic codec benchmark

Section 4 of the brief asks first for the codecs' intrinsic characteristics. [codec_bench.py](../experiments/codec_bench.py) compresses and decompresses the first 256 MiB of the corpus in 4 MiB chunks, five times per codec. It runs single-threaded, pinned to one vCPU of worker-1, so it uses the CPU the cluster runs on. It uses the same native libraries (zlib, libzstd, LZ4 frame, Snappy) at the levels used in the cluster, plus extra gzip and zstd levels for the trade-off curve.

## 6. Intrinsic codec characteristics

Results are in [codec_bench.json](../results/codec_bench.json) and Figures 6 and 7. All times are for one vCPU of worker-1. The level-6 gzip and level-3 zstd rows are the levels used for storage in HDFS. Level-1 zstd is the level Spark uses for shuffle.

| Codec (level) | Ratio | Space saved | Compression MB/s | Decompression MB/s | CPU s per GB compressed | CPU s per GB decompressed |
| --- | --- | --- | --- | --- | --- | --- |
| Snappy | 1.82 | 45 % | 403 | 844 | 2.5 | 1.2 |
| LZ4 | 1.82 | 45 % | 440 | 1,566 | 2.3 | 0.6 |
| zstd-1 | 2.65 | 62 % | 347 | 883 | 2.9 | 1.1 |
| zstd-3 | 2.93 | 66 % | 219 | 802 | 4.6 | 1.3 |
| zstd-9 | 3.27 | 69 % | 50 | 827 | 20.0 | 1.2 |
| gzip-1 | 2.45 | 59 % | 108 | 296 | 9.2 | 3.4 |
| gzip-6 | 2.89 | 65 % | 28 | 303 | 35.7 | 3.3 |

![Compression ratio per codec](../results/figures/fig06_ratio_vs_codec.png)

![Compression speed vs ratio](../results/figures/fig07_codec_tradeoff.png)

The codecs fall into two groups.

- **Fast codecs.** LZ4 and Snappy remove 45 % of the bytes at more than 400 MB/s. They compress the text equally well. LZ4 decompresses twice as fast as Snappy.
- **Dense codecs.** gzip-6 and zstd-3 remove about two thirds of the bytes. They differ sharply in cost. To reach the same ratio, gzip-6 compresses 8 times slower than zstd-3 and decompresses 2.6 times slower.

Zstandard is the best trade-off at every level. zstd-1 keeps 80 % of LZ4's compression speed and saves 62 % of the bytes instead of 45 %. zstd-9 compresses best of all. Zstandard decompresses at the same speed at every level, so a higher level costs only on write.

The cluster confirms the benchmark. When the `prepare` job writes 256 MiB, gzip-6 adds 9.8 s of executor CPU over the uncompressed write, and the benchmark predicts 35.7 s/GB × 0.27 GB ≈ 9.6 s. The ratios measured in HDFS are within 1 % of the benchmark: 1.81 for Snappy, 1.81 for LZ4, 2.89 for gzip and 2.92 for zstd. Inside Spark, Snappy and LZ4 run through Java libraries (snappy-java, lz4-java), so their absolute speeds may differ somewhat from these native figures.

Figure 12 shows the same cost from the cluster's side: the time to write each storage variant once. At 2 GiB, the uncompressed write took 49.6 s, LZ4 47.9 s, Snappy 52.8 s, zstd 56.8 s and gzip 87.8 s (one run per point).

![Cost of writing each storage variant](../results/figures/fig12_prepare_cost.png)

## 7. What limits each workload

Whether compression can save time depends on what a job is waiting for, so the uncompressed runs (C0) are characterised first (Figure 10).

![Workload characterisation](../results/figures/fig10_workload_characterisation.png)

| App | Executor CPU / run time (256 MiB → 2 GiB) | I/O wait per run, 2 GiB | Disk bytes per input byte | Network bytes per input byte |
| --- | --- | --- | --- | --- |
| `shufflecopy` | 0.28 → 0.41 | 5 s | 5.3 | 1.6 |
| `textstats` | 0.53 → 0.73 | 3 s | 7.4 | 1.6 |
| `fingerprint` | 0.76 → 0.91 | 1 s | 1.1 | ≈ 0 |

The three profiles separate as designed. `fingerprint` keeps its executors busy computing, while `shufflecopy` spends most of its task time off the CPU and moves five bytes through the disks for every byte of input. The CPU share of every job rises with size, because the fixed start-up cost of the application weighs less on longer runs.

The off-CPU time of `shufflecopy` is not spent waiting for the disks. Across both workers, I/O wait stays at about 1 s per run up to 1 GiB and 5 s at 2 GiB, out of runs of 45 s and 67 s. The tasks wait instead on the HDFS write pipeline, which sends each output block to the other worker, and on shuffle fetches. On this cluster those transfers cross a virtual bridge at 287 MB/s and are encrypted by WireGuard, so their cost shows up as CPU time outside the Spark tasks rather than as I/O wait. We did not profile the DataNode or the network stack separately, so this attribution is inferred from the counters, not measured directly. Section 12.2 shows that the CPU spent outside the executors tracks the bytes moved.

One consequence matters for everything that follows. On the workers, the bytes that compression removes are cheap to move: the disks are virtual disks on the laptop's NVMe SSD, and the "network" between workers is a virtual bridge inside one host. Removing bytes saves little time unless the bytes are numerous enough to hit a real limit.

## 8. Storage compression: every codec saves space, but only fast codecs pay for it in time

### 8.1 Bytes saved

Storage compression reduces three kinds of traffic at once (Figure 4). The input read from HDFS shrinks by the codec's ratio. The output written to HDFS shrinks by the same ratio, on both replicas. And because the second replica of every output block is sent to the other worker, the network traffic shrinks too.

![Disk bytes vs size, storage codecs](../results/figures/fig04_disk_vs_size_storage.png)

| Storage codec (C1) | Worker disk bytes vs C0, `shufflecopy` | Worker disk bytes vs C0, `textstats` | Network bytes vs C0, `shufflecopy` / `textstats` |
| --- | --- | --- | --- |
| Snappy, LZ4 | −26 to −31 % | −27 to −38 % | −28 to −31 % |
| zstd | −39 to −44 % | −39 to −49 % | −42 to −44 % |
| gzip | −39 to −43 % | −34 to −52 % | −42 to −44 % |

The ranges cover the four dataset sizes. Disk savings are smaller than the space saved in HDFS (45 % for the fast codecs, 65 % for the dense ones) because shuffle files and spills are not affected by the storage codec. For `fingerprint`, which writes almost nothing, the disk saving equals the input saving: 28–42 % with the fast codecs and 39–61 % with the dense ones.

### 8.2 CPU added

The CPU cost of storage compression is predictable from the codec benchmark (Figure 3). For each run, the predicted cost is the number of bytes read multiplied by the decompression cost per byte, plus the number of bytes written multiplied by the compression cost per byte. The prediction and the measurement agree closely for gzip:

| Executor CPU added by gzip-6 storage | 256 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- |
| `shufflecopy`, predicted / measured | 10.5 / 10.5 s | 41.9 / 43.5 s | 83.8 / 88.9 s |
| `textstats`, predicted / measured | 11.6 / 10.7 s | 46.6 / 49.7 s | 93.1 / 97.3 s |

![Executor CPU vs size](../results/figures/fig03_cpu_vs_size.png)

![CPU overhead vs size](../results/figures/fig03b_cpu_overhead_vs_size.png)

Almost all of gzip's cost comes from compressing the output, since writing costs 35.7 s/GB against 3.3 s/GB for reading. In relative terms, gzip adds 120–240 % to the executor CPU of `shufflecopy`, 37–62 % to that of `textstats`, and 0–3 % to that of `fingerprint`. The fast codecs add at most 24 %, within the run-to-run noise of executor CPU on this host (about ±10 s at 2 GiB). zstd adds about twice what the benchmark predicts: 23 s against 13 s for `shufflecopy` at 2 GiB. A plausible cause is the small buffers through which Hadoop's `ZStandardCodec` calls libzstd, but we did not test it. Section 12.1 narrows the excess down to Hadoop's codec path.

### 8.3 Time

![Execution time vs size, storage codecs](../results/figures/fig01_time_vs_size_storage.png)

Execution time follows from the two previous subsections (Figure 1; full tables in the appendix). gzip is slower than no compression for every job that writes data, and its penalty grows with size: `shufflecopy` takes 2.4 s longer at 256 MiB, 8.3 s at 512 MiB, 18 s at 1 GiB and 34 s at 2 GiB (speed-up 0.94, 0.82, 0.71, 0.66). gzip was slower than C0 in every one of the five paired repetitions at 2 GiB, for both data-moving jobs. zstd brings `shufflecopy` to 0.89 at 1 GiB and 1.00 at 2 GiB. LZ4 and Snappy stay within the noise up to 1 GiB, at 0.97–1.07. At 2 GiB they make `shufflecopy` faster in four of five repetitions, by 6 % (LZ4, 95 % CI 0.96–1.17) and 5 % (Snappy, 1.00–1.12). On `textstats` they stay neutral, at 1.02 and 0.99.

`fingerprint` is unaffected: every storage codec stays between 0.94 and 1.03 at every size, within one standard deviation of C0. Storage codecs add 0–8 % to its executor CPU at 2 GiB, within the noise, against 180 s of hashing.

## 9. Shuffle compression: half the shuffle bytes, a small share of the run

Shuffle compression acts on a smaller share of the traffic than storage compression (Figures 2, 5 and 11). With LZ4 or Snappy, the shuffle data written by `shufflecopy` and `textstats` falls from 2.4 GB to 1.3 GB at 2 GiB, and with zstd to 0.9 GB. But only the half of the shuffle that is fetched from the other worker crosses the network, and the output's replication traffic is unchanged. Network bytes therefore fall by only 14–18 % with Snappy or LZ4 and by 22–23 % with zstd.

![Network bytes vs size, shuffle codecs](../results/figures/fig05_network_vs_size_shuffle.png)

![Shuffle stage time vs size](../results/figures/fig11_shuffle_time_vs_size.png)

![Execution time vs size, shuffle codecs](../results/figures/fig02_time_vs_size_shuffle.png)

The time saved is correspondingly small. Shuffle fetch wait averages less than 1.5 s per run in every undisturbed configuration, so there is little waiting for the codec to remove. Up to 1 GiB, every shuffle codec is within the noise or slightly slower (0.93–1.03). At 2 GiB, `textstats` spills 1.9 GB to disk in its sort-merge join, and shuffle compression also compresses the spill (to 1.0 GB with LZ4 and 0.7 GB with zstd). Halving the spill did not make `textstats` faster: the shuffle codecs reach 0.95–0.99, and each was slower than C0 in at least three of five repetitions. On `shufflecopy`, LZ4 reaches 1.08 (95 % CI 0.93–1.25) and Snappy 1.04, faster in four and two of five repetitions. The extra CPU is modest, at 1–10 % for `textstats` and 2–25 % for `shufflecopy`.

Storage compression turns out to save more network traffic than shuffle compression on this cluster: 28–44 % against 14–23 % for the two shuffle-heavy jobs. HDFS replication moves more bytes between the workers than the shuffle does, and only storage compression shrinks it.

## 10. Combining both levels: fast codecs add up, dense codecs compound their CPU

![Execution time by configuration](../results/figures/fig08_time_vs_config.png)

![Execution time by configuration, every size](../results/figures/fig08b_time_vs_config_by_size.png)

When both levels use the same codec (C3), the byte savings add up. Network traffic falls by 44–47 % with Snappy or LZ4 and by 63–66 % with zstd, and disk traffic by 36–53 % and 55–71 %. Whether the time adds up depends on the codec.

- **Fast codecs.** C3-Snappy and C3-LZ4 run at least as fast as the better of their single-level configurations. At 2 GiB they are the two fastest configurations for `shufflecopy`. C3-LZ4 is the only configuration in the study whose gain is resolved within the noise: 1.10 (95 % CI 1.07–1.14), faster than C0 in all five repetitions. C3-Snappy reaches 1.09 (0.95–1.25). On `textstats` both stay neutral, at 1.01–1.02.
- **zstd.** C3-zstd is slower than either level alone. On `textstats` it reaches 0.96 at 512 MiB, 0.95 at 1 GiB and 0.91 at 2 GiB (95 % CI 0.84–0.98, slower than C0 in all five repetitions), while at 2 GiB storage zstd alone reaches 0.98 and shuffle zstd alone 0.99. Its executor CPU is 30 % above C0 at 2 GiB, against 17 % for C1-zstd and 5 % for C2-zstd. Compressing the same data at two stages with a dense codec spends more CPU than the second stage saves in bytes. On `shufflecopy` the same CPU cost (+81 %) was offset by the bytes saved, and C3-zstd stayed neutral (0.98).

So combining can degrade performance, but only with a codec whose CPU cost is already near the break-even point. With fast codecs, combining was never measurably worse than the better single level.

## 11. Dataset size: compression pays only once the data exceeds memory

![Speed-up vs size](../results/figures/fig13_speedup_vs_size.png)

Figure 13 shows how the speed-up evolves with size. Up to 1 GiB, the two jobs that move data behave alike; at 2 GiB they part ways.

- **Up to 1 GiB**, no configuration is measurably faster than C0. The data of each executor fits in its memory and in the page cache, the disks and the link between workers are never saturated, and every codec only adds CPU. The best a fast codec achieves is break-even; zstd and gzip are slower.
- **At 2 GiB**, the input of each executor (1 GiB) is twice its heap, and `shufflecopy` turns positive. All six fast-codec configurations make it faster on average, by 4–10 %, and each is faster than C0 in at least two, mostly four or five, of five repetitions. Only C3-LZ4 is resolved on its own; the others have 95 % intervals that reach below 1. The consistent direction across six configurations is the stronger evidence, with the caveat that they share the same C0 runs.
- **`textstats` does not turn positive at 2 GiB**, although it spills 1.9 GB and moves 7.4 bytes through the disks per input byte. Its fast-codec configurations stay at 0.95–1.02. Its executors are busy computing 73 % of their run time against 41 % for `shufflecopy`, so the CPU a codec adds weighs as much as the I/O it removes. This is the profile difference the workloads were designed to expose, now visible at the one size where I/O starts to matter. Section 13 breaks it down.
- **gzip's penalty grows with size** at every size. Its CPU cost is proportional to the bytes written, while the I/O it saves is not yet the bottleneck.

The trend implies that, for an I/O-bound job, the break-even point lies near the size at which its data exceeds executor memory. Larger datasets, which the 20 GB quota did not allow, would be needed to tell whether the gains keep growing and whether the balanced job eventually follows.

## 12. Where the compression overhead comes from

Sections 8–10 report the CPU that each configuration adds inside the Spark executors. That is only one side of the account. This section covers all the CPU the workers spend, using [overhead_analysis.py](../experiments/overhead_analysis.py) on the aggregated runs (output in [results/summary/overhead.md](../results/summary/overhead.md)). Two quantities are derived for each run. The *CPU outside the executors* is the busy CPU time of both worker VMs minus the executor CPU of the Spark tasks. The *off-CPU task time* is the executor run time minus the executor CPU time: the time tasks were running but not computing.

### 12.1 Inside the executors: the codec cost model

The codec benchmark (Section 6) predicts the codec work of each run. For storage compression, the prediction is the uncompressed bytes read from HDFS times the decompression cost per byte, plus the uncompressed bytes written times the compression cost per byte. For shuffle compression, it is the uncompressed shuffle and spill bytes times the cost of compressing and decompressing them once.

| Executor CPU added vs C0 | `shufflecopy` 2 GiB, predicted / measured [s] | `textstats` 2 GiB, predicted / measured [s] | Measured / predicted, all sizes: median (range) |
| --- | --- | --- | --- |
| C1-snappy | 7.9 / 6.5 | 10.6 / 13.5 | 0.90 (0.71–1.28) |
| C1-lz4 | 6.2 / 3.6 | 7.8 / 4.7 | 0.60 (0.28–1.72) |
| C1-gzip | 83.8 / 88.9 | 93.1 / 97.3 | 1.02 (0.92–1.07) |
| C1-zstd | 12.5 / 23.0 | 15.5 / 26.2 | 1.68 (0.95–2.23) |
| C2-snappy | 8.7 / 2.8 | 15.6 / 13.0 | 0.79 (0.32–1.13) |
| C2-lz4 | 6.9 / 0.8 | 12.4 / 9.3 | 0.66 (0.11–1.61) |
| C2-zstd | 9.5 / 5.6 | 17.1 / 7.7 | 0.72 (0.45–1.64) |
| C3-snappy | 16.5 / 10.1 | 26.2 / 12.1 | 0.68 (0.46–0.96) |
| C3-lz4 | 13.1 / 6.6 | 20.2 / 12.8 | 0.60 (0.36–0.86) |
| C3-zstd | 22.0 / 30.1 | 32.6 / 46.9 | 1.29 (1.19–1.44) |

Three patterns stand out.

- **gzip matches the model at every size** (0.92–1.07). Its cost is almost entirely the compression of the output, which is pure codec work.
- **Fast codecs and shuffle codecs cost less than predicted**, typically 60–90 % of it. Two effects may contribute, and the measurements cannot separate them. Spark runs Snappy and LZ4 through Java bindings, whose speed differs from the native benchmark. And a task that writes fewer bytes also spends less of its own CPU on writing them (system calls, checksums, buffer copies). The predicted cost of a fast codec is only a few seconds per run, so the ratio is noisy at small sizes.
- **Storage zstd costs more than predicted**, 1.7 times at the median and up to 2.2 times, and C3-zstd inherits the excess. Shuffle zstd, which Spark runs through its own zstd binding, stays below its prediction (0.72). The excess is therefore specific to Hadoop's `ZStandardCodec` path, not to the zstd algorithm. This is consistent with the buffer hypothesis of Section 8.2 but does not prove it.

### 12.2 Outside the executors: compression also removes CPU

The executors are not the main CPU consumer on the workers. Without compression at 2 GiB, `shufflecopy` used 37 s of executor CPU and 125 s of CPU outside the executors, 3.4 times as much. That CPU goes to the DataNodes, the kernel's disk and network paths, WireGuard encryption of every byte exchanged between workers, the driver, and the background activity of the JVMs and the VMs. Part of it is a background that grows with the length of the run. The rest follows the bytes moved: across the 11 configurations of a job and size, the CPU outside the executors rises by 2.9–6.1 s per GB of disk and network traffic (linear fit for `shufflecopy` and `textstats` at each size, R² 0.74–0.96). gzip shows that bytes, not run time, drive it. C1-gzip ran 51 % longer than C0 on `shufflecopy`, yet used 24 s less CPU outside the executors.

Every byte a codec removes therefore saves CPU elsewhere on the worker, and the net cost of compression is smaller than its executor cost:

| Worker CPU vs C0, 2 GiB [s]: executors / outside / total | `shufflecopy` | `textstats` | `fingerprint` |
| --- | --- | --- | --- |
| C1-snappy | +6 / −20 / −14 | +13 / −15 / −1 | +6 / +2 / +9 |
| C1-lz4 | +4 / −21 / −18 | +5 / −19 / −14 | +7 / +6 / +13 |
| C1-gzip | +89 / −24 / +65 | +97 / −24 / +73 | +5 / −2 / +3 |
| C1-zstd | +23 / −31 / −8 | +26 / −29 / −3 | +14 / +5 / +19 |
| C2-snappy | +3 / −12 / −9 | +13 / −1 / +12 | −1 / −2 / −2 |
| C2-lz4 | +1 / −16 / −16 | +9 / −4 / +5 | −0 / −1 / −1 |
| C2-zstd | +6 / −14 / −9 | +8 / −12 / −5 | −1 / −5 / −5 |
| C3-snappy | +10 / −33 / −23 | +12 / −30 / −18 | +2 / +1 / +3 |
| C3-lz4 | +7 / −29 / −23 | +13 / −27 / −14 | +4 / +5 / +9 |
| C3-zstd | +30 / −40 / −10 | +47 / −30 / +17 | +16 / +8 / +24 |

- **On the two data-moving jobs, fast codecs reduce the total CPU of the workers.** C3-LZ4 and C3-Snappy save 23 s on `shufflecopy` (14 % of its 162 s) and 14–18 s on `textstats`. zstd roughly breaks even (−3 to −10 s), except C3-zstd on `textstats` (+17 s). Only gzip clearly adds CPU, 65–73 s, because its compression costs several times what its bytes save.
- **Shuffle compression on `textstats` is the exception among fast codecs** (+5 to +12 s). Much of its codec work goes into the 1.9 GB spill, which stays on the executor's local disk, so compressing it saves little CPU elsewhere.
- **`fingerprint` moves almost no data**, so nothing is saved outside the executors, and every storage codec adds 3–24 s in total.

For a data-moving job, the overhead of a fast codec is therefore not a net CPU cost but a shift: a few seconds more in the executors and 12–33 s less in the DataNodes and the kernel. That shift does not by itself make a job faster. On these two jobs the workers were busy only 54–59 % of the time, so the CPU saved outside the executors was mostly spare capacity. What makes a job faster is the waiting removed from its tasks (Section 13).

### 12.3 Memory and garbage collection

Compression had no measurable memory cost. At 2 GiB, the peak memory used on the busiest worker varied across the 11 configurations by at most 0.04 GiB for `shufflecopy` (1.39–1.43 GiB) and `textstats` (1.69–1.73 GiB), and by 0.15 GiB for `fingerprint` (1.53–1.68 GiB). JVM garbage-collection time stayed within 1.6–2.2 s, 3.4–4.2 s and 11.1–11.8 s per run respectively. C0 lies within each of these ranges. The codecs work on small blocks (32 KiB for Spark's shuffle codecs), which are negligible against a 512 MiB heap.

## 13. Why the workloads respond differently

### 13.1 Run time is CPU added against waiting removed

Each executor has one core, so a task is at any moment either computing or waiting, and the two executors run in parallel. A configuration can therefore change wall time only by changing the executor CPU of the tasks or their off-CPU time, and the change in wall time should be about half the sum of the two. The measurements follow this closely. Over all 120 combinations of application, size and configuration, half the change in executor CPU plus off-CPU time predicts the change in wall time against C0 with R² = 0.987 and a median error of 0.4 s. The effect of any configuration thus reduces to two numbers: the CPU it adds to the tasks and the waiting it removes from them.

| Change vs C0, 2 GiB [s]: executor CPU / off-CPU / predicted wall / measured wall | `shufflecopy` | `textstats` | `fingerprint` |
| --- | --- | --- | --- |
| C1-snappy | +6.5 / −13.9 / −3.7 / −3.4 | +13.5 / −13.1 / +0.2 / +1.2 | +6.4 / −1.3 / +2.5 / +4.1 |
| C1-lz4 | +3.6 / −11.5 / −4.0 / −4.0 | +4.7 / −11.4 / −3.4 / −3.0 | +6.9 / −0.8 / +3.0 / +4.3 |
| C1-gzip | +88.9 / −22.0 / +33.5 / +34.2 | +97.3 / −23.0 / +37.1 / +37.6 | +4.8 / −1.6 / +1.6 / +3.7 |
| C1-zstd | +23.0 / −21.9 / +0.5 / −0.1 | +26.2 / −20.6 / +2.8 / +2.5 | +13.9 / −1.1 / +6.4 / +7.3 |
| C2-snappy | +2.8 / −7.2 / −2.2 / −2.9 | +13.0 / −0.9 / +6.0 / +7.2 | −0.6 / −0.5 / −0.5 / −0.5 |
| C2-lz4 | +0.8 / −8.1 / −3.7 / −4.8 | +9.3 / −2.9 / +3.2 / +4.0 | −0.4 / −0.4 / −0.4 / −1.0 |
| C2-zstd | +5.6 / −5.4 / +0.1 / −0.5 | +7.7 / −3.9 / +1.9 / +2.0 | −0.7 / +1.2 / +0.3 / −1.0 |
| C3-snappy | +10.1 / −18.9 / −4.4 / −5.5 | +12.1 / −17.3 / −2.6 / −2.9 | +2.4 / −1.2 / +0.6 / +1.9 |
| C3-lz4 | +6.6 / −18.0 / −5.7 / −6.3 | +12.8 / −16.1 / −1.6 / −1.9 | +3.7 / −0.7 / +1.5 / +3.9 |
| C3-zstd | +30.1 / −25.3 / +2.4 / +1.6 | +46.9 / −23.0 / +12.0 / +12.9 | +15.7 / −0.6 / +7.6 / +7.8 |

gzip on `shufflecopy` illustrates the balance. It adds 88.9 s of task CPU and removes 22.0 s of waiting, so the run should take (88.9 − 22.0) / 2 ≈ 33.5 s longer; it took 34.2 s longer. C3-LZ4 adds 6.6 s and removes 18.0 s, and the run was 6.3 s shorter. Every codec removes waiting; whether a job gets faster depends on whether the waiting it removes exceeds the CPU it adds.

### 13.2 How much waiting each workload has to remove

![Execution time by workload](../results/figures/fig09_time_vs_workload.png)

Figure 9 summarises the outcome per workload at 2 GiB: the baseline times on the left and the speed-up of every configuration on the right. The three workloads differ first in how much of their task time is waiting. Without compression, off-CPU time is 58–73 % of the task time of `shufflecopy`, 27–47 % for `textstats` and 9–24 % for `fingerprint`, falling with size in each case.

- **`fingerprint` has almost nothing to remove.** Its tasks wait 16.6 s in total at 2 GiB, and no codec removes more than 1.6 s of it. Any CPU a codec adds goes straight into the run time: C1-zstd adds 13.9 s of task CPU and 7.3 s of wall time. At 2 GiB, the storage codecs make it 4–7 s slower on average, within its run-to-run noise (standard deviation 11 s).
- **Storage compression removes the same waiting from `shufflecopy` and `textstats`.** Both jobs read and write about the same bytes, so C1-LZ4 removes 11.5 and 11.4 s of waiting and adds 3.6 and 4.7 s of CPU. Both runs get 3–4 s shorter. The difference is relative: 4 s is 6 % of a 67 s run, while 3 s is 2 % of a 132 s run, and the run-to-run standard deviation of `textstats` at 2 GiB is 14.5 s, so a 3 s gain cannot be resolved. `textstats` takes twice as long because it computes, not because it moves more data.
- **Shuffle compression is where the two jobs really differ.** On `shufflecopy`, C2-LZ4 adds 0.8 s of task CPU and removes 8.1 s of waiting, and the run is 4.8 s shorter. On `textstats`, it adds 9.3 s and removes 2.9 s, and the run is 4.0 s longer. Part of the difference is the spill. The shuffle codec also compresses and decompresses the 1.9 GB that `textstats` spills, which nearly doubles its predicted codec work (12.4 s against 6.9 s). The spill stays on the local disk, so compressing it removes neither replication nor network traffic. The rest is unexplained by our counters. A plausible reason is that the sort-merge join of `textstats` computes while its shuffle data arrives, so there is less shuffle waiting to remove, but we did not measure this.

### 13.3 Why the gain appears only at 2 GiB

| App, size | C0 off-CPU [s] (share of task time) | C3-LZ4: off-CPU change [s] | C3-LZ4: executor CPU change [s] | C3-LZ4: wall time change [s] |
| --- | --- | --- | --- | --- |
| `shufflecopy` 256 MiB | 23.2 (73 %) | −1.7 | +1.4 | −0.8 |
| `shufflecopy` 512 MiB | 24.0 (65 %) | −2.2 | +2.0 | +0.1 |
| `shufflecopy` 1 GiB | 30.4 (61 %) | −4.7 | +5.0 | −0.1 |
| `shufflecopy` 2 GiB | 52.1 (58 %) | −18.0 | +6.6 | −6.3 |
| `textstats` 256 MiB | 25.6 (47 %) | −0.6 | +0.7 | +0.2 |
| `textstats` 512 MiB | 28.5 (39 %) | −2.3 | +1.4 | −0.6 |
| `textstats` 1 GiB | 37.2 (32 %) | −4.8 | +4.3 | −0.6 |
| `textstats` 2 GiB | 59.5 (27 %) | −16.1 | +12.8 | −1.9 |

The CPU a codec adds grows with the bytes it processes, but the waiting it removes does not. For `shufflecopy` with C3-LZ4, the codec CPU grows from 1.4 s to 6.6 s across the four sizes, roughly in proportion to the data. The waiting removed stays below 5 s up to 1 GiB and then jumps to 18.0 s at 2 GiB, almost four times its value at 1 GiB for twice the data. Up to 1 GiB the two terms cancel, and at 2 GiB the waiting removed is nearly three times the CPU added.

The waiting of the uncompressed job jumps in the same way, from 30 s at 1 GiB to 52 s at 2 GiB. The new waiting at 2 GiB is the waiting that compression removes. It appears when the data no longer fits in memory. Each worker VM has 3 GB of RAM, of which up to 1.4 GiB was in use, and at 2 GiB each worker writes about 2 GB of HDFS output (its own blocks and the other worker's replicas) and 1.2 GB of shuffle files per run. We did not measure page-cache writeback directly, so this attribution is an interpretation.

`textstats` shows the same jump in removed waiting (from 4.8 s to 16.1 s with C3-LZ4), but its codec CPU jumps too (from 4.3 s to 12.8 s), because the shuffle codec also compresses the 1.9 GB spill, which appears only at 2 GiB. It therefore stays near break-even.

In short, the three workloads differ less in how much I/O compression removes than in how much of that I/O their tasks were waiting for, and in how much extra codec work their data flow creates. `fingerprint` waits for almost nothing. `textstats` waits as much as `shufflecopy` in absolute terms, but its run is twice as long and its spill doubles the shuffle codec's work. `shufflecopy` waits most and has no spill, so it is the only job that gains, and only once its waiting grows beyond memory.

## 14. Answers to the questions of the brief

1. **Which codec offers the best trade-off between compression ratio and CPU cost?** Zstandard. At level 3 it reaches gzip-6's ratio (2.93 against 2.89) with one eighth of the compression CPU and 2.6 times the decompression speed. At level 1 it keeps 80 % of LZ4's speed and removes 62 % of the bytes instead of 45 %. On this cluster, however, the job that ran fastest used LZ4 or Snappy, because CPU was scarcer than bytes. gzip-6 is the worst trade-off: its compression CPU was the largest added cost in the whole study.
2. **Does compression systematically improve I/O-bound applications?** No. The I/O-bound `shufflecopy` was never faster up to 1 GiB, and gzip made it take 6–48 % longer at every size. At 2 GiB, every fast-codec configuration made it faster on average, by 4–10 %, and LZ4 at both levels was faster in all five repetitions (1.10, 95 % CI 1.07–1.14). Compression helps an I/O-bound job only when its I/O is actually the bottleneck. Here, the disks and the link between workers were fast relative to two executor cores. Section 13 shows the mechanism: a job's time changes by half the CPU a codec adds to its tasks minus the waiting it removes, and only at 2 GiB did `shufflecopy` have enough waiting to remove.
3. **What is its effect on CPU-bound applications?** None that we could measure. `fingerprint` stayed within 0.94–1.03 of C0 with every configuration at every size, because decompressing its input adds only a few seconds to 180 s of hashing. Storage compression still saved 28–61 % of its disk reads and of its HDFS space.
4. **How does the impact evolve with dataset size?** The costs grow linearly with size; the benefits appear only once the data exceeds memory. Below 1 GiB, every codec was neutral or harmful. At 2 GiB, where each executor holds twice its heap, the fast codecs made the I/O-bound job 4–10 % faster, while the balanced job stayed neutral despite spilling and gzip's penalty kept growing to 34 s per run.
5. **Is the benefit greater for storage or for network?** For storage, on both counts. Storage codecs removed 26–61 % of disk traffic and 28–44 % of network traffic, because HDFS replication carries more bytes between workers than the shuffle does. Shuffle codecs removed 9–33 % of disk traffic and 14–23 % of network traffic. Neither translated into much time, because neither resource was saturated.
6. **Can combining both levels degrade performance?** Yes, with a dense codec. C3-zstd was slower on `textstats` than storage zstd or shuffle zstd alone at every size from 512 MiB. At 2 GiB it reached 0.91 against 0.98–0.99 and was slower than C0 in all five repetitions, because it adds CPU at two stages. With Snappy or LZ4, combining was never measurably worse than the better single level.
7. **In which cases is it better to disable compression?** In four cases. Disable it for CPU-bound jobs, which gain nothing in time; keep storage compression only if the space matters. Disable it for data that fits in executor memory, where no codec was faster. Do not use gzip for data that is written often; keep it at most for cold archives that are written once and rarely read. And do not use a dense codec at both levels.

## 15. Threats to validity

The limitations are ordered by how much they could change the conclusions.

- **Small, virtualised cluster.** Both workers are KVM guests on one laptop with 2 vCPUs each, and their "network" is a virtual bridge. On a cluster with real disks and a real network, I/O is slower relative to CPU and compression would pay at smaller sizes. The direction of the conclusions should carry over, but the break-even size will not.
- **Narrow size range.** The 20 GB HDFS quota capped the datasets at 2 GiB. The turning point appears only at the largest size, so we cannot say how far the gains grow.
- **Few repetitions, noisy host.** The host also runs the monitoring and, at times, other work. The executor CPU of a deterministic job varies by up to 25 % between repetitions (144–181 s for `textstats` C0 at 2 GiB), which points to changes in the laptop's CPU clock rather than in the work. The host also drifted: repetitions 4 and 5 at 2 GiB ran at night, and runs were on average 11–13 % faster than in repetitions 1–3. Because each repetition contains every configuration, the paired comparison removes this drift, and paired and unpaired speed-ups agree within 0.004. Even so, with five repetitions the 95 % interval of a single configuration spans ±4–16 %, so most fast-codec effects are reported as "within the noise" and only C3-LZ4 on `shufflecopy` is resolved on its own.
- **Disturbed runs.** In the first three repetitions, three runs at 2 GiB showed I/O wait more than three times their group median and above 10 s. In the worst, `textstats` C0, I/O wait was 164 s against 4–6 s in its repetitions, an external disturbance on the host disk. These runs were repeated, and the originals are kept in `results/superseded/`. The repeats ran later, on a quieter host, and were faster than their original repetitions; `textstats` C0 took 122.7 s against 142.5 s and 151.5 s. Replacing single runs under different conditions can bias a configuration, which is one reason the two extra repetitions at 2 GiB cover all configurations at once. In repetition 4, three consecutive runs (`shufflecopy` C1-gzip and C1-LZ4, `textstats` C1-LZ4) again showed 23–43 s of I/O wait. They were kept rather than repeated, to avoid the same bias, and their durations lie within their configurations' range. Excluding them changes no conclusion; C1-LZ4 on `shufflecopy` then moves from 1.06 (0.96–1.17) to 1.09 (1.01–1.18). During the 512 MiB campaign, leftover calibration output filled the HDFS quota, and seven `shufflecopy` runs and one `prepare` job had failed (retried) tasks. The size was re-prepared from a fresh upload and those seven runs were repeated; the originals are kept with the others. The retries had slowed the uncompressed runs, and with them the fast storage codecs looked 3–5 % faster than C0. After the repeat, that difference vanished (0.98–1.00).
- **CPU attribution.** The CPU outside the executors (Section 12.2) is the difference between the node counters and the Spark executor counters, not a per-process measurement. It includes a background (JVM threads, the driver, monitoring) that grows with run time, so only its variation across configurations is interpreted, and the split between DataNode, kernel and WireGuard is not known.
- **Network accounting.** Network bytes are counted on the Tailscale interface and include HDFS replication, not only shuffle traffic. For `fingerprint`, which moves less than 1 MB, a single non-local task can raise the count 50-fold, so its network percentages are not meaningful and are not discussed.
- **Generic CPU model.** The VMs expose a generic QEMU CPU, which may hide instruction-set extensions that some codecs use. The single-threaded codec benchmark ran on the same virtual CPU, so in-cluster and benchmark figures are comparable, but absolute speeds would be higher on bare metal.
- **Driver placement.** The Spark driver runs on worker-1, outside the resource slice. It is idle during the tasks, but it shares the VM's two vCPUs.
- **Codec levels fixed.** Each codec ran at one level in the cluster (zstd-3 for storage, zstd-1 for shuffle, gzip-6). The codec benchmark covers the other levels.

## 16. Conclusions

Nothing in these measurements makes sense except in the light of what limits the job. Compression always removes bytes, and on this text it removed 45–66 % of them. It saves time only when moving those bytes costs more than compressing them. On a cluster with two executor cores and fast virtual disks, that happened only once a dataset was larger than executor memory, and only for the job that spent most of its time moving data. The balanced job, which spilled more than any other, still gained nothing, because its executors were mostly computing.

Three practical rules follow. Use a fast codec (LZ4 or Snappy) for shuffle and for data that is read and rewritten often: it never cost measurable time, it reduced the total CPU of the workers on jobs that move data, and it made the I/O-bound job up to 10 % faster at the largest size. Use Zstandard for storage when space matters, because it matches gzip's ratio at a fraction of the CPU. Avoid gzip on any path that writes data, because its CPU cost grew with every gigabyte and made the I/O-bound job take up to 48 % longer.

The study's main limit is scale. With larger datasets or a cluster whose network and disks are real, the gains of the fast codecs should appear earlier and grow larger. Testing that would require more HDFS space than the 20 GB quota allowed.

## Appendix A. Full result tables

Generated by `experiments/report_tables.py` from the aggregated results; also in [results/summary/tables.md](../results/summary/tables.md). Values are mean ± standard deviation over the repetitions (five for `shufflecopy` and `textstats` at 2 GiB, three otherwise). "vs C0" columns are relative to C0 of the same application and size. Network bytes for `fingerprint` are dominated by task placement and are not meaningful (Section 15).

### Paired speed-up vs C0 at 2 GiB (geometric mean, 95 % CI, repetitions faster than C0)

| Config | shufflecopy | textstats | fingerprint |
| --- | --- | --- | --- |
| C1-snappy | 1.055 [1.00, 1.12] 4/5 | 0.991 [0.91, 1.08] 4/5 | 0.963 [0.73, 1.27] 1/3 |
| C1-lz4 | 1.061 [0.96, 1.17] 4/5 | 1.020 [0.90, 1.16] 3/5 | 0.964 [0.60, 1.55] 2/3 |
| C1-gzip | 0.660 [0.58, 0.75] 0/5 | 0.777 [0.72, 0.84] 0/5 | 0.969 [0.92, 1.02] 0/3 |
| C1-zstd | 1.001 [0.87, 1.15] 1/5 | 0.979 [0.85, 1.13] 1/5 | 0.939 [0.65, 1.36] 1/3 |
| C2-snappy | 1.043 [0.91, 1.19] 2/5 | 0.947 [0.87, 1.03] 1/5 | 1.003 [0.95, 1.06] 1/3 |
| C2-lz4 | 1.076 [0.93, 1.25] 4/5 | 0.968 [0.87, 1.08] 1/5 | 1.007 [0.95, 1.06] 1/3 |
| C2-zstd | 1.007 [0.89, 1.14] 2/5 | 0.982 [0.85, 1.14] 2/5 | 1.010 [0.90, 1.14] 2/3 |
| C3-snappy | 1.087 [0.95, 1.25] 4/5 | 1.019 [0.89, 1.17] 3/5 | 0.984 [0.88, 1.10] 1/3 |
| C3-lz4 | 1.105 [1.07, 1.14] 5/5 | 1.012 [0.92, 1.11] 4/5 | 0.965 [0.80, 1.16] 1/3 |
| C3-zstd | 0.976 [0.85, 1.12] 1/5 | 0.911 [0.84, 0.98] 0/5 | 0.935 [0.65, 1.34] 1/3 |

### Execution time [s], mean ± sd

**shufflecopy**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 37.5 ± 3.2 | 38.7 ± 0.4 | 45.3 ± 0.7 | 66.8 ± 6.8 |
| C1-snappy | 35.5 ± 0.5 | 39.1 ± 0.4 | 46.9 ± 2.1 | 63.3 ± 6.9 |
| C1-lz4 | 35.1 ± 0.7 | 38.8 ± 0.1 | 47.0 ± 2.2 | 62.8 ± 5.0 |
| C1-gzip | 39.9 ± 0.8 | 46.9 ± 0.6 | 63.6 ± 2.8 | 101.0 ± 8.1 |
| C1-zstd | 37.3 ± 2.2 | 39.4 ± 0.3 | 50.9 ± 3.0 | 66.7 ± 6.3 |
| C2-snappy | 36.5 ± 0.0 | 39.4 ± 0.6 | 49.0 ± 2.4 | 63.9 ± 3.9 |
| C2-lz4 | 37.5 ± 1.6 | 39.3 ± 0.3 | 48.0 ± 2.4 | 62.0 ± 4.8 |
| C2-zstd | 38.1 ± 2.1 | 39.8 ± 0.5 | 47.3 ± 0.4 | 66.2 ± 5.5 |
| C3-snappy | 35.7 ± 0.5 | 39.8 ± 0.1 | 47.9 ± 3.2 | 61.3 ± 4.5 |
| C3-lz4 | 36.7 ± 2.1 | 38.7 ± 0.4 | 45.3 ± 0.4 | 60.4 ± 6.0 |
| C3-zstd | 35.7 ± 0.5 | 40.1 ± 0.1 | 48.2 ± 0.4 | 68.3 ± 5.9 |

**textstats**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 48.8 ± 1.3 | 58.3 ± 0.6 | 80.6 ± 3.0 | 131.6 ± 14.5 |
| C1-snappy | 48.6 ± 0.7 | 58.7 ± 0.9 | 80.5 ± 4.8 | 132.7 ± 13.1 |
| C1-lz4 | 48.2 ± 0.9 | 58.3 ± 0.8 | 83.1 ± 5.0 | 128.6 ± 8.9 |
| C1-gzip | 53.1 ± 0.9 | 67.7 ± 1.3 | 101.8 ± 4.5 | 169.2 ± 16.4 |
| C1-zstd | 49.5 ± 1.9 | 59.6 ± 0.3 | 84.5 ± 5.0 | 134.0 ± 9.7 |
| C2-snappy | 49.1 ± 1.1 | 58.9 ± 0.2 | 83.4 ± 2.8 | 138.7 ± 13.2 |
| C2-lz4 | 50.8 ± 4.7 | 58.6 ± 0.7 | 83.0 ± 6.5 | 135.6 ± 11.0 |
| C2-zstd | 50.6 ± 0.9 | 59.4 ± 0.8 | 85.6 ± 4.7 | 133.5 ± 8.4 |
| C3-snappy | 49.5 ± 2.0 | 58.9 ± 0.7 | 80.7 ± 1.2 | 128.6 ± 8.0 |
| C3-lz4 | 49.0 ± 1.3 | 57.8 ± 1.1 | 79.9 ± 1.1 | 129.7 ± 9.6 |
| C3-zstd | 48.3 ± 0.3 | 60.5 ± 0.5 | 84.7 ± 1.8 | 144.4 ± 14.8 |

**fingerprint**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 28.9 ± 0.5 | 38.9 ± 1.2 | 63.2 ± 2.9 | 116.6 ± 11.3 |
| C1-snappy | 28.0 ± 0.4 | 38.4 ± 0.4 | 62.0 ± 4.6 | 120.6 ± 2.2 |
| C1-lz4 | 28.0 ± 0.5 | 38.7 ± 0.4 | 62.3 ± 2.1 | 120.8 ± 11.5 |
| C1-gzip | 28.7 ± 0.3 | 38.8 ± 0.3 | 64.4 ± 5.7 | 120.2 ± 11.4 |
| C1-zstd | 28.2 ± 0.1 | 39.1 ± 0.9 | 66.3 ± 5.0 | 123.9 ± 6.5 |
| C2-snappy | 27.9 ± 0.2 | 38.2 ± 0.3 | 62.3 ± 3.1 | 116.1 ± 10.3 |
| C2-lz4 | 28.4 ± 0.7 | 38.2 ± 0.4 | 63.7 ± 4.1 | 115.6 ± 9.6 |
| C2-zstd | 28.4 ± 0.7 | 38.5 ± 0.4 | 65.1 ± 5.1 | 115.5 ± 12.9 |
| C3-snappy | 28.2 ± 0.3 | 38.2 ± 0.3 | 61.2 ± 4.1 | 118.5 ± 11.7 |
| C3-lz4 | 28.6 ± 0.7 | 38.5 ± 0.3 | 65.2 ± 6.2 | 120.5 ± 3.1 |
| C3-zstd | 28.1 ± 0.7 | 39.3 ± 0.4 | 64.9 ± 3.2 | 124.3 ± 6.2 |

### Speed-up vs C0

**shufflecopy**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 1.00 ± 0.12 | 1.00 ± 0.01 | 1.00 ± 0.02 | 1.00 ± 0.14 |
| C1-snappy | 1.06 ± 0.09 | 0.99 ± 0.01 | 0.97 ± 0.05 | 1.05 ± 0.16 |
| C1-lz4 | 1.07 ± 0.09 | 1.00 ± 0.01 | 0.97 ± 0.05 | 1.06 ± 0.14 |
| C1-gzip | 0.94 ± 0.08 | 0.82 ± 0.01 | 0.71 ± 0.03 | 0.66 ± 0.09 |
| C1-zstd | 1.00 ± 0.10 | 0.98 ± 0.01 | 0.89 ± 0.05 | 1.00 ± 0.14 |
| C2-snappy | 1.03 ± 0.09 | 0.98 ± 0.02 | 0.93 ± 0.05 | 1.05 ± 0.12 |
| C2-lz4 | 1.00 ± 0.10 | 0.98 ± 0.01 | 0.94 ± 0.05 | 1.08 ± 0.14 |
| C2-zstd | 0.98 ± 0.10 | 0.97 ± 0.02 | 0.96 ± 0.02 | 1.01 ± 0.13 |
| C3-snappy | 1.05 ± 0.09 | 0.97 ± 0.01 | 0.95 ± 0.07 | 1.09 ± 0.14 |
| C3-lz4 | 1.02 ± 0.11 | 1.00 ± 0.01 | 1.00 ± 0.02 | 1.11 ± 0.16 |
| C3-zstd | 1.05 ± 0.09 | 0.96 ± 0.01 | 0.94 ± 0.02 | 0.98 ± 0.13 |

**textstats**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 1.00 ± 0.04 | 1.00 ± 0.01 | 1.00 ± 0.05 | 1.00 ± 0.16 |
| C1-snappy | 1.01 ± 0.03 | 0.99 ± 0.02 | 1.00 ± 0.07 | 0.99 ± 0.15 |
| C1-lz4 | 1.01 ± 0.03 | 1.00 ± 0.02 | 0.97 ± 0.07 | 1.02 ± 0.13 |
| C1-gzip | 0.92 ± 0.03 | 0.86 ± 0.02 | 0.79 ± 0.05 | 0.78 ± 0.11 |
| C1-zstd | 0.99 ± 0.05 | 0.98 ± 0.01 | 0.95 ± 0.07 | 0.98 ± 0.13 |
| C2-snappy | 0.99 ± 0.03 | 0.99 ± 0.01 | 0.97 ± 0.05 | 0.95 ± 0.14 |
| C2-lz4 | 0.96 ± 0.09 | 1.00 ± 0.02 | 0.97 ± 0.08 | 0.97 ± 0.13 |
| C2-zstd | 0.97 ± 0.03 | 0.98 ± 0.02 | 0.94 ± 0.06 | 0.99 ± 0.12 |
| C3-snappy | 0.99 ± 0.05 | 0.99 ± 0.02 | 1.00 ± 0.04 | 1.02 ± 0.13 |
| C3-lz4 | 1.00 ± 0.04 | 1.01 ± 0.02 | 1.01 ± 0.04 | 1.01 ± 0.13 |
| C3-zstd | 1.01 ± 0.03 | 0.96 ± 0.01 | 0.95 ± 0.04 | 0.91 ± 0.14 |

**fingerprint**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 1.00 ± 0.02 | 1.00 ± 0.04 | 1.00 ± 0.06 | 1.00 ± 0.14 |
| C1-snappy | 1.03 ± 0.02 | 1.01 ± 0.03 | 1.02 ± 0.09 | 0.97 ± 0.10 |
| C1-lz4 | 1.03 ± 0.02 | 1.00 ± 0.03 | 1.01 ± 0.06 | 0.96 ± 0.13 |
| C1-gzip | 1.01 ± 0.02 | 1.00 ± 0.03 | 0.98 ± 0.10 | 0.97 ± 0.13 |
| C1-zstd | 1.02 ± 0.02 | 0.99 ± 0.04 | 0.95 ± 0.08 | 0.94 ± 0.10 |
| C2-snappy | 1.03 ± 0.02 | 1.02 ± 0.03 | 1.01 ± 0.07 | 1.00 ± 0.13 |
| C2-lz4 | 1.02 ± 0.03 | 1.02 ± 0.03 | 0.99 ± 0.08 | 1.01 ± 0.13 |
| C2-zstd | 1.01 ± 0.03 | 1.01 ± 0.03 | 0.97 ± 0.09 | 1.01 ± 0.15 |
| C3-snappy | 1.03 ± 0.02 | 1.02 ± 0.03 | 1.03 ± 0.08 | 0.98 ± 0.14 |
| C3-lz4 | 1.01 ± 0.03 | 1.01 ± 0.03 | 0.97 ± 0.10 | 0.97 ± 0.10 |
| C3-zstd | 1.03 ± 0.03 | 0.99 ± 0.03 | 0.97 ± 0.07 | 0.94 ± 0.10 |

### Executor CPU vs C0 [%]

**shufflecopy**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | +11 | +14 | +24 | +17 |
| C1-lz4 | +8 | +7 | +20 | +10 |
| C1-gzip | +120 | +162 | +228 | +240 |
| C1-zstd | +30 | +38 | +73 | +62 |
| C2-snappy | +13 | +13 | +25 | +8 |
| C2-lz4 | +11 | +8 | +19 | +2 |
| C2-zstd | +14 | +15 | +22 | +15 |
| C3-snappy | +19 | +23 | +42 | +27 |
| C3-lz4 | +16 | +16 | +26 | +18 |
| C3-zstd | +37 | +52 | +78 | +81 |

**textstats**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | +3 | +4 | +6 | +9 |
| C1-lz4 | +1 | +1 | +8 | +3 |
| C1-gzip | +37 | +49 | +63 | +62 |
| C1-zstd | +6 | +13 | +17 | +17 |
| C2-snappy | +2 | +2 | +6 | +8 |
| C2-lz4 | +1 | +1 | +7 | +6 |
| C2-zstd | +2 | +3 | +10 | +5 |
| C3-snappy | +5 | +8 | +8 | +8 |
| C3-lz4 | +2 | +3 | +5 | +8 |
| C3-zstd | +13 | +17 | +22 | +30 |

**fingerprint**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | +1 | -0 | -0 | +4 |
| C1-lz4 | +1 | -1 | -1 | +4 |
| C1-gzip | +0 | +1 | +3 | +3 |
| C1-zstd | +2 | +0 | +3 | +8 |
| C2-snappy | +0 | -1 | -1 | -0 |
| C2-lz4 | -1 | -1 | -1 | -0 |
| C2-zstd | -0 | -0 | +2 | -0 |
| C3-snappy | +0 | -1 | -1 | +1 |
| C3-lz4 | -0 | -2 | +5 | +2 |
| C3-zstd | +3 | +0 | +3 | +9 |

### Worker disk bytes vs C0 [%]

**shufflecopy**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | -26 | -31 | -30 | -29 |
| C1-lz4 | -27 | -31 | -29 | -29 |
| C1-gzip | -40 | -43 | -41 | -41 |
| C1-zstd | -39 | -44 | -41 | -40 |
| C2-snappy | -11 | -15 | -19 | -25 |
| C2-lz4 | -9 | -16 | -18 | -25 |
| C2-zstd | -14 | -19 | -23 | -30 |
| C3-snappy | -38 | -43 | -48 | -52 |
| C3-lz4 | -36 | -44 | -47 | -51 |
| C3-zstd | -55 | -61 | -65 | -70 |

**textstats**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | -37 | -33 | -33 | -28 |
| C1-lz4 | -38 | -34 | -33 | -27 |
| C1-gzip | -52 | -43 | -50 | -34 |
| C1-zstd | -49 | -46 | -48 | -39 |
| C2-snappy | -26 | -13 | -15 | -26 |
| C2-lz4 | -24 | -14 | -15 | -26 |
| C2-zstd | -22 | -12 | -20 | -33 |
| C3-snappy | -48 | -43 | -47 | -53 |
| C3-lz4 | -50 | -40 | -47 | -53 |
| C3-zstd | -61 | -63 | -71 | -69 |

**fingerprint**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | +0 | +0 | +0 | +0 |
| C1-snappy | -28 | -33 | -37 | -42 |
| C1-lz4 | -27 | -32 | -37 | -42 |
| C1-gzip | -40 | -47 | -55 | -60 |
| C1-zstd | -39 | -47 | -55 | -61 |
| C2-snappy | -5 | -1 | +0 | -0 |
| C2-lz4 | -5 | -2 | +0 | -0 |
| C2-zstd | -5 | -2 | -0 | -0 |
| C3-snappy | -29 | -33 | -38 | -42 |
| C3-lz4 | -28 | -33 | -37 | -42 |
| C3-zstd | -39 | -47 | -54 | -61 |

### Network bytes received [GB]

**shufflecopy**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 0.42 | 0.85 | 1.68 | 3.36 |
| C1-snappy | 0.30 | 0.60 | 1.17 | 2.36 |
| C1-lz4 | 0.30 | 0.60 | 1.17 | 2.35 |
| C1-gzip | 0.24 | 0.48 | 0.96 | 1.91 |
| C1-zstd | 0.24 | 0.47 | 0.97 | 1.91 |
| C2-snappy | 0.35 | 0.71 | 1.41 | 2.81 |
| C2-lz4 | 0.35 | 0.70 | 1.41 | 2.77 |
| C2-zstd | 0.32 | 0.66 | 1.31 | 2.61 |
| C3-snappy | 0.23 | 0.46 | 0.90 | 1.78 |
| C3-lz4 | 0.23 | 0.47 | 0.93 | 1.82 |
| C3-zstd | 0.15 | 0.30 | 0.60 | 1.16 |

**textstats**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 0.42 | 0.86 | 1.72 | 3.44 |
| C1-snappy | 0.30 | 0.60 | 1.19 | 2.38 |
| C1-lz4 | 0.30 | 0.60 | 1.21 | 2.38 |
| C1-gzip | 0.25 | 0.49 | 0.98 | 1.94 |
| C1-zstd | 0.24 | 0.49 | 0.97 | 1.94 |
| C2-snappy | 0.36 | 0.71 | 1.44 | 2.89 |
| C2-lz4 | 0.36 | 0.74 | 1.45 | 2.88 |
| C2-zstd | 0.33 | 0.67 | 1.34 | 2.68 |
| C3-snappy | 0.23 | 0.47 | 0.93 | 1.82 |
| C3-lz4 | 0.23 | 0.47 | 0.93 | 1.82 |
| C3-zstd | 0.15 | 0.30 | 0.61 | 1.29 |

**fingerprint**

| Config | 256 MiB | 512 MiB | 1 GiB | 2 GiB |
| --- | --- | --- | --- | --- |
| C0 | 0.01 | 0.01 | 0.00 | 0.00 |
| C1-snappy | 0.00 | 0.00 | 0.00 | 0.00 |
| C1-lz4 | 0.00 | 0.00 | 0.00 | 0.00 |
| C1-gzip | 0.00 | 0.00 | 0.00 | 0.00 |
| C1-zstd | 0.00 | 0.00 | 0.00 | 0.00 |
| C2-snappy | 0.00 | 0.00 | 0.00 | 0.00 |
| C2-lz4 | 0.00 | 0.00 | 0.00 | 0.00 |
| C2-zstd | 0.00 | 0.00 | 0.00 | 0.00 |
| C3-snappy | 0.00 | 0.00 | 0.00 | 0.00 |
| C3-lz4 | 0.00 | 0.00 | 0.00 | 0.00 |
| C3-zstd | 0.00 | 0.00 | 0.00 | 0.00 |
