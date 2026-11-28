# Slide Draft v2 — Data Compression in Apache Spark on HDFS

The presentation follows the report: **Setup and Methodology → Results → Analysis → Conclusions**. The figures below apply to the experimental environment described in the report.

## 1. Title

**Data Compression in Apache Spark on HDFS**

- Experimental evaluation of storage and shuffle compression.
- Group members, course and presentation date.

## 2. Introduction and Objectives

- Compression reduces the amount of data stored and transferred, but consumes CPU for compression and decompression.
- Evaluate the trade-off between bytes saved, CPU usage and Spark job execution time.
- Compare codecs, workloads and data sizes to identify when compression helps.
- **Suggested visual:** HDFS input → Spark shuffle → HDFS output, with the two compression points highlighted.

# 1. Setup and Methodology

## 3. Technology Stack

| Component | Technology | Role in the project |
|---|---|---|
| Distributed storage | Apache Hadoop 3.5.0 / HDFS | Store datasets and outputs; replicate data across workers |
| Data processing | Apache Spark 4.2.1, standalone | Run DataFrame workloads and process shuffle data |
| Infrastructure | KVM, Docker | Provide worker VMs and run cluster services |
| Networking | Tailscale | Connect the cluster to the remote master |
| Monitoring | Prometheus, node_exporter, Spark event log | Collect system metrics and job execution data |
| Compression | Snappy, LZ4, gzip, Zstandard | Compare compression costs and effects on storage and shuffle |

- **Suggested visual:** layers showing infrastructure, HDFS and Spark, and monitoring; place codecs alongside storage and shuffle.

## 3a. Experimental Environment

- Two worker VMs on one laptop; each worker runs an HDFS DataNode and a Spark executor.
- Each executor has one core and a 512 MiB heap: two executor cores in total.
- The NameNode and Spark Master run on a remote server; experimental data and both HDFS replicas are kept on the workers.
- Spark event logs and Prometheus collect CPU, disk, network, shuffle and spill metrics.
- **Suggested visual:** a simple cluster diagram.

## 4. Dataset and Workloads

- Dataset: English Wikipedia in plain text, with subsets of 256 MiB, 512 MiB, 1 GiB and 2 GiB.
- **shufflecopy (I/O-bound):** repartition and write the data back.
- **textstats (balanced):** count words, join the results and write the output; spills at 2 GiB.
- **fingerprint (CPU-bound):** compute eight rounds of SHA-256 per paragraph.
- **Suggested visual:** a table of the three workloads, with CPU shares of 41%, 73% and 91% at 2 GiB.

## 5. Compression Configurations and Procedure

| Group | Storage | Shuffle / spill |
|---|---|---|
| C0 | No compression | No compression |
| C1 | Snappy, LZ4, gzip or zstd | No compression |
| C2 | No compression | Snappy, LZ4 or zstd |
| C3 | Snappy, LZ4 or zstd | Same codec as storage |

- 440 runs in total; each configuration was repeated at least three times, with five repetitions for selected 2 GiB cases.
- The page cache was cleared before each run and the run order was shuffled; results were compared with C0 for the same workload and size.
- Each codec was also benchmarked on one vCPU to measure compression ratio and CPU cost.

# 2. Results

## 6. Codec Benchmark

- LZ4 and Snappy reduced data size by about 45%, at compression speeds above 400 MB/s.
- zstd-3 and gzip-6 removed about two thirds of the data.
- gzip-6 required approximately eight times as much compression CPU as zstd-3 for a similar ratio.
- **Suggested visual:** compression ratio versus CPU cost; put the full codec table in the backup slides.

## 7. Bytes Saved

- For shufflecopy, storage compression reduced disk traffic by approximately 26–44% and network traffic by 28–44%, depending on the codec.
- At 2 GiB, LZ4 reduced shuffle data from 2.4 GB to 1.3 GB. Total network traffic fell by less because not all shuffle data crossed the network.
- Storage compression also reduced network traffic from HDFS replication.
- **Suggested visual:** disk and network bytes compared with C0.

## 8. Execution Time

- Up to 1 GiB, no configuration was measurably faster than C0.
- At 2 GiB, fast-codec configurations made shufflecopy 4–10% faster on average. LZ4 at both levels achieved 1.10× speed-up and was faster in all five repetitions.
- textstats stayed close to baseline with fast codecs; zstd at both levels achieved 0.91×. fingerprint stayed close to baseline.
- gzip slowed jobs that wrote data: shufflecopy achieved 0.66× speed-up at 2 GiB.
- **Suggested visual:** speed-up heatmap at 2 GiB; explain that 1.0× equals C0. The 4–10% figures are averages; among these fast-codec comparisons, only C3-LZ4 had a 95% interval entirely above 1.

# 3. Analysis

## 9. Compression Adds Executor CPU but Reduces Work Outside Executors

- Inside executors, codecs add CPU work; gzip is particularly expensive when compressing output.
- Outside executors, fewer bytes mean less work for DataNodes, the kernel and network paths.
- For shufflecopy at 2 GiB, LZ4 at both levels added about 7 seconds of executor CPU and saved about 29 seconds of CPU outside the executors.
- **Suggested visual:** CPU added inside executors versus CPU saved outside them.

## 10. Compression Benefits Depend on Workload and Waiting Time

- A job becomes faster when the reduction in waiting time outweighs the added codec CPU on its execution path.
- shufflecopy spends more time waiting for I/O and can benefit; fingerprint spends most of its time computing and has little waiting time to remove.
- textstats performs more computation and compresses spill on local disk, adding CPU while removing little waiting time.
- The gain for shufflecopy appeared clearly at 2 GiB, when the dataset exceeded total executor memory. The report interprets memory and page-cache pressure as a possible explanation; page-cache writeback was not measured directly.
- **Suggested visual:** added CPU and reduced waiting time for each workload.

# 4. Conclusions

## 11. Conclusions and Recommendations

- Compression saves bytes, but saves execution time only when reduced waiting outweighs the CPU cost.
- LZ4 and Snappy are practical starting choices for data-moving jobs; consider zstd when storage space is a priority.
- Avoid gzip on data-writing paths; consider the CPU cost before enabling zstd at both storage and shuffle levels.
- Do not expect substantial speed-up for CPU-bound workloads or small datasets in this environment.

## 12. Limitations and Future Work

- Both workers share one host with virtual networking and disk; the largest dataset was 2 GiB, and runs showed some variability.
- CPU outside executors was inferred from node counters rather than profiled by process.
- Repeat the experiment on multiple physical machines, larger datasets and more cores; measure page-cache writeback and profile CPU by process.
- **Close:** Questions and answers.

## Backup Slides

- Full codec benchmark table.
- Speed-up, number of runs faster than C0 and confidence intervals at 2 GiB.
- Cluster configuration, run counts and details of disturbed runs.
