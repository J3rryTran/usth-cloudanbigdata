# Q&A preparation: Cloud and BigData project (Group 1)

Câu hỏi dự kiến cho buổi thuyết trình với [slides.tex](slides.tex). Số liệu lấy từ [report.md](../report.md).

- [Phần A: Tiếng Việt](#phần-a-tiếng-việt)
- [Part B: English](#part-b-english)

---

# Phần A: Tiếng Việt

## 1. Thiết kế thí nghiệm

**Q1. Hai VM chạy trên cùng một laptop thì có còn gọi là "phân tán" không?**
Đây là hạn chế lớn nhất và nhóm đã ghi ở slide cuối. Dữ liệu vẫn đi qua mạng thật: HDFS replication 2 gửi mỗi block sang worker kia, và shuffle fetch dữ liệu từ worker kia (khoảng 1 ms, 287 MB/s). Có thể kể thêm là nhóm đã thử thêm worker thứ 3 ở xa nhưng bỏ: kết nối đi qua relay Tailscale chỉ được khoảng 0.8–2 MB/s, làm các job ghi nhiều chậm đi 3–5 lần, và kết quả khi đó sẽ chỉ phản ánh relay chứ không phản ánh codec.

**Q2. Sao dataset lớn nhất chỉ 2 GiB?**
HDFS quota là 20 GB. Với replication 2, 5 biến thể storage của bộ 2 GiB cộng output đã chiếm khoảng 15 GB. Dù vậy 2 GiB bằng 2 lần tổng heap của executor (2 × 512 MiB), nên dải dữ liệu vẫn bao được cả hai chế độ: vừa memory và phải spill.

**Q3. Sao heap chỉ 512 MiB và mỗi executor 1 core?**
Mỗi VM chỉ có 3 GB RAM, và các service bị giới hạn 2 GB bằng cgroup. Heap nhỏ còn giúp dữ liệu vượt bộ nhớ ngay ở kích thước vừa với quota. Mỗi executor 1 core cũng làm mô hình "thời gian = CPU + chờ" rõ ràng hơn (xem Q14).

**Q4. Sao tắt Adaptive Query Execution?**
Khi bật AQE, Spark gộp partition dựa trên kích thước shuffle. Shuffle đã nén nhỏ hơn thì số partition sẽ khác, nên thời gian chạy sẽ lẫn cả hiệu ứng nén lẫn hiệu ứng số partition. Nhóm cố định 16 partition để tách riêng hiệu ứng nén.

**Q5. Sao xoá page cache trước mỗi run và xáo thứ tự các run?**
Xoá cache để run nào cũng đọc input từ đĩa (cold read). Thứ tự được xáo vì máy host bị "drift": các run ban đêm nhanh hơn 11–13 %. Mỗi repetition chứa đủ mọi cấu hình, nên nhóm so sánh **paired** với C0 của cùng repetition, và kết quả paired với unpaired lệch nhau chưa tới 0.004.

**Q6. Chỉ 3–5 repetition thì có đủ tin cậy không?**
Phải trả lời thật: với 5 rep, khoảng tin cậy 95 % của một cấu hình rộng ±4–16 %. Chỉ C3-LZ4 trên shufflecopy là tách được khỏi noise khi đứng riêng (1.10×, CI 1.07–1.14, thắng 5/5). Bằng chứng mạnh hơn là cả 6 cấu hình fast-codec đều cùng chiều. Lưu ý là 6 cấu hình này dùng chung các run C0.

**Q7. Run bị nhiễu thì xử lý thế nào?**
Ban đầu nhóm chạy lại từng run lẻ, nhưng các run chạy lại rơi vào lúc host yên hơn nên làm lệch kết quả. Sau đó nhóm đổi sang chạy thêm nguyên một repetition cho mọi cấu hình. Các run gốc vẫn giữ trong `results/superseded/`.

## 2. Lựa chọn codec

**Q8. Sao C2 (shuffle) không có gzip?**
`spark.io.compression.codec` chỉ hỗ trợ lz4, lzf, snappy và zstd, không có gzip.

**Q9. Sao storage dùng zstd-3 còn shuffle dùng zstd-1?**
Đây là mặc định của từng hệ: Hadoop mặc định level 3, Spark mặc định level 1. Lý do hợp lý là storage ghi một lần rồi đọc nhiều lần nên đáng nén chặt, còn shuffle là dữ liệu tạm nên cần nhanh. Benchmark cũng cho thấy zstd giải nén nhanh như nhau ở mọi level.

**Q10. Gzip/Snappy/LZ4/zstd trên HDFS đều không splittable, vậy có làm mất song song không?**
Đây là câu hỏi hay. Job `prepare` ghi mỗi biến thể thành đúng 16 part file, mỗi file do một task đọc. Vì vậy mọi biến thể đều được đọc với cùng mức song song 16.

**Q11. Spark mặc định đã bật nén shuffle bằng LZ4, vậy tắt đi làm baseline có thực tế không?**
C0 dùng để đo chi phí và lợi ích tuyệt đối của nén. Kết quả cũng xác nhận mặc định LZ4 của Spark là lựa chọn hợp lý.

**Q12. Sao dùng text mà không dùng Parquet?**
Parquet có sẵn encoding và nén theo cột, nên sẽ lẫn với codec đang đo. Text giúp cô lập hiệu ứng của riêng codec. Nếu bị hỏi thêm thì đây là hướng future work.

## 3. Kết quả và giải thích

**Q13. Sao dưới 1 GiB không cấu hình nào nhanh hơn?**
Ở kích thước đó dữ liệu vừa memory và page cache, đĩa và mạng giữa hai worker không bão hoà, nên có rất ít thời gian chờ để nén loại bỏ, trong khi CPU cho codec thì vẫn phải trả.

**Q14. Giải thích công thức Δwall ≈ (ΔCPU + Δoff-CPU)/2. Sao lại chia 2?**
Mỗi executor có 1 core, nên tại mỗi thời điểm một task hoặc đang tính, hoặc đang chờ. Hai executor chạy song song nên tổng thay đổi chia cho 2. Trên 120 tổ hợp, công thức này đạt R² = 0.987, sai số trung vị 0.4 s. Ví dụ với shufflecopy: (6.6 − 18.0)/2 ≈ −5.7 s, đo thực tế là −6.3 s.

**Q15. textstats có spill 1.9 GB, sao lại không được lợi?**
Có ba lý do:
- Executor của nó bận tính 73 % thời gian (shufflecopy chỉ 41 %).
- Codec shuffle phải nén thêm cả phần spill, gần gấp đôi lượng việc của codec.
- Spill nằm trên đĩa local, nên nén nó không giảm được replication hay lưu lượng mạng.

**Q16. "Tiết kiệm 29 s CPU ngoài executor" đo bằng cách nào?**
Lấy tổng CPU bận của hai VM (node_exporter) trừ đi executor CPU (Spark event log). Con số này là **suy luận**, không phải profile từng process, nên không tách được bao nhiêu là của DataNode, kernel hay WireGuard. Dấu hiệu nó đi theo số byte: gzip chạy lâu hơn 51 % nhưng lại dùng ít hơn 24 s CPU ngoài executor.

**Q17. Sao nén storage giảm mạng nhiều hơn nén shuffle (28–44 % so với 14–23 %)?**
Replication 2 gửi mọi block output sang worker kia, trong khi shuffle chỉ có khoảng một nửa được fetch từ xa. Chỉ nén storage mới làm nhỏ được lưu lượng replication.

**Q18. Kết quả benchmark codec có khớp với trong cluster không?**
Gzip-6 khớp gần như hoàn toàn: dự đoán 35.7 s/GB × 0.27 GB ≈ 9.6 s, đo được 9.8 s. Ratio trong HDFS lệch dưới 1 %. Riêng zstd tốn khoảng 2 lần dự đoán; giả thuyết là `ZStandardCodec` của Hadoop gọi libzstd qua buffer nhỏ, nhưng nhóm chưa kiểm chứng.

**Q19. Nén có tốn thêm RAM không?**
Không đo được khác biệt: peak memory chỉ chênh tối đa 0.04 GiB và thời gian GC gần như không đổi. Codec làm việc trên các block 32 KiB, rất nhỏ so với heap 512 MiB.

**Q20. Nhanh hơn 1.10× (khoảng 6 s) có đáng kể không? Ra cluster thật thì sao?**
Trên cluster này, mạng và đĩa nhanh so với chỉ 2 core. Nếu cluster có mạng chậm hơn, đĩa HDD hoặc nhiều core hơn, lợi ích dự kiến lớn hơn. Ngược lại, nếu mạng rất nhanh thì lợi ích giảm. Đây là ngoại suy, chưa đo, nên nên nói rõ như vậy.

## 4. Những chỗ trên slide dễ bị bắt bẻ

- **Slide Cluster Setup:** sơ đồ ghi worker nối nhau bằng "Host bridge", nhưng traffic thực ra được đếm trên `tailscale0` và mã hoá WireGuard (Tailscale kết nối trực tiếp chạy trên bridge). Cần nói được điều này, vì nó giải thích vì sao CPU ngoài executor lớn.
- **"LZ4 at both levels":** chuẩn bị nói rõ đây là C3-LZ4, tức nén cả storage lẫn shuffle.
- **"CPU share":** được tính bằng executor CPU time / executor run time ở 2 GiB, C0.
- **Bảng "Waiting saved":** waiting là off-CPU task time chứ không phải I/O wait. I/O wait của shufflecopy chỉ khoảng 5 s ở 2 GiB, phần còn lại là chờ HDFS write pipeline và shuffle fetch.
- **Giải thích "từ 2 GiB mới có lợi" bằng áp lực page cache/writeback** chỉ là diễn giải, chưa đo trực tiếp. Đừng khẳng định chắc chắn.

---

# Part B: English

## 1. Experimental design

**Q1. Both VMs run on one laptop. Is this really a distributed system?**
"That's our main limitation, and we list it on the last slide. The data still crosses a real network path, though. With HDFS replication 2, every block is sent to the other worker, and the shuffle fetches part of its data from the other worker over a link of about 1 ms and 287 MB/s. We also tried adding a third, remote worker, but its connection went through a Tailscale relay at only 0.8–2 MB/s. That made write-heavy jobs three to five times slower, so we'd have been measuring the relay instead of the codecs."

**Q2. Why is the largest dataset only 2 GiB?**
"We had a 20 GB HDFS quota. With replication 2, the five storage variants of the 2 GiB dataset plus the job output already take about 15 GB. 2 GiB is still twice the total executor heap of 2 × 512 MiB. So our range covers both cases: data that fits in memory and data that has to spill."

**Q3. Why only a 512 MiB heap and one core per executor?**
"Each VM has 3 GB of RAM, and a cgroup caps the services at 2 GB. A small heap also means the data goes past memory at sizes that still fit our quota. With one core per executor, a task is always either computing or waiting, and that makes the timing model much cleaner. I'll come back to that in the analysis."

**Q4. Why did you disable Adaptive Query Execution?**
"With AQE on, Spark coalesces partitions based on shuffle size. Compressed shuffle data is smaller, so the number of partitions would change, and the runtime would mix two effects: the codec and the different partitioning. We fixed 16 partitions so we measure only the compression effect."

**Q5. Why drop the page cache before each run and randomize the order?**
"We drop the cache so every run reads its input cold from disk. We randomize because the host drifted: runs at night were 11 to 13 percent faster. Each repetition contains every configuration, so we compare each configuration with the C0 run from the same repetition. Paired and unpaired speed-ups agreed to within 0.004."

**Q6. Are three to five repetitions enough?**
"Honestly, they're enough only for the larger effects. With five repetitions, the 95 percent interval for a single configuration is about ±4 to 16 percent. The only result that stands on its own is LZ4 at both levels on shufflecopy: 1.10×, with an interval of 1.07 to 1.14, and it was faster in all five repetitions. The stronger evidence is that all six fast-codec configurations point in the same direction, although they do share the same baseline runs."

**Q7. How did you handle disturbed runs?**
"At first we re-ran single disturbed runs. Then we noticed that the re-runs happened on a quieter host, so they biased those configurations. After that, we added whole repetitions of every configuration instead. The original runs are kept in a superseded folder."

## 2. Codec choices

**Q8. Why is there no gzip in the shuffle group C2?**
"Spark's shuffle codec setting supports only LZ4, LZF, Snappy and Zstandard. It doesn't support gzip."

**Q9. Why zstd level 3 for storage but level 1 for shuffle?**
"Those are the defaults: Hadoop uses level 3 and Spark uses level 1. It also makes sense. Storage is written once and read many times, so a better ratio pays off, while shuffle data is temporary and needs speed. Our benchmark also shows that zstd decompresses at about the same speed at every level."

**Q10. None of these compressed formats are splittable in HDFS. Doesn't that reduce parallelism?**
"Good point. To avoid that, the prepare job writes every variant as exactly 16 part files, and each file is read by one task. So every variant is read with the same 16-way parallelism."

**Q11. Spark already compresses shuffle with LZ4 by default. Is a baseline with no compression realistic?**
"C0 is there to measure the absolute cost and benefit of compression. Our results support Spark's default: LZ4 is the safest choice."

**Q12. Why plain text instead of Parquet?**
"Parquet has its own columnar encoding and compression, and that would mix with the codec we're measuring. Plain text isolates the codec. Parquet would be a good next step."

## 3. Results and interpretation

**Q13. Why was nothing faster below 1 GiB?**
"At those sizes the data fits in memory and in the page cache, and neither the disks nor the worker link is saturated. There's very little waiting for compression to remove, but you still pay the CPU cost of the codec."

**Q14. Can you explain Δwall ≈ (ΔCPU + Δoff-CPU) / 2? Why divide by two?**
"Each executor has one core, so at any moment a task is either computing or waiting. We have two executors running in parallel, so the total change is split over two. Across 120 combinations, this formula predicts the change in wall time with R² of 0.987 and a median error of 0.4 seconds. For shufflecopy, (6.6 − 18.0) / 2 gives about −5.7 seconds, and we measured −6.3."

**Q15. textstats spills 1.9 GB. Why didn't it benefit?**
"There are three reasons:
- Its executors are computing 73 percent of the time, compared with 41 percent for shufflecopy.
- The shuffle codec also has to compress the spill, which almost doubles the codec work.
- The spill stays on the local disk, so compressing it doesn't reduce replication or network traffic."

**Q16. How did you measure the 29 seconds of CPU saved outside the executors?**
"It's total busy CPU on both VMs from node_exporter, minus executor CPU from the Spark event logs. So it's derived, not a per-process profile, and we can't split it between the DataNode, the kernel and WireGuard. One sign that it follows bytes moved: gzip ran 51 percent longer, yet it used 24 seconds less CPU outside the executors."

**Q17. Why did storage compression save more network traffic than shuffle compression?**
"Replication 2 sends every output block to the other worker, while only about half of the shuffle is fetched remotely. Only storage compression shrinks the replication traffic. That gives 28 to 44 percent savings against 14 to 23 percent."

**Q18. Do the standalone codec benchmarks match what you saw in the cluster?**
"For gzip, almost exactly: the benchmark predicts 35.7 s/GB × 0.27 GB, about 9.6 seconds, and we measured 9.8. Compression ratios in HDFS were within 1 percent. zstd cost about twice the prediction. Our hypothesis is that Hadoop's zstd codec calls the native library through small buffers, but we didn't test that."

**Q19. Does compression cost extra memory?**
"Not measurably. Peak memory varied by at most 0.04 GiB, and garbage-collection time barely changed. The codecs work on blocks of 32 KiB, which is tiny compared with a 512 MiB heap."

**Q20. Is a 1.10× speed-up, about 6 seconds, meaningful? Would it hold on a real cluster?**
"On our cluster, the network and disks are fast compared with only two cores. On a cluster with a slower network, HDDs or more cores, we'd expect larger gains, and with a very fast network, smaller ones. That's an extrapolation we haven't measured."

## 4. Spots on the slides that may get challenged

- **Cluster Setup slide:** the diagram labels the link between workers "Host bridge", but traffic is counted on `tailscale0` and encrypted by WireGuard. Tailscale connects the workers directly over the bridge. Be ready to say this, because it explains why there is so much CPU outside the executors.
- **"LZ4 at both levels"** means C3-LZ4: compression for both storage and shuffle.
- **"CPU share"** is executor CPU time divided by executor run time, at 2 GiB with no compression.
- **"Waiting saved"** is off-CPU task time, not I/O wait. I/O wait for shufflecopy was only about 5 seconds at 2 GiB. The rest is waiting on the HDFS write pipeline and on shuffle fetches.
- **Page cache and writeback pressure at 2 GiB** is an interpretation, not a direct measurement, so phrase it as "a likely explanation".
