### Executor CPU added: predicted from the codec benchmark vs measured, 2 GiB [s]

| Config | shufflecopy pred / meas | textstats pred / meas |
| --- | --- | --- |
| C1-snappy | 7.9 / +6.5 | 10.6 / +13.5 |
| C1-lz4 | 6.2 / +3.6 | 7.8 / +4.7 |
| C1-gzip | 83.8 / +88.9 | 93.1 / +97.3 |
| C1-zstd | 12.5 / +23.0 | 15.5 / +26.2 |
| C2-snappy | 8.7 / +2.8 | 15.6 / +13.0 |
| C2-lz4 | 6.9 / +0.8 | 12.4 / +9.3 |
| C2-zstd | 9.5 / +5.6 | 17.1 / +7.7 |
| C3-snappy | 16.5 / +10.1 | 26.2 / +12.1 |
| C3-lz4 | 13.1 / +6.6 | 20.2 / +12.8 |
| C3-zstd | 22.0 / +30.1 | 32.6 / +46.9 | 

### Measured / predicted executor CPU added, all sizes (shufflecopy, textstats)

| config | min | median | max |
| --- | --- | --- | --- |
| C1-snappy | 0.71 | 0.9 | 1.28 |
| C1-lz4 | 0.28 | 0.6 | 1.72 |
| C1-gzip | 0.92 | 1.02 | 1.07 |
| C1-zstd | 0.95 | 1.68 | 2.23 |
| C2-snappy | 0.32 | 0.79 | 1.13 |
| C2-lz4 | 0.11 | 0.66 | 1.61 |
| C2-zstd | 0.45 | 0.72 | 1.64 |
| C3-snappy | 0.46 | 0.68 | 0.96 |
| C3-lz4 | 0.36 | 0.6 | 0.86 |
| C3-zstd | 1.19 | 1.29 | 1.44 | 

### Worker CPU budget vs C0, 2 GiB [s] (exec / outside executors / total)

| Config | shufflecopy | textstats | fingerprint |
| --- | --- | --- | --- |
| C1-snappy | +6 / -20 / -14 | +13 / -15 / -1 | +6 / +2 / +9 |
| C1-lz4 | +4 / -21 / -18 | +5 / -19 / -14 | +7 / +6 / +13 |
| C1-gzip | +89 / -24 / +65 | +97 / -24 / +73 | +5 / -2 / +3 |
| C1-zstd | +23 / -31 / -8 | +26 / -29 / -3 | +14 / +5 / +19 |
| C2-snappy | +3 / -12 / -9 | +13 / -1 / +12 | -1 / -2 / -2 |
| C2-lz4 | +1 / -16 / -16 | +9 / -4 / +5 | -0 / -1 / -1 |
| C2-zstd | +6 / -14 / -9 | +8 / -12 / -5 | -1 / -5 / -5 |
| C3-snappy | +10 / -33 / -23 | +12 / -30 / -18 | +2 / +1 / +3 |
| C3-lz4 | +7 / -29 / -23 | +13 / -27 / -14 | +4 / +5 / +9 |
| C3-zstd | +30 / -40 / -10 | +47 / -30 / +17 | +16 / +8 / +24 | 

C0 at 2 GiB: exec / nonexec / busy / offcpu / run / duration
  shufflecopy: 37.0 / 124.5 / 161.6 / 52.1 / 89.2 / 66.8
  textstats: 157.6 / 153.0 / 310.5 / 59.5 / 217.1 / 131.6
  fingerprint: 178.8 / 161.4 / 340.2 / 16.6 / 195.5 / 116.6

### CPU outside the executors vs bytes moved (disk + network), linear fit per app and size

| app | size | s per GB | intercept s | R2 |
| --- | --- | --- | --- | --- |
| shufflecopy | wiki-256m | 5.6 | 39.6 | 0.84 |
| shufflecopy | wiki-512m | 5.7 | 41.3 | 0.96 |
| shufflecopy | wiki-1g | 3.9 | 52.3 | 0.76 |
| shufflecopy | wiki-2g | 4.0 | 63.9 | 0.94 |
| textstats | wiki-256m | 6.1 | 52.0 | 0.91 |
| textstats | wiki-512m | 4.4 | 59.9 | 0.79 |
| textstats | wiki-1g | 4.2 | 71.8 | 0.85 |
| textstats | wiki-2g | 2.9 | 99.2 | 0.74 | 

### Time decomposition vs C0, 2 GiB [s]: d exec, d off-CPU, (sum)/2, measured d wall

| Config | shufflecopy | textstats | fingerprint |
| --- | --- | --- | --- |
| C1-snappy | +6.5 / -13.9 / -3.7 / -3.4 | +13.5 / -13.1 / +0.2 / +1.2 | +6.4 / -1.3 / +2.5 / +4.1 |
| C1-lz4 | +3.6 / -11.5 / -4.0 / -4.0 | +4.7 / -11.4 / -3.4 / -3.0 | +6.9 / -0.8 / +3.0 / +4.3 |
| C1-gzip | +88.9 / -22.0 / +33.5 / +34.2 | +97.3 / -23.0 / +37.1 / +37.6 | +4.8 / -1.6 / +1.6 / +3.7 |
| C1-zstd | +23.0 / -21.9 / +0.5 / -0.1 | +26.2 / -20.6 / +2.8 / +2.5 | +13.9 / -1.1 / +6.4 / +7.3 |
| C2-snappy | +2.8 / -7.2 / -2.2 / -2.9 | +13.0 / -0.9 / +6.0 / +7.2 | -0.6 / -0.5 / -0.5 / -0.5 |
| C2-lz4 | +0.8 / -8.1 / -3.7 / -4.8 | +9.3 / -2.9 / +3.2 / +4.0 | -0.4 / -0.4 / -0.4 / -1.0 |
| C2-zstd | +5.6 / -5.4 / +0.1 / -0.5 | +7.7 / -3.9 / +1.9 / +2.0 | -0.7 / +1.2 / +0.3 / -1.0 |
| C3-snappy | +10.1 / -18.9 / -4.4 / -5.5 | +12.1 / -17.3 / -2.6 / -2.9 | +2.4 / -1.2 / +0.6 / +1.9 |
| C3-lz4 | +6.6 / -18.0 / -5.7 / -6.3 | +12.8 / -16.1 / -1.6 / -1.9 | +3.7 / -0.7 / +1.5 / +3.9 |
| C3-zstd | +30.1 / -25.3 / +2.4 / +1.6 | +46.9 / -23.0 / +12.0 / +12.9 | +15.7 / -0.6 / +7.6 / +7.8 | 

(d exec + d offcpu)/2 vs d wall over all 120 (app, size, config): R2 = 0.987, median |error| = 0.4 s

### Off-CPU task time of C0 and the part compression removes, by size

| app | size | C0 run s | C0 off-CPU s | off-CPU share | d off-CPU C1-lz4 | d exec C1-lz4 | d off-CPU C3-lz4 | d exec C3-lz4 | d wall C3-lz4 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shufflecopy | wiki-256m | 32.0 | 23.2 | 73% | -2.8 | 0.7 | -1.7 | 1.4 | -0.8 |
| shufflecopy | wiki-512m | 36.9 | 24.0 | 65% | -0.9 | 0.9 | -2.2 | 2.0 | 0.1 |
| shufflecopy | wiki-1g | 49.4 | 30.4 | 61% | -2.1 | 3.7 | -4.7 | 5.0 | -0.1 |
| shufflecopy | wiki-2g | 89.2 | 52.1 | 58% | -11.5 | 3.6 | -18.0 | 6.6 | -6.3 |
| textstats | wiki-256m | 54.3 | 25.6 | 47% | -1.1 | 0.3 | -0.6 | 0.7 | 0.2 |
| textstats | wiki-512m | 73.6 | 28.5 | 39% | -0.6 | 0.6 | -2.3 | 1.4 | -0.6 |
| textstats | wiki-1g | 116.7 | 37.2 | 32% | -2.4 | 6.7 | -4.8 | 4.3 | -0.6 |
| textstats | wiki-2g | 217.1 | 59.5 | 27% | -11.4 | 4.7 | -16.1 | 12.8 | -1.9 |
| fingerprint | wiki-256m | 28.4 | 6.9 | 24% | -1.3 | 0.1 | -0.9 | -0.0 | -0.3 |
| fingerprint | wiki-512m | 47.4 | 7.3 | 15% | 0.4 | -0.5 | 0.0 | -0.8 | -0.4 |
| fingerprint | wiki-1g | 93.8 | 10.0 | 11% | -1.4 | -0.7 | -0.5 | 3.9 | 2.0 |
| fingerprint | wiki-2g | 195.5 | 16.6 | 9% | -0.8 | 6.9 | -0.7 | 3.7 | 3.9 | 

### Memory and GC at 2 GiB: range over the 11 configurations

| app | peak memory used, busiest worker [GiB] | C0 | GC time [s] | GC C0 |
| --- | --- | --- | --- | --- |
| shufflecopy | 1.39-1.43 | 1.43 | 1.6-2.2 | 2.1 |
| textstats | 1.69-1.73 | 1.72 | 3.4-4.2 | 4.0 |
| fingerprint | 1.53-1.68 | 1.57 | 11.1-11.8 | 11.1 | 

