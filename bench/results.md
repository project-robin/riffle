| strategy | provider calls | verified coverage | spend | $ / verified lead | vs apollo_only | p50 / p95 per lead | batch wall time |
|---|---:|---:|---:|---:|---:|---:|---:|
| apollo_only | 500 | 51.8% | $10.49 | $0.0405 | +0% | 426 / 914 ms | 5.5 s |
| all_providers | 2000 | 75.8% | $26.92 | $0.0710 | +75% | 980 / 1837 ms | 12.1 s |
| waterfall_fixed | 974 | 75.8% | $14.57 | $0.0384 | -5% | 883 / 2920 ms | 13.3 s |
| waterfall_auto | 1059 | 75.8% | $12.10 | $0.0319 | -21% | 1388 / 3031 ms | 15.0 s |
| rerun_cached | 0 | 75.8% | $0.00 | $0 (cache) | 100% cache | 0 / 0 ms | 0.0 s |
