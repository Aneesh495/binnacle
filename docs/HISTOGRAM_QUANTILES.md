# Shared rank traversal for latency quantiles

The latency histogram stores exact counts through 31 and sixteen subdivisions per subsequent power of two. Each subdivision represents a range, not an exact observation. For an interior percentile, the scalar lookup finds the first nonempty bucket with cumulative count at least the fractional rank, then returns its lower bound clamped to the observed minimum. Endpoint requests return the actual extrema.

For a nondecreasing sequence of ranks, the selected buckets are also nondecreasing. The batch API retains the cumulative count and cursor from the preceding lookup. A repeated rank may reuse the same bucket without touching another count. Empty histogram and endpoint requests require no cursor movement. Invalid NaN or descending input is rejected before any output is written.

For B buckets and Q sorted percentiles, independent retrieval takes O(BQ) in the worst case. The shared cursor takes O(B+Q) time and O(1) auxiliary space. This changes neither the bucket approximation nor the histogram construction cost. The benchmark's four latency percentiles now use the same path. The return value is the actual visited bucket count (negative means invalid input), suitable for measuring this local algorithm without conflating it with end-to-end message throughput.

The standard native histogram test checks 101 ranks against raw ordered samples, independently derives lower-bound values, compares the scalar results, and counts the corresponding separate scans. Duplicate ranks, empty distributions, the full unsigned-value range, NaN and descending inputs are covered. The operation counts describe the tested distribution only, not a wall-clock or networking performance claim.
