/*
 * Binnacle: Distributed MQTT 5.0 Telemetry Broker and Message Fabric
 * High Dynamic Range (HDR) Latency Histogram Implementation
 */

#include "hdr_histogram.h"
#include <string.h>

int hdr_init(hdr_histogram_t* hist) {
    if (!hist) return -1;
    memset(hist, 0, sizeof(hdr_histogram_t));
    hist->min_value = UINT64_MAX;
    hist->max_value = 0;
    hist->sub_bucket_count = 1024;
    return 0;
}

void hdr_record(hdr_histogram_t* hist, uint64_t value) {
    if (!hist) return;

    hist->total_count++;
    hist->sum_values += (double)value;

    if (value < hist->min_value) hist->min_value = value;
    if (value > hist->max_value) hist->max_value = value;

    /* Keep 0..31 exact, then use 16 ordered sub-buckets per power of two. */
    unsigned shift = 0;
    uint64_t significant = value;
    while (significant >= 32) {
        significant >>= 1;
        shift++;
    }
    const size_t index = shift == 0
        ? (size_t)significant
        : 32 + (shift - 1) * 16 + ((size_t)significant - 16);
    hist->counts[index]++;
}

uint64_t hdr_value_at_percentile(const hdr_histogram_t* hist, double percentile) {
    if (!hist || hist->total_count == 0 || percentile != percentile) return 0;
    if (percentile <= 0.0) return hist->min_value;
    if (percentile >= 100.0) return hist->max_value;

    const long double target = (long double)percentile * hist->total_count / 100.0L;
    uint64_t accum = 0;
    for (size_t i = 0; i < sizeof(hist->counts) / sizeof(hist->counts[0]); i++) {
        accum += hist->counts[i];
        if (hist->counts[i] != 0 && (long double)accum >= target) {
            const uint64_t lower = i < 32 ? i : ((uint64_t)(16 + i % 16) << (i / 16 - 1));
            return lower < hist->min_value ? hist->min_value : lower;
        }
    }
    return hist->max_value;
}

double hdr_mean(const hdr_histogram_t* hist) {
    if (!hist || hist->total_count == 0) return 0.0;
    return hist->sum_values / (double)hist->total_count;
}

void hdr_reset(hdr_histogram_t* hist) {
    if (!hist) return;
    hdr_init(hist);
}
