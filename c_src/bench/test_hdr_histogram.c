#include "hdr_histogram.h"

#include <assert.h>
#include <math.h>
#include <stdio.h>

int main(void) {
    hdr_histogram_t hist;
    assert(hdr_init(&hist) == 0);
    assert(hdr_value_at_percentile(&hist, 50.0) == 0);

    hdr_record(&hist, 250);
    hdr_record(&hist, 10000);
    hdr_record(&hist, 1000);
    const uint64_t middle = hdr_value_at_percentile(&hist, 50.0);
    assert(middle >= 950 && middle <= 1000);
    assert(hdr_value_at_percentile(&hist, 0.0) == 250);
    assert(hdr_value_at_percentile(&hist, 100.0) == 10000);
    assert(hdr_value_at_percentile(&hist, NAN) == 0);
    assert(hdr_mean(&hist) == 3750.0);

    hdr_reset(&hist);
    hdr_record(&hist, 15);
    hdr_record(&hist, 16);
    hdr_record(&hist, 31);
    hdr_record(&hist, 32);
    hdr_record(&hist, UINT64_MAX);
    assert(hdr_value_at_percentile(&hist, 40.0) == 16);
    assert(hdr_value_at_percentile(&hist, 60.0) == 31);
    assert(hdr_value_at_percentile(&hist, 80.0) == 32);
    assert(hdr_value_at_percentile(&hist, 99.0) >= (UINT64_MAX - (UINT64_MAX >> 4)));
    assert(hdr_value_at_percentile(&hist, 100.0) == UINT64_MAX);


    /* Independent raw-sample rank and bucket-width oracle on a mixed workload. */
    hdr_reset(&hist);
    uint64_t population[128];
    for (size_t i = 0; i < 128; i++) {
        population[i] = i < 32 ? i : ((uint64_t)(16 + i % 16) << (i / 16));
        hdr_record(&hist, population[i]);
    }
    double percentages[101];
    uint64_t actual[101];
    for (size_t i = 0; i < 101; i++) percentages[i] = (double)i;
    int visits = hdr_percentiles_sorted(&hist, percentages, actual, 101);
    assert(visits > 0 && visits <= 1024);
    size_t literal_visits = 0;
    for (size_t i = 0; i < 101; i++) {
        size_t rank = i ? (i * 128 + 99) / 100 - 1 : 0;
        uint64_t v = population[rank], unit = 1;
        while (v / unit >= 32) unit *= 2;
        uint64_t expected = i == 100 ? population[127] : v / unit * unit;
        assert(actual[i] == expected);
        assert(actual[i] == hdr_value_at_percentile(&hist, percentages[i]));
        if (i > 0 && i < 100) {
            size_t bucket = unit == 1 ? (size_t)v :
                32 + ((size_t)(v / unit) - 16);
            for (uint64_t w = unit; w > 2; w >>= 1) bucket += 16;
            literal_visits += bucket + 1;
        }
    }
    assert((size_t)visits < literal_visits);
    printf("Sorted percentile cursor: %zu independent bucket visits vs %d shared visits for 101 quantiles.\n", literal_visits, visits);

    const double equal[] = {-1.0, 50.0, 50.0, 100.0, 101.0};
    uint64_t repeated[5];
    assert(hdr_percentiles_sorted(&hist, equal, repeated, 5) >= 0);
    for (size_t i = 0; i < 5; i++)
        assert(repeated[i] == hdr_value_at_percentile(&hist, equal[i]));
    const double invalid[] = {50.0, 49.0};
    repeated[0] = 1234;
    assert(hdr_percentiles_sorted(&hist, invalid, repeated, 2) == -1);
    assert(repeated[0] == 1234);
    const double nan[] = {NAN};
    assert(hdr_percentiles_sorted(&hist, nan, repeated, 1) == -1);
    hdr_reset(&hist);
    hdr_record(&hist, 0);
    hdr_record(&hist, UINT64_MAX);
    assert(hdr_percentiles_sorted(&hist, equal, repeated, 5) >= 0);
    for (size_t i = 0; i < 5; i++)
        assert(repeated[i] == hdr_value_at_percentile(&hist, equal[i]));
    hdr_reset(&hist);
    assert(hdr_percentiles_sorted(&hist, equal, repeated, 5) == 0);
    for (size_t i = 0; i < 5; i++) assert(repeated[i] == 0);

    puts("Histogram percentile ordering and bounds passed.");
    return 0;
}
