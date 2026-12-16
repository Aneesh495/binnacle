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

    puts("Histogram percentile ordering and bounds passed.");
    return 0;
}
