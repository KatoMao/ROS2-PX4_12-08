
/****************************************************************************
 *
 *   Copyright (c) 2026 PX4 Development Team.
 *
 ****************************************************************************/

/**
 * @file hrt_clock_test.cpp
 *
 * Measure PX4 HRT clock progression.
 */

#include <px4_platform_common/log.h>

#include <drivers/drv_hrt.h>

#include <unistd.h>

#include <stdint.h>

extern "C" __EXPORT int hrt_clock_test_main(int argc, char *argv[]);

extern "C" __EXPORT int hrt_clock_test_main(int argc, char *argv[])
{
    constexpr int measurement_duration_sec = 120;

    PX4_INFO("HRT clock measurement started");

    const hrt_abstime start_time = hrt_absolute_time();

    for (int i = 0; i <= measurement_duration_sec; i++) {

        const hrt_abstime current_time = hrt_absolute_time();

        const uint64_t elapsed_us = current_time - start_time;

        PX4_INFO("HRT,%d,%llu",
                 i,
                 static_cast<unsigned long long>(elapsed_us));

        if (i < measurement_duration_sec) {
            usleep(1000000);
        }
    }

    PX4_INFO("HRT clock measurement finished");

    return 0;
}
