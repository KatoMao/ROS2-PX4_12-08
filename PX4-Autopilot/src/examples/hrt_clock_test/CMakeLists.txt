
px4_add_module(
    MODULE examples__hrt_clock_test
    MAIN hrt_clock_test
    STACK_MAIN 2048
    SRCS
        hrt_clock_test.cpp
    DEPENDS
)
