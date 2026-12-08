
/****************************************************************************
 *
 *   Copyright (C) 2015 Mark Charlebois. All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in
 *    the documentation and/or other materials provided with the
 *    distribution.
 * 3. Neither the name PX4 nor the names of its contributors may be
 *    used to endorse or promote products derived from this software
 *    without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS
 * FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE
 * COPYRIGHT OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT,
 * INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS
 * OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED
 * AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN
 * ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 *
 ****************************************************************************/

/**
 * @file hello_example.cpp
 * Example for Linux
 *
 * @author Mark Charlebois <charlebm@gmail.com>
 */

#include "hello_example.h"
#include <px4_platform_common/time.h>
#include <unistd.h>
#include <stdio.h>

#include <uORB/Subscription.hpp>
#include <uORB/topics/latency_test.h>

#include <px4_platform_common/log.h>
#include <drivers/drv_hrt.h>

#include <inttypes.h>

#include <uORB/Publication.hpp>

#include <uORB/topics/latency_test_reply.h>

#include <poll.h>

#include <time.h>

#include <uORB/topics/timesync_status.h>

px4::AppState HelloExample::appState;

static uint64_t sequence_counter = 0;

int HelloExample::main()
{
    appState.setRunning(true);

    uORB::Publication<latency_test_reply_s> reply_pub{
        ORB_ID(latency_test_reply)
    };

    int latency_fd = orb_subscribe(ORB_ID(latency_test));

	uORB::Subscription timesync_sub{
    	ORB_ID(timesync_status)
    };

    px4_pollfd_struct_t fds{};
    fds.fd = latency_fd;
    fds.events = POLLIN;

    PX4_INFO("Latency receiver started");

    while (!appState.exitRequested()) {

        int poll_ret = px4_poll(&fds, 1, 1000);

	if (poll_ret < 0) {
	    PX4_ERR("poll failed");
	    continue;
	}

	if (poll_ret == 0) {
	    continue;
	}

	if (fds.revents & POLLIN) {

	    latency_test_s msg{};
	    
	    orb_copy(
		ORB_ID(latency_test),
		latency_fd,
		&msg
	    );

		uint64_t receive_time = hrt_absolute_time();

		//offset取得
        static int64_t last_valid_offset = 0;
		static bool offset_available = false;
		timesync_status_s timesync_msg{};
		if (timesync_sub.copy(&timesync_msg)) {
    		last_valid_offset = timesync_msg.estimated_offset;
    		offset_available = true;
		}
		if (!offset_available) {
		    PX4_WARN("Timesync offset is not available");
		    continue;
		}
		const int64_t timesync_estimated_offset_receive = last_valid_offset;

	    int64_t latency_us =
	        (int64_t)receive_time -
	        (int64_t)msg.ros_send_time;

	    PX4_INFO(
		"PX4=%" PRIu64
		" MSG=%" PRIu64
		" latency=%ld us"
		" receive=%" PRIu64
		" tss_offset=%lld",
		receive_time,
		msg.ros_send_time,
		(long)latency_us,
		receive_time,
		(long long)timesync_estimated_offset_receive
	    );

	    latency_test_reply_s reply{};
	    reply.timestamp = receive_time;
		reply.sequence = ++sequence_counter;
	    reply.ros_send_time = msg.ros_send_time;
	    reply.px4_receive_time = receive_time;
		reply.agent_time_receive = msg.agent_time_receive;
		reply.agent_time_publish = msg.agent_time_publish;
		reply.client_time_receive = msg.client_time_receive;
		reply.client_time_publish = msg.client_time_publish;
		reply.estimated_offset_in_client_receive = msg.estimated_offset_in_client_receive;
		reply.estimated_offset_in_client_publish = msg.estimated_offset_in_client_publish;
	    reply.estimated_offset_in_px4_receive = timesync_estimated_offset_receive;
		reply.timesync_timestamp_receive = msg.timesync_timestamp_receive;
		reply.timesync_timestamp_publish = msg.timesync_timestamp_publish;
		reply.observed_offset_in_client_receive = msg.observed_offset_in_client_receive;
		reply.deviation_in_client_receive = msg.deviation_in_client_receive;
		reply.round_trip_time_in_client_receive = msg.round_trip_time_in_client_receive;
		reply.sequence_in_client_receive = msg.sequence_in_client_receive;

		//offset取得
    	last_valid_offset = 0;
		if (timesync_sub.copy(&timesync_msg)) {
    		last_valid_offset = timesync_msg.estimated_offset;
		}
		const int64_t timesync_estimated_offset_publish = last_valid_offset;

		reply.estimated_offset_in_px4_publish = timesync_estimated_offset_publish;
		reply.px4_publish_time = hrt_absolute_time();

	    reply_pub.publish(reply);
	}
    }
    orb_unsubscribe(latency_fd);

    return 0;
}
