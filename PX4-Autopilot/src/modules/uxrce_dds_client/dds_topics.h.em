@###############################################
@#
@# EmPy template
@#
@###############################################
@# Generates publications and subscriptions for XRCE
@#
@# Context:
@#  - msgs (List) list of all RTPS messages
@#  - topics (List) list of all topic names
@#  - spec (msggen.MsgSpec) Parsed specification of the .msg file
@###############################################
@{
import os


}@

#include <utilities.hpp>

#include <uxr/client/client.h>
#include <ucdr/microcdr.h>

#include <mathlib/mathlib.h>
#include <uORB/Publication.hpp>
#include <uORB/PublicationMulti.hpp>
#include <uORB/uORB.h>
@[for include in type_includes]@
#include <uORB/ucdr/@(include).h>
#include <uORB/topics/@(include).h>

#include <drivers/drv_hrt.h>
@[end for]@

//Envelopeのパラメータ
static constexpr uint32_t LATENCY_ENVELOPE_MAGIC = 0x4C41544E;
static constexpr uint16_t LATENCY_ENVELOPE_VERSION = 1;
static constexpr uint16_t LATENCY_ENVELOPE_SIZE = 24;

//ヘッダーからリトルエンディアンの整数を取得
static inline uint16_t read_u16_le(const uint8_t *data)
{
    return static_cast<uint16_t>(data[0]) |
           (static_cast<uint16_t>(data[1]) << 8);
}

static inline uint32_t read_u32_le(const uint8_t *data)
{
    return static_cast<uint32_t>(data[0]) |
           (static_cast<uint32_t>(data[1]) << 8) |
           (static_cast<uint32_t>(data[2]) << 16) |
           (static_cast<uint32_t>(data[3]) << 24);
}

static inline uint64_t read_u64_le(const uint8_t *data)
{
    uint64_t value = 0;

    for (int i = 0; i < 8; ++i) {
        value |= static_cast<uint64_t>(data[i]) << (8 * i);
    }

    return value;
}

#include <uORB/Subscription.hpp>
#include <uORB/topics/timesync_status.h>

static bool get_timesync_estimated_offset(int64_t &offset_us, hrt_abstime &timesync_timestamp_us, int64_t &offset_us_observed, uint64_t &deviation, uint64_t &rtt, uint64_t &sequence)
{
    // Shared subscription and cached value
    static uORB::Subscription timesync_sub{ORB_ID(timesync_status)};
    static int64_t last_valid_offset_us = 0;
	static hrt_abstime last_valid_timestamp_us = 0;
	static int64_t last_valid_offset_us_observed = 0;
	static uint64_t last_valid_deviation = 0;
	static uint64_t last_valid_rtt = 0;
	static uint64_t last_valid_sequence = 0;
    static bool offset_available = false;

    timesync_status_s timesync_msg{};

    // Update the cached value only when a new sample is available
    if (timesync_sub.copy(&timesync_msg)) {
		if (timesync_msg.source_protocol == timesync_status_s::SOURCE_PROTOCOL_DDS &&
        timesync_msg.err_reason == 0 &&
        timesync_msg.sequence > 0) {
	        last_valid_offset_us = timesync_msg.estimated_offset;
			last_valid_timestamp_us = timesync_msg.timestamp;
			last_valid_offset_us_observed = timesync_msg.observed_offset;
			last_valid_deviation = timesync_msg.deviation;
			last_valid_rtt = timesync_msg.round_trip_time;
			last_valid_sequence = timesync_msg.sequence;
        	offset_available = true;
		}
    }

    if (!offset_available || last_valid_offset_us == 0) {
        return false;
    }

	const hrt_abstime now_us = hrt_absolute_time();

	if (now_us < last_valid_timestamp_us || now_us - last_valid_timestamp_us > 2000000) {
		return false;
	}

    offset_us = last_valid_offset_us;
	timesync_timestamp_us = last_valid_timestamp_us;
	offset_us_observed = last_valid_offset_us_observed;
	deviation = last_valid_deviation;
	rtt = last_valid_rtt;
	sequence = last_valid_sequence;
    return true;
}

// Minimum interval (ms) between uORB updates forwarded to DDS (/fmu/out/*).
// 4ms ~= 250Hz.
#define UXRCE_DEFAULT_POLL_INTERVAL_MS 4

typedef bool (*UcdrSerializeMethod)(const void* data, ucdrBuffer& buf, int64_t time_offset);

static constexpr int max_topic_size = 512;
@[    for pub in publications]@
static_assert(sizeof(@(pub['simple_base_type'])_s) <= max_topic_size, "topic too large, increase max_topic_size");
@[    end for]@



// SFINAE to use R::MESSAGE_VERSION if it exists, and 0 otherwise
template <typename R>
class MessageVersionHelper
{
	template <typename C>
	static constexpr uint32_t get(decltype(&C::MESSAGE_VERSION)) { return C::MESSAGE_VERSION; }
	template <typename C>
	static constexpr uint32_t get(...) { return 0; }
public:
	static constexpr uint32_t m = get<R>(0);
};

template <typename T>
static constexpr uint32_t get_message_version() {
	return MessageVersionHelper<T>::m;
}

struct SendSubscription {
	const struct orb_metadata *orb_meta;
	uxrObjectId data_writer;
	const char* dds_type_name;
	const char* topic;
	uint32_t message_version;
	uint32_t topic_size;
	UcdrSerializeMethod ucdr_serialize_method;
	uint64_t publish_interval_ms;
	uint8_t orb_instance;
};

// Subscribers for messages to send
struct SendTopicsSubs {
	SendSubscription send_subscriptions[@(len(publications))] = {
@[    for pub in publications]@
			{ ORB_ID(@(pub['topic_simple'])),
			  uxr_object_id(0, UXR_INVALID_ID),
			  "@(pub['dds_type'])",
			  "@(pub['topic'])",
			  get_message_version<@(pub['simple_base_type'])_s>(),
			  ucdr_topic_size_@(pub['simple_base_type'])(),
			  &ucdr_serialize_@(pub['simple_base_type']),
			  static_cast<uint64_t>((@(pub.get('rate_limit', 0)) > 0) ? (1e3 / @(pub.get('rate_limit', 1e3))) : UXRCE_DEFAULT_POLL_INTERVAL_MS),
			  @(pub['instance'])
			},
@[    end for]@
	};

	px4_pollfd_struct_t fds[@(len(publications))] {};

	uint32_t num_payload_sent{};

	bool init(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId reliable_in_stream_id, uxrStreamId best_effort_in_stream_id, uxrObjectId participant_id, const char *client_namespace);
	void update(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId best_effort_stream_id, uxrObjectId participant_id, const char *client_namespace);
	void reset();
};

bool SendTopicsSubs::init(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId reliable_in_stream_id, uxrStreamId best_effort_in_stream_id, uxrObjectId participant_id, const char *client_namespace) {
	bool ret = true;
	for (unsigned idx = 0; idx < sizeof(send_subscriptions)/sizeof(send_subscriptions[0]); ++idx) {
		if (fds[idx].events == 0) {
			fds[idx].fd = orb_subscribe_multi(send_subscriptions[idx].orb_meta, send_subscriptions[idx].orb_instance);
			fds[idx].events = POLLIN;
			orb_set_interval(fds[idx].fd, send_subscriptions[idx].publish_interval_ms);
		}

		if (!create_data_writer(session, reliable_out_stream_id, participant_id, static_cast<ORB_ID>(send_subscriptions[idx].orb_meta->o_id), client_namespace, send_subscriptions[idx].topic,
								   send_subscriptions[idx].message_version, send_subscriptions[idx].orb_instance,
								   send_subscriptions[idx].dds_type_name, send_subscriptions[idx].data_writer)) {
			ret = false;
		}
	}
	return ret;
}

void SendTopicsSubs::reset() {
	num_payload_sent = 0;
	for (unsigned idx = 0; idx < sizeof(send_subscriptions)/sizeof(send_subscriptions[0]); ++idx) {
		send_subscriptions[idx].data_writer = uxr_object_id(0, UXR_INVALID_ID);
		orb_unsubscribe(fds[idx].fd);
		fds[idx].fd = -1;
		fds[idx].events = 0;  // force re-subscribe on reconnect (init() skips when events != 0)
	}
};

void SendTopicsSubs::update(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId best_effort_stream_id, uxrObjectId participant_id, const char *client_namespace)
{
	int64_t time_offset_us = session->time_offset / 1000; // ns -> us

	alignas(latency_test_reply_s) char topic_data[max_topic_size];	//alignas(sizeof(uint64_t)) char topic_data[max_topic_size];
	bool needs_flush = false;

	for (unsigned idx = 0; idx < sizeof(send_subscriptions)/sizeof(send_subscriptions[0]); ++idx) {
		if (fds[idx].revents & POLLIN) {
			// Topic updated, copy data and send
			orb_copy(send_subscriptions[idx].orb_meta, fds[idx].fd, &topic_data);

			if (strcmp(send_subscriptions[idx].orb_meta->o_name, "latency_test_reply") == 0) {
    			latency_test_reply_s reply;
    			memcpy(&reply, topic_data, sizeof(latency_test_reply_s));

    			reply.client_time_reply_receive = hrt_absolute_time();

				int64_t offset_in_client_reply_receive = 0;
				hrt_abstime timesync_timestamp_reply_receive = 0;
				int64_t observed_offset_in_client_reply_receive = 0;
				uint64_t deviation_in_client_reply_receive = 0;
				uint64_t round_trip_time_in_client_reply_receive = 0;
				uint64_t sequence_in_client_reply_receive = 0;
		        if (get_timesync_estimated_offset(offset_in_client_reply_receive, timesync_timestamp_reply_receive, observed_offset_in_client_reply_receive, deviation_in_client_reply_receive, round_trip_time_in_client_reply_receive, sequence_in_client_reply_receive)) {
        		    reply.estimated_offset_in_client_reply_receive = offset_in_client_reply_receive;
		        } else {
        		    reply.estimated_offset_in_client_reply_receive = 0;
		        }

    			memcpy(topic_data, &reply, sizeof(latency_test_reply_s));
			}

			if (send_subscriptions[idx].data_writer.id != UXR_INVALID_ID) {

				ucdrBuffer ub;
				uint32_t topic_size = send_subscriptions[idx].topic_size;
				uint16_t req_id = uxr_prepare_output_stream(session, best_effort_stream_id, send_subscriptions[idx].data_writer, &ub,
							   topic_size);

				if (req_id == UXR_INVALID_REQUEST_ID) {
					// The best-effort output buffer can fill up if multiple topics update at once.
					// Flush once to free space and retry.
					uxr_flash_output_streams(session);
					needs_flush = false;
					req_id = uxr_prepare_output_stream(session, best_effort_stream_id, send_subscriptions[idx].data_writer, &ub,
									   topic_size);
				}

				if (req_id != UXR_INVALID_REQUEST_ID) {

					if (strcmp(send_subscriptions[idx].orb_meta->o_name, "latency_test_reply") == 0) {
				        latency_test_reply_s reply;
        				memcpy(&reply, topic_data, sizeof(latency_test_reply_s));

        				reply.client_time_reply_publish = hrt_absolute_time();

						int64_t offset_in_client_reply_publish = 0;
						hrt_abstime timesync_timestamp_reply_publish = 0;
						int64_t observed_offset_in_client_reply_publish = 0;
						uint64_t deviation_in_client_reply_publish = 0;
						uint64_t round_trip_time_in_client_reply_publish = 0;
						uint64_t sequence_in_client_reply_publish = 0;
		                if (get_timesync_estimated_offset(offset_in_client_reply_publish, timesync_timestamp_reply_publish, observed_offset_in_client_reply_publish, deviation_in_client_reply_publish, round_trip_time_in_client_reply_publish, sequence_in_client_reply_publish)) {
        		            reply.estimated_offset_in_client_reply_publish = offset_in_client_reply_publish;
            		    } else {
                    		reply.estimated_offset_in_client_reply_publish = 0;
                		}

				        memcpy(topic_data, &reply, sizeof(latency_test_reply_s));
    				}

					send_subscriptions[idx].ucdr_serialize_method(&topic_data, ub, time_offset_us);
					needs_flush = true;
					num_payload_sent += topic_size;

				} else {
					//PX4_ERR("Error uxr_prepare_output_stream UXR_INVALID_REQUEST_ID %s", send_subscriptions[idx].subscription.get_topic()->o_name);
				}

			} else {
				//PX4_ERR("Error UXR_INVALID_ID %s", send_subscriptions[idx].subscription.get_topic()->o_name);
			}

		}
	}

	if (needs_flush) {
		uxr_flash_output_streams(session);
	}
}

// Publishers for received messages
struct RcvTopicsPubs {
@[    for sub in subscriptions]@
	uORB::Publication<@(sub['simple_base_type'])_s> @(sub['topic_simple'])_pub{ORB_ID(@(sub['topic_simple']))};
@[    end for]@

@[    for sub in subscriptions_multi]@
@[        if sub.get('route_field')]@
	uORB::PublicationMulti<@(sub['simple_base_type'])_s> @(sub['topic_simple'])_pubs[@(sub['max_instances'])] {
@[            for idx in range(sub['max_instances'])]@
		{ORB_ID(@(sub['topic_simple']))}@('' if idx == sub['max_instances']-1 else ',')
@[            end for]@
	};
	// Maps route_field values (arbitrary, not bounded to [0, max_instances)) to uORB instance indices
	struct {
		uint32_t assigned_ids[@(sub['max_instances'])] {};
		uint8_t num_assigned {0};
	} @(sub['topic_simple'])_demux;
@[        else]@
	uORB::PublicationMulti<@(sub['simple_base_type'])_s> @(sub['topic_simple'])_pub{ORB_ID(@(sub['topic_simple']))};
@[        end if]@
@[    end for]@

	uint32_t num_payload_received{};

	bool init(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId reliable_in_stream_id, uxrStreamId best_effort_in_stream_id, uxrObjectId participant_id, const char *client_namespace);
};

@[if subscriptions or subscriptions_multi]@
static void on_topic_update(uxrSession *session, uxrObjectId object_id, uint16_t request_id, uxrStreamId stream_id,
		     struct ucdrBuffer *ub, uint16_t length, void *args)
{
	RcvTopicsPubs *pubs = (RcvTopicsPubs *)args;
	pubs->num_payload_received += length;
	const int64_t time_offset_us = session->time_offset / 1000; // ns -> us

	switch (object_id.id) {
@[    for idx, sub in enumerate(subscriptions)]@
        case @(idx)+ (65535U / 32U) + 1: {
                @(sub['simple_base_type'])_s data;

                @[ if sub['simple_base_type'] == 'latency_test' ]@
                const hrt_abstime callback_start_us = hrt_absolute_time();

				int64_t offset_in_client_receive = 0;
				hrt_abstime timesync_timestamp_receive = 0;
				int64_t observed_offset_in_client_receive = 0;
				uint64_t deviation_in_client_receive = 0;
				uint64_t round_trip_time_in_client_receive = 0;
				uint64_t sequence_in_client_receive = 0;
				if (!get_timesync_estimated_offset(offset_in_client_receive, timesync_timestamp_receive, observed_offset_in_client_receive, deviation_in_client_receive, round_trip_time_in_client_receive, sequence_in_client_receive)) {
    				PX4_ERR("LatencyTest: Timesync offset is not available");
    				break;
				}

                // Envelope validation
                if (length <= LATENCY_ENVELOPE_SIZE) {
                    PX4_ERR("LatencyTest: payload too short");
                    break;
                }

                const uint8_t *header = ub->iterator;

                const uint32_t magic = read_u32_le(header);
                const uint16_t version = read_u16_le(header + 4);
                const uint16_t header_size = read_u16_le(header + 6);

                if (magic != LATENCY_ENVELOPE_MAGIC ||
                    version != LATENCY_ENVELOPE_VERSION ||
                    header_size != LATENCY_ENVELOPE_SIZE) {
                    PX4_ERR("LatencyTest: invalid envelope");
                    break;
                }

                // Extract Agent timestamps
                const uint64_t agent_receive_time = read_u64_le(header + 8);
                const uint64_t agent_publish_time = read_u64_le(header + 16);

                // Create a buffer for the original CDR payload
                ucdrBuffer payload_ub;

                ucdr_init_buffer_origin_offset_endian(
                    &payload_ub,
                    ub->iterator + LATENCY_ENVELOPE_SIZE,
                    length - LATENCY_ENVELOPE_SIZE,
                    ub->offset + LATENCY_ENVELOPE_SIZE,
                    0,
                    ub->endianness
                );

                if (ucdr_deserialize_@(sub['simple_base_type'])(
                    payload_ub, data, time_offset_us)) {
                @[ else ]@
                if (ucdr_deserialize_@(sub['simple_base_type'])(
                    *ub, data, time_offset_us)) {
                @[ end if ]@

                    @[ if sub['simple_base_type'] == 'latency_test' ]@
                    data.agent_time_receive = agent_receive_time;
                    data.agent_time_publish = agent_publish_time;

                    data.client_time_receive = callback_start_us;
					data.estimated_offset_in_client_receive = offset_in_client_receive;
					data.timesync_timestamp_receive = timesync_timestamp_receive;
					data.observed_offset_in_client_receive = observed_offset_in_client_receive;
					data.deviation_in_client_receive = deviation_in_client_receive;
					data.round_trip_time_in_client_receive = round_trip_time_in_client_receive;
					data.sequence_in_client_receive = sequence_in_client_receive;

					int64_t offset_in_client_publish = 0;
					hrt_abstime timesync_timestamp_publish = 0;
					int64_t observed_offset_in_client_publish = 0;
					uint64_t deviation_in_client_publish = 0;
					uint64_t round_trip_time_in_client_publish = 0;
					uint64_t sequence_in_client_publish = 0;
    				if (get_timesync_estimated_offset(offset_in_client_publish, timesync_timestamp_publish, observed_offset_in_client_publish, deviation_in_client_publish, round_trip_time_in_client_publish, sequence_in_client_publish)) {
        				data.estimated_offset_in_client_publish = offset_in_client_publish;
						data.timesync_timestamp_publish = timesync_timestamp_publish;
    				} else {
    				    data.estimated_offset_in_client_publish = 0;
						data.timesync_timestamp_publish = 0;
    				}

                    data.client_time_publish = hrt_absolute_time();
                    @[ end if ]@

                    pubs->@(sub['topic_simple'])_pub.publish(data);
                }
        }
        break;

@[    end for]@
@[    for idx, sub in enumerate(subscriptions_multi)]@
        case @(idx + len(subscriptions))+ (65535U / 32U) + 1: {
                @(sub['simple_base_type'])_s data;

                if (ucdr_deserialize_@(sub['simple_base_type'])(
                    *ub, data, time_offset_us)) {

                    @[ if sub.get('route_field') ]@
                    const uint32_t route_id =
                        static_cast<uint32_t>(data.@(sub['route_field']));

                    uint8_t instance = 0;
                    bool found = false;

                    // Search for an existing route ID
                    for (uint8_t i = 0;
                         i < pubs->@(sub['topic_simple'])_demux.num_assigned;
                         ++i) {

                        if (pubs->@(sub['topic_simple'])_demux.assigned_ids[i]
                            == route_id) {
                            instance = i;
                            found = true;
                            break;
                        }
                    }

                    // Allocate a new uORB instance if necessary
                    if (!found) {
                        if (pubs->@(sub['topic_simple'])_demux.num_assigned
                            < @(sub['max_instances'])) {

                            instance =
                                pubs->@(sub['topic_simple'])_demux.num_assigned;

                            pubs->@(sub['topic_simple'])_demux.assigned_ids[instance]
                                = route_id;

                            ++pubs->@(sub['topic_simple'])_demux.num_assigned;

                        } else {
                            PX4_ERR("@(sub['topic_simple']): no free instance");
                            break;
                        }
                    }

                    pubs->@(sub['topic_simple'])_pubs[instance].publish(data);

                    @[ else ]@
                    pubs->@(sub['topic_simple'])_pub.publish(data);
                    @[ end if ]@
                }
        }
        break;

@[    end for]@

	default:
		PX4_ERR("unknown object id: %i", object_id.id);
		break;
	}
}
@[end if]@

bool RcvTopicsPubs::init(uxrSession *session, uxrStreamId reliable_out_stream_id, uxrStreamId reliable_in_stream_id, uxrStreamId best_effort_in_stream_id, uxrObjectId participant_id, const char *client_namespace)
{
@[    for idx, sub in enumerate(subscriptions)]@
	{
			uint16_t queue_depth = orb_get_queue_size(ORB_ID(@(sub['simple_base_type']))) * 2; // use a bit larger queue size than internal
			uint32_t message_version = get_message_version<@(sub['simple_base_type'])_s>();
			create_data_reader(session, reliable_out_stream_id, best_effort_in_stream_id, participant_id, @(idx), client_namespace, "@(sub['topic'])", message_version, "@(sub['dds_type'])", queue_depth);
	}
@[    end for]@
@[    for idx, sub in enumerate(subscriptions_multi)]@
	{
			uint16_t queue_depth = orb_get_queue_size(ORB_ID(@(sub['topic_simple']))) * @(sub.get('max_instances', 2)); // scale queue for multiple sources
			uint32_t message_version = get_message_version<@(sub['simple_base_type'])_s>();
			create_data_reader(session, reliable_out_stream_id, best_effort_in_stream_id, participant_id, @(idx + len(subscriptions)), client_namespace, "@(sub['topic'])", message_version, "@(sub['dds_type'])", queue_depth);
	}
@[    end for]@

@[    if subscriptions or subscriptions_multi]@
	uxr_set_topic_callback(session, on_topic_update, this);
@[    end if]@

	return true;
}
