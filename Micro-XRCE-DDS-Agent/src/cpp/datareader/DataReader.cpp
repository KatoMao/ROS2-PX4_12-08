// Copyright 2018 Proyectos y Sistemas de Mantenimiento SL (eProsima).
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <uxr/agent/datareader/DataReader.hpp>
#include <uxr/agent/participant/Participant.hpp>
#include <uxr/agent/topic/Topic.hpp>
#include <uxr/agent/client/ProxyClient.hpp>
#include <uxr/agent/utils/TokenBucket.hpp>
#include <uxr/agent/logger/Logger.hpp>

#include <cstdint>
#include <vector>
#include <uxr/agent/epoch_time.hpp>
#include <cinttypes>

namespace eprosima {
namespace uxr {

namespace
{

constexpr uint32_t TRANSPORT_ENVELOPE_MAGIC = 0x4C41544E;
constexpr uint32_t TRANSPORT_ENVELOPE_VERSION = 1;
constexpr uint32_t TRANSPORT_ENVELOPE_HEADER_SIZE = 24;

void append_u16_le(std::vector<uint8_t>& buffer, uint16_t value)
{
    for (size_t i = 0; i < 2; ++i) {
        buffer.push_back(static_cast<uint8_t>((value >> (i * 8)) & 0xFF));
    }
}

void append_u32_le(std::vector<uint8_t>& buffer, uint32_t value)
{
    for (size_t i = 0; i < 4; ++i) {
        buffer.push_back(static_cast<uint8_t>((value >> (i * 8)) & 0xFF));
    }
}

void append_u64_le(std::vector<uint8_t>& buffer, uint64_t value)
{
    for (size_t i = 0; i < 8; ++i) {
        buffer.push_back(static_cast<uint8_t>((value >> (i * 8)) & 0xFF));
    }
}

void write_u64_le(std::vector<uint8_t>& buffer, size_t offset, uint64_t value)
{
    for (size_t i = 0; i < 8; ++i) {
        buffer[offset + i] = static_cast<uint8_t>((value >> (i * 8)) & 0xFF);
    }
}

} // namespace

std::unique_ptr<DataReader> DataReader::create(
        const dds::xrce::ObjectId& object_id,
        uint16_t subscriber_id,
        const std::shared_ptr<ProxyClient>& proxy_client,
        const dds::xrce::DATAREADER_Representation& representation)
{
    bool created_entity = false;
    uint16_t raw_object_id = conversion::objectid_to_raw(object_id);

    Middleware& middleware = proxy_client->get_middleware();
    switch (representation.representation()._d())
    {
        case dds::xrce::REPRESENTATION_BY_REFERENCE:
        {
            const std::string& ref = representation.representation().object_reference();
            created_entity =
                middleware.create_datareader_by_ref(raw_object_id, subscriber_id, ref);
            break;
        }
        case dds::xrce::REPRESENTATION_AS_XML_STRING:
        {
            const std::string& xml = representation.representation().xml_string_representation();
            created_entity =
                middleware.create_datareader_by_xml(raw_object_id, subscriber_id, xml);
            break;
        }
        case dds::xrce::REPRESENTATION_IN_BINARY:
        {
            auto rep = representation.representation();
            dds::xrce::OBJK_DataReader_Binary datareader_xrce;

            fastcdr::FastBuffer fastbuffer{reinterpret_cast<char*>(const_cast<uint8_t*>(rep.binary_representation().data())), rep.binary_representation().size()};
            eprosima::fastcdr::Cdr::Endianness endianness = static_cast<eprosima::fastcdr::Cdr::Endianness>(representation.endianness());
            eprosima::fastcdr::Cdr cdr(fastbuffer, endianness);
            datareader_xrce.deserialize(cdr);

            created_entity = proxy_client->get_middleware().create_datareader_by_bin(raw_object_id, subscriber_id, datareader_xrce);
            break;
        }
        default:
            break;
    }

    return (created_entity ? std::unique_ptr<DataReader>(new DataReader(object_id, proxy_client)) : nullptr);
}

DataReader::DataReader(
        const dds::xrce::ObjectId& object_id,
        const std::shared_ptr<ProxyClient>& proxy_client)
    : XRCEObject{object_id}
    , proxy_client_{proxy_client}
    , agent_receive_time_{0}
    , reader_{}
{}

DataReader::~DataReader() noexcept
{
    reader_.stop_reading();
    proxy_client_->get_middleware().delete_datareader(get_raw_id());
}

bool DataReader::matched(
        const dds::xrce::ObjectVariant& new_object_rep) const
{
    /* Check ObjectKind. */
    if ((get_id().at(1) & 0x0F) != new_object_rep._d())
    {
        return false;
    }

    bool rv = false;
    switch (new_object_rep.data_reader().representation()._d())
    {
        case dds::xrce::REPRESENTATION_BY_REFERENCE:
        {
            const std::string& ref = new_object_rep.data_reader().representation().object_reference();
            rv = proxy_client_->get_middleware().matched_datareader_from_ref(get_raw_id(), ref);
            break;
        }
        case dds::xrce::REPRESENTATION_AS_XML_STRING:
        {
            const std::string& xml = new_object_rep.data_reader().representation().xml_string_representation();
            rv = proxy_client_->get_middleware().matched_datareader_from_xml(get_raw_id(), xml);
            break;
        }
        case dds::xrce::REPRESENTATION_IN_BINARY:
        {
            auto rep = new_object_rep.data_reader().representation();
            dds::xrce::OBJK_DataReader_Binary datareader_xrce;

            fastcdr::FastBuffer fastbuffer{reinterpret_cast<char*>(const_cast<uint8_t*>(rep.binary_representation().data())), rep.binary_representation().size()};
            eprosima::fastcdr::Cdr::Endianness endianness = static_cast<eprosima::fastcdr::Cdr::Endianness>(new_object_rep.endianness());
            eprosima::fastcdr::Cdr cdr(fastbuffer, endianness);
            datareader_xrce.deserialize(cdr);

            rv = proxy_client_->get_middleware().matched_datareader_from_bin(get_raw_id(), datareader_xrce);
            break;
        }
        default:
            break;
    }
    return rv;
}

bool DataReader::read(
        const dds::xrce::READ_DATA_Payload& read_data,
        Reader<bool>::WriteFn write_fn,
        WriteFnArgs& write_args)
{
    dds::xrce::DataDeliveryControl delivery_control;
    if (read_data.read_specification().has_delivery_control())
    {
        delivery_control = read_data.read_specification().delivery_control();
    }
    else
    {
        delivery_control.max_elapsed_time(0);
        delivery_control.max_bytes_per_second(0);
        delivery_control.max_samples(1);
    }

    /* TODO (julianbermudez): implement different data formats.
    switch (read_data.read_specification().data_format())
    {
        case dds::xrce::FORMAT_DATA:
            break;
        case dds::xrce::FORMAT_SAMPLE:
            break;
        case dds::xrce::FORMAT_DATA_SEQ:
            break;
        case dds::xrce::FORMAT_SAMPLE_SEQ:
            break;
        case dds::xrce::FORMAT_PACKED_SAMPLES:
            break;
        default:
            break;
    }
    */

    write_args.client = proxy_client_;

    using namespace std::placeholders;

    // 元のwrite_fnをラップする
    Reader<bool>::WriteFn envelope_write_fn =
        [this, write_fn](
            const WriteFnArgs& args,
            const std::vector<uint8_t>& data,
            std::chrono::milliseconds timeout) -> bool
    {
        std::vector<uint8_t> enveloped_data;

        enveloped_data.reserve(
            TRANSPORT_ENVELOPE_HEADER_SIZE + data.size());

        // Magic
        append_u32_le(enveloped_data, TRANSPORT_ENVELOPE_MAGIC);

        // Version
        append_u16_le(enveloped_data, TRANSPORT_ENVELOPE_VERSION);

        // Header size
        append_u16_le(enveloped_data, TRANSPORT_ENVELOPE_HEADER_SIZE);

        // Agent receive time
        append_u64_le(enveloped_data, agent_receive_time_);

        // Agent publish time (temporary value)
        append_u64_le(enveloped_data, 0);

        // Original CDR payload
        enveloped_data.insert(
            enveloped_data.end(),
            data.begin(),
            data.end());

        // XRCE DATAを渡す直前の時刻を取得
        const uint64_t agent_publish_time = agent_steady_clock_ns();

        // Header offset 16にpublish timeを書き込む
        write_u64_le(
            enveloped_data,
            16,
            agent_publish_time);

        // 元のwrite_fnを呼び出す
        const bool result = write_fn(args, enveloped_data, timeout);

        // Envelopeの内容を確認するログ
        std::printf(
            "[TRANSPORT ENVELOPE(ROS2->PX4)] "
            "original_size=%zu, "
            "enveloped_size=%zu, "
            "receive_time=%" PRIu64 ", "
            "publish_time=%" PRIu64 ", "
            "header=",
            data.size(),
            enveloped_data.size(),
            agent_receive_time_,
            agent_publish_time
        );

        for (size_t i = 0; i < TRANSPORT_ENVELOPE_HEADER_SIZE; ++i)
        {
            std::printf("%02X ", static_cast<unsigned int>(enveloped_data[i]));
        }

        std::printf("\n");

        return result;
    };

    return (reader_.stop_reading() &&
            reader_.start_reading(delivery_control, std::bind(&DataReader::read_fn, this, _1, _2, _3, _4), false, envelope_write_fn, write_args));
}

bool DataReader::read_fn(
        bool,
        std::vector<uint8_t>& data,
        uint64_t& agent_receive_time,
        std::chrono::milliseconds timeout)
{
    bool rv = false;
    if (proxy_client_->get_middleware().read_data(get_raw_id(), data, timeout, agent_receive_time))
    {
        //Envelope生成側で参照するメンバに保存
		agent_receive_time_ = agent_receive_time;

        UXR_AGENT_LOG_MESSAGE(
            UXR_DECORATE_YELLOW("[==>> DDS <<==]"),
            get_raw_id(),
            data.data(),
            data.size());
        rv = true;
    }
    return rv;
}

} // namespace uxr
} // namespace eprosima
