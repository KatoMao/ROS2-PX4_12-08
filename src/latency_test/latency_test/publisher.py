import rclpy

from rclpy.node import Node

from px4_msgs.msg import LatencyTest
from px4_msgs.msg import LatencyTestReply
from px4_msgs.msg import AgentTimeReply

from rclpy.qos import QoSProfile
from rclpy.qos import ReliabilityPolicy
from rclpy.qos import HistoryPolicy

import time
import struct

from rclpy.serialization import deserialize_message

LATENCY_REPLY_ENVELOPE_MAGIC = 0x4C41544E
LATENCY_REPLY_ENVELOPE_VERSION = 1
LATENCY_REPLY_ENVELOPE_SIZE = 24

class LatencyPublisher(Node):

    def __init__(self):

        super().__init__('latency_publisher')

        self.offset_us = None
        self.agent_time_reply_data = {}
        self.latency_test_reply_data = {}

        qos_profile = QoSProfile(
            reliability=ReliabilityPolicy.BEST_EFFORT,
            history=HistoryPolicy.KEEP_LAST,
            depth=1
        )

        self.publisher = self.create_publisher(
            LatencyTest,
            '/fmu/in/latency_test',
            qos_profile
        )

        self.reply_sub = self.create_subscription(
            LatencyTestReply,
            '/fmu/out/latency_test_reply',
            self.reply_callback,
            qos_profile
        )

        self.agent_time_reply_sub = self.create_subscription(
            AgentTimeReply,
            '/fmu/out/agent_time_reply',
            self.agent_time_reply_callback,
            qos_profile
        )

        self.timer = self.create_timer(
            0.5,
            self.timer_callback)

    def reply_callback(self, msg):

        ros_receive_time = (
            time.monotonic_ns() // 1000 #time.time_ns() // 1000 #self.get_clock().now().nanoseconds // 1000
        )

        sequence = msg.sequence

        self.latency_test_reply_data[sequence] = {
            'msg': msg,
            'ros_receive_time': ros_receive_time
        }

        self.process_latency_data(sequence)

    def agent_time_reply_callback(self, msg):

        self.agent_time_reply_data[msg.sequence] = {
            'agent_time_reply_receive_us':
                msg.agent_time_reply_receive // 1000,

            'agent_time_reply_publish_us':
                msg.agent_time_reply_publish // 1000
        }

        self.process_latency_data(msg.sequence)

    def timer_callback(self):

        msg = LatencyTest()

        msg.timestamp = time.time_ns() // 1000
        msg.ros_send_time = time.monotonic_ns() // 1000 #time.time_ns() //1000 # self.get_clock().now().nanoseconds // 1000

        self.publisher.publish(msg)

    def process_latency_data(self, sequence):

        if (sequence not in self.agent_time_reply_data or sequence not in self.latency_test_reply_data):

            return
        
        agent_data = self.agent_time_reply_data[sequence]
        agent_time_reply_receive_us = agent_data['agent_time_reply_receive_us']
        agent_time_reply_publish_us = agent_data['agent_time_reply_publish_us']

        latency_data = self.latency_test_reply_data[sequence]
        msg = latency_data['msg']
        ros_receive_time = latency_data['ros_receive_time']

        agent_time_receive_us = msg.agent_time_receive // 1000
        agent_time_publish_us = msg.agent_time_publish // 1000
        client_time_receive_epoch = msg.client_time_receive - msg.estimated_offset_in_client_receive
        client_time_publish_epoch = msg.client_time_publish - msg.estimated_offset_in_client_publish
        px4_receive_time_epoch = msg.px4_receive_time - msg.estimated_offset_in_px4_receive
        px4_publish_time_epoch = msg.px4_publish_time - msg.estimated_offset_in_px4_publish
        client_time_reply_receive_epoch = msg.client_time_reply_receive - msg.estimated_offset_in_client_reply_receive
        client_time_reply_publish_epoch = msg.client_time_reply_publish - msg.estimated_offset_in_client_reply_publish

        rtt_us = ros_receive_time - msg.ros_send_time
        ros_to_px4_us = px4_receive_time_epoch - msg.ros_send_time
        px4_to_ros_us = ros_receive_time - px4_publish_time_epoch
        ros_to_agent_us = agent_time_receive_us - msg.ros_send_time
        agent_processing_us = agent_time_publish_us - agent_time_receive_us
        agent_to_client_us = client_time_receive_epoch - agent_time_publish_us
        client_processing_us = msg.client_time_publish - msg.client_time_receive
        client_to_px4_us = msg.px4_receive_time - msg.client_time_publish
        px4_processing_us = msg.px4_publish_time - msg.px4_receive_time
        px4_to_client_us = msg.client_time_reply_receive - msg.px4_publish_time
        client_processing_reply_us = msg.client_time_reply_publish - msg.client_time_reply_receive
        client_to_agent_us = agent_time_reply_receive_us - client_time_reply_publish_epoch
        agent_processing_reply_us = agent_time_reply_publish_us - agent_time_reply_receive_us
        agent_to_ros_us = ros_receive_time - agent_time_reply_publish_us
        agent_client_estimated = (rtt_us - (ros_to_agent_us + agent_processing_us + client_processing_us + client_to_px4_us + px4_processing_us + px4_to_client_us + client_processing_reply_us + agent_processing_reply_us + agent_to_ros_us)) / 2

        self.get_logger().info(
            f'NUM = {sequence} '
            f'ROS2pub = {msg.ros_send_time} us '
            f'Agentrec = {agent_time_receive_us} us '
            f'Agentpub = {agent_time_publish_us} us '
            f'Clientrec = {client_time_receive_epoch} us '
            f'Clientpub = {client_time_publish_epoch} us '
            f'PX4rec = {px4_receive_time_epoch} us '
            f'PX4pub = {px4_publish_time_epoch} us '
            f'ClientReplyrec = {client_time_reply_receive_epoch} us '
            f'ClientReplypub = {client_time_reply_publish_epoch} us '
            f'AgentReplyrec = {agent_time_reply_receive_us} us '
            f'AgentReplypub = {agent_time_reply_publish_us} us '
            f'ROS2rec = {ros_receive_time} us '
            f'offset_client_rec = {msg.estimated_offset_in_client_receive} us '
            f'offset_client_pub = {msg.estimated_offset_in_client_publish} us '
            f'offset_px4_rec = {msg.estimated_offset_in_px4_receive} us '
            f'offset_px4_pub = {msg.estimated_offset_in_px4_publish} us '
            f'offset_client_reply_rec = {msg.estimated_offset_in_client_reply_receive} us '
            f'offset_client_reply_pub = {msg.estimated_offset_in_client_reply_publish} us '
            f'deviation = {msg.deviation_in_client_receive} us '
            f'sequence = {msg.sequence_in_client_receive} '
            f'ROS2->PX4 = {ros_to_px4_us} us '
            f'PX4->ROS2 = {px4_to_ros_us} us '
            f'RTT = {rtt_us} us'
            f"ROS2->Agent = {ros_to_agent_us} us "
            f"AgentProcess = {agent_processing_us} us "
            f"Agent->Client = {agent_to_client_us} us "
            f"ClientProcess = {client_processing_us} us "
            f"Client->PX4 = {client_to_px4_us} us "
            f"PX4Process = {px4_processing_us} us "
            f"PX4->Client = {px4_to_client_us} us "
            f"ClientProcessRep = {client_processing_reply_us} us "
            f"Client->Agent = {client_to_agent_us} us "
            f"AgentProcessRep = {agent_processing_reply_us} us "
            f"Agent->ROS2 = {agent_to_ros_us} us "
            f"Agent-Client(Est) = {agent_client_estimated} us"
        )

        with open('pixhawk_latency_check.txt', mode='a') as f:
            f.write(f'{ros_to_agent_us}, {agent_processing_us}, {agent_to_client_us}, {client_processing_us}, {client_to_px4_us}, {px4_processing_us}, {px4_to_client_us}, {client_processing_reply_us}, {client_to_agent_us}, {agent_processing_reply_us}, {agent_to_ros_us}, {agent_client_estimated}, {rtt_us}\n')

        del self.agent_time_reply_data[sequence]
        del self.latency_test_reply_data[sequence]

def main(args=None):

    rclpy.init(args=args)

    node = LatencyPublisher()

    rclpy.spin(node)

    node.destroy_node()

    rclpy.shutdown()

if __name__ == "__main__":
    main()
