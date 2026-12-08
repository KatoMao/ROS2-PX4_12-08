import rclpy

from rclpy.node import Node

from px4_msgs.msg import TimesyncStatus

from rclpy.qos import QoSProfile
from rclpy.qos import ReliabilityPolicy
from rclpy.qos import HistoryPolicy

class TimesyncStatusSubscriber(Node):

    def __init__(self):

        super().__init__('timesync_status_subscriber')

        qos_profile = QoSProfile(
            reliability=ReliabilityPolicy.BEST_EFFORT,
            history=HistoryPolicy.KEEP_LAST,
            depth=10
        )

        self.latest_msg = None

        self.tsync_sub = self.create_subscription(
            TimesyncStatus,
            '/fmu/out/timesync_status',
            self.tsync_callback,
            qos_profile
        )

        self.timer = self.create_timer(
            1,
            self.timer_callback
        )

        self.get_logger().info(
            'TimesyncStatus subscriber started (1 Hz logging)'
        )

    def tsync_callback(self, msg):
        self.latest_msg = msg

    def timer_callback(self):

        if self.latest_msg is None:
            self.get_logger().warn(
                'Waiting for TimesyncStatus...'
            )
            return

        msg = self.latest_msg

        self.get_logger().info(
            f'round_trip_time = {msg.round_trip_time} us '
            f'observed_offset = {msg.observed_offset} us '
            f'estimated_offset = {msg.estimated_offset} us '        
            f'clock_skew = {msg.clock_skew} us '
            f'deviation = {msg.deviation} us '
            f'sequence = {msg.sequence} us '
        )

        with open('pixhawk_timesync_check.txt', mode='a') as f:
            f.write(f'{msg.round_trip_time}, {msg.observed_offset}, {msg.estimated_offset}, {msg.clock_skew}, {msg.deviation}, {msg.sequence}, {msg.client_transmit}, {msg.agent_receive}, {msg.agent_transmit}, {msg.client_receive}, {msg.before_client_transmit}, {msg.before_serialize}, {msg.after_serialize}, {msg.before_send}, {msg.after_send}, {msg.receive_entry}\n')
        """
        with open('/mnt/c/Users/m2004/Documents/pixhawk_timesync_check.txt', mode='a') as f:
            f.write(f'{msg.client_receive}, {msg.agent_transmit}, {msg.agent_receive}, {msg.client_transmit}, {msg.round_trip_time}, {msg.deviation}, {msg.sequence}, {msg.before_serialize}, {msg.after_serialize}, {msg.before_send}, {msg.after_send}, {msg.receive_entry}, {msg.before_serialize - msg.client_transmit}, {msg.after_serialize - msg.before_serialize}\n')
        """

def main(args=None):

    rclpy.init(args=args)

    node = TimesyncStatusSubscriber()

    rclpy.spin(node)

    node.destroy_node()

    rclpy.shutdown()

if __name__ == "__main__":
    main()
