#!/usr/bin/env python3

import csv
import os
from datetime import datetime

import rclpy
from rclpy.node import Node

from mavros_msgs.msg import TimesyncStatus


class TimesyncLogger(Node):

    def __init__(self):
        super().__init__("timesync_logger")

        # パラメータ
        self.declare_parameter("topic_name", "/timesync_status")
        self.declare_parameter("log_period", 1.0)
        self.declare_parameter("output_directory", ".")

        topic = self.get_parameter("topic_name").value
        period = self.get_parameter("log_period").value
        out_dir = self.get_parameter("output_directory").value

        os.makedirs(out_dir, exist_ok=True)

        filename = datetime.now().strftime("timesync_%Y%m%d_%H%M%S.csv")
        self.filepath = os.path.join(out_dir, filename)

        self.subscription = self.create_subscription(
            TimesyncStatus,
            topic,
            self.callback,
            10
        )

        self.latest_msg = None

        self.csv_file = open(self.filepath, "w", newline="")
        self.writer = csv.writer(self.csv_file)

        self.writer.writerow([
            "pc_time",
            "stamp_sec",
            "stamp_nanosec",
            "remote_timestamp_ns",
            "observed_offset_ns",
            "estimated_offset_ns",
            "round_trip_time_ms"
        ])

        self.timer = self.create_timer(period, self.timer_callback)

        self.get_logger().info(f"Logging to {self.filepath}")

    def callback(self, msg):
        self.latest_msg = msg

    def timer_callback(self):

        if self.latest_msg is None:
            return

        msg = self.latest_msg

        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")

        self.writer.writerow([
            now,
            msg.header.stamp.sec,
            msg.header.stamp.nanosec,
            msg.remote_timestamp_ns,
            msg.observed_offset_ns,
            msg.estimated_offset_ns,
            msg.round_trip_time_ms
        ])

        self.csv_file.flush()

    def destroy_node(self):
        self.csv_file.close()
        super().destroy_node()


def main(args=None):

    rclpy.init(args=args)

    node = TimesyncLogger()

    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass

    node.destroy_node()
    rclpy.shutdown()


if __name__ == "__main__":
    main()