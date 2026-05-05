# 导入所需的库
from kafka import KafkaConsumer, KafkaProducer
import json
import logging
from datetime import datetime

# 配置日志，以便清晰地看到处理过程和错误
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# --- 1. 基础配置 ---
# Kafka 集群地址，必须与 data_producer.py 中的一致
BOOTSTRAP_SERVERS = ['192.168.121.134:9092', '192.168.121.135:9092']

# 定义输入和输出的 Topic 名称
TOPIC_RAW_DATA = 'user_behaviors'
TOPIC_PROCESSED_DATA = 'processed_user_behaviors'


# --- 2. 核心数据处理函数 ---
def preprocess_message(raw_message):
    try:
        user_id = raw_message.get('userid')
        item_id = raw_message.get('itemid')
        keyword = raw_message.get('keyword')
        action = raw_message.get('action')
        timestamp_str = raw_message.get('timestamp')
        duration = raw_message.get('duration')
        # 2. 数据校验（关键字段是否存在）
        if not all([user_id, item_id, timestamp_str, action]):
            logging.warning(f"消息缺少关键字段，将被丢弃: {raw_message}")
            return None
        # 3. 时间格式转换 (从 'YYYY/MM/DD HH:MM:SS' 转换为标准格式)
        try:
            dt_object = datetime.strptime(timestamp_str, '%Y/%m/%d %H:%M:%S')
            processed_timestamp = dt_object.strftime('%Y-%m-%dT%H:%M:%S')
        except ValueError:
            logging.warning(f"时间格式错误，将被丢弃: {timestamp_str} 在消息 {raw_message} 中")
            return None
        # 4. 构建处理后的消息体
        processed_message = {
            'user_id': user_id,
            'item_id': item_id,
            'keyword': keyword,
            'action_type': action,  # 可以重命名字段使其更规范
            'event_time': processed_timestamp,
            'duration_seconds': int(duration) if duration else 0
        }

        return processed_message

    except Exception as e:
        # 捕获所有其他预料之外的错误
        None


# --- 3. 主程序逻辑 ---
if __name__ == "__main__":
    consumer = None
    producer = None
    try:
        logging.info("启动数据预处理器...")

        # --- 创建 Kafka 消费者 ---
        # 关键修改点 1: 使用手动提交 offset
        consumer = KafkaConsumer(
            TOPIC_RAW_DATA,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',  # 从最早的消息开始消费
            group_id='preprocessor-group',  # 消费者组ID
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            # --- 核心配置 ---
            enable_auto_commit=False  # 禁用自动提交，改为手动提交
        )

        # --- 创建 Kafka 生产者 ---
        # 关键修改点 2: 简化生产者配置，避免触发内部bug
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda m: json.dumps(m, ensure_ascii=False).encode('utf-8'),
            # --- 核心配置 ---
            acks=1,  # 只需要 leader 确认即可，加快发送速度，减少内部队列压力
            retries=0,  # 不重试，如果发送失败，直接记录错误并跳过
            max_in_flight_requests_per_connection=1  # 强制顺序发送，这是规避bug的关键！
        )

        logging.info("预处理器已启动，开始消费和处理数据...")

        for message in consumer:
            raw_data = message.value
            logging.info(f"从 Topic '{TOPIC_RAW_DATA}' 收到原始数据: {raw_data}")

            # 调用处理函数
            processed_data = preprocess_message(raw_data)

            if processed_data:
                # 如果处理成功，发送到新的 Topic
                try:
                    # 关键修改点 3: 使用 .get() 同步发送，并设置超时
                    future = producer.send(TOPIC_PROCESSED_DATA, value=processed_data)
                    # 等待发送结果，最多等待10秒
                    record_metadata = future.get(timeout=10)

                    logging.info(f"成功发送处理后的数据到 Topic '{TOPIC_PROCESSED_DATA}' | "
                                 f"Partition: {record_metadata.partition} | Offset: {record_metadata.offset}")

                    # 关键修改点 4: 只有在成功发送后，才手动提交消费位移
                    consumer.commit()
                    logging.info("消费位移已手动提交。")

                except Exception as e:
                    # 如果发送失败，记录错误，但不提交位移
                    logging.error(f"发送处理后的数据到 Kafka 失败: {e}。处理后的数据: {processed_data}")
                    # 不提交位移，这样程序重启后可以重新处理这条消息
            else:
                # 如果 preprocess_message 返回 None（说明数据无效）
                logging.warning("数据无效，已跳过。")
                # 我们选择手动提交无效消息的位移，因为它已经被“处理”了（即被判定为无效）
                # 防止它被反复消费和记录警告
                consumer.commit()

    except KeyboardInterrupt:
        logging.info("用户中断，正在关闭预处理器...")
    except Exception as e:
        logging.error(f"预处理器发生严重错误: {e}", exc_info=True)
    finally:
        # 确保资源被正确关闭
        if producer:
            producer.close()
            logging.info("Kafka Producer 已关闭。")
        if consumer:
            consumer.close()
            logging.info("Kafka Consumer 已关闭。")
        logging.info("预处理器已停止。")

