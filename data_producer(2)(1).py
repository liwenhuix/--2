# 导入所需的库
from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime, timedelta
import logging
import sys

# --- 新增：导入 KafkaAdminClient 用于管理主题 ---
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

# 配置日志
logging.basicConfig(level=logging.INFO)

# --- 1. 基础配置 ---
# Kafka 集群地址
BOOTSTRAP_SERVERS = ['192.168.121.134:9092', '192.168.121.135:9092']

# --- 新增：定义要操作的 topic 名称 ---
TOPIC_RAW_DATA = 'user_behaviors'
TOPIC_PROCESSED_DATA = 'processed_user_behaviors'

# --- 2. 模拟数据生成配置 ---
NUM_USERS = 100  # 模拟用户数量
NUM_ITEMS = 100  # 模拟商品/内容数量

# 生成用户ID列表
USER_IDS = [f'user_{i}' for i in range(1, NUM_USERS + 1)]
# 生成商品/内容ID列表
ITEM_IDS = [f'item_{i}' for i in range(1, NUM_ITEMS + 1)]

# 定义关键词列表
KEYWORDS = [
    '手机', '笔记本', '耳机', '平板', '智能手表', '旅游', '机票', '火车票',
    '电影', '电视剧', '综艺', '新闻', '天气', '美食', '健身', '运动鞋',
    '化妆品', '护肤品', '小说', '音乐', '摄影', '教育培训', '编程课程', '招聘',
    '股票', '基金', '理财', '优惠券', '打折', '外卖', '家居', '家具', '家电',
    '汽车', '二手车', '宠物', '宠物用品', '学习', '考研', '留学', '签证',
    '四六级', '计算机', '就业', '蜜雪冰城', '奶茶', '减肥', '打卡', '阅兵', '汉语言文学',
    '短剧', '雅思培训', '高考作文题目 2025', '教师资格证考试大纲', '测评', '拍照技巧',
    '心理学', '乐高', '书法', '电影推荐', '剧情解析', '演唱会', '嘉宾名单', '动漫', '汉服',
    '牡丹', '打工人', '周一综合征', '平价', '口红', '显瘦', 'PPT', 'Java后端开发',
    'HTML网页制作', 'UI设计', '直播', '算法推荐', '互联网', '新能源汽车', '面试', '国家线',
]

# 定义用户行为列表
ACTIONS = ['click', 'browse', 'stay']

# --- 3. 定义清空 Kafka Topic 的函数 ---
def clear_kafka_topics(admin_client, topic_names):
    """
    通过删除并重新创建主题来清空其数据。
    """
    for topic_name in topic_names:
        try:
            print(f"正在尝试删除主题: {topic_name}...")
            admin_client.delete_topics([topic_name])
            print(f"主题 {topic_name} 删除成功。")
        except UnknownTopicOrPartitionError:
            print(f"主题 {topic_name} 不存在，无需删除。")
        except Exception as e:
            print(f"删除主题 {topic_name} 时发生错误: {e}")

        time.sleep(0.5)

        try:
            print(f"正在尝试重新创建主题: {topic_name}...")
            new_topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)
            admin_client.create_topics([new_topic])
            print(f"主题 {topic_name} 创建成功。")
        except TopicAlreadyExistsError:
            print(f"主题 {topic_name} 已存在，可能是删除后尚未完全生效。")
        except Exception as e:
            print(f"创建主题 {topic_name} 时发生错误: {e}")

# --- 4. 主程序逻辑 ---
if __name__ == "__main__":
    # --- 步骤 A: 清空历史数据 ---
    admin_client = None
    try:
        print("--- 初始化：准备清空 Kafka 主题 ---")
        admin_client = KafkaAdminClient(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            client_id='data-producer-admin-client'
        )
        clear_kafka_topics(admin_client, [TOPIC_RAW_DATA, TOPIC_PROCESSED_DATA])
        print("--- 初始化完成：历史数据已清空 ---")
    except Exception as e:
        print(f"初始化阶段发生严重错误: {e}")
        sys.exit(1)
    finally:
        if admin_client:
            admin_client.close()

    # --- 步骤 B: 创建 Kafka 生产者并发送新数据 ---
    producer = None
    try:
        print("\n--- 数据生成阶段：开始向 Kafka 发送模拟数据... Ctrl+C 可停止 ---")
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            value_serializer=lambda m: json.dumps(m, ensure_ascii=False).encode('utf-8')
        )

        while True:
            # 随机生成一条模拟数据
            user_id = random.choice(USER_IDS)
            item_id = random.choice(ITEM_IDS)
            keyword = random.choice(KEYWORDS)
            action = random.choice(ACTIONS)

            # 生成一个随机的时间戳 (当前时间前后1分钟)
            current_time = datetime.now()
            random_seconds = random.randint(-60, 60)  # 改为1分钟范围
            timestamp = current_time + timedelta(seconds=random_seconds)
            timestamp_str = timestamp.strftime('%Y/%m/%d %H:%M:%S')

            # 生成停留时长 (秒)
            stay_seconds = random.randint(10, 300)

            # 构建消息体
            message = {
                'userid': user_id,
                'itemid': item_id,
                'keyword': keyword,
                'action': action,
                'timestamp': timestamp_str,
                'duration': stay_seconds
            }

            # --- 修改：降低发送概率 ---
            if random.random() < 0.2:  # 20% 概率发送（原来50%）
                producer.send(TOPIC_RAW_DATA, value=message)
                print("Sent:", message)

            # --- 修改：增加发送间隔 ---
            sleep_time = random.uniform(1.0, 3.0)  # 随机间隔 1~3 秒（原来0.1~1.0）
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        print("\n--- 用户中断：停止发送数据 ---")
    except Exception as e:
        print(f"\n--- 发生未知错误: {e} ---")
    finally:
        if producer:
            print("关闭 Kafka Producer...")
            producer.close()
            print("Kafka Producer 已关闭。")
