# app.py

from flask import Flask, render_template, jsonify, make_response
import mysql.connector
import matplotlib

matplotlib.use('Agg')  # 使用非GUI后端，防止在服务器环境下报错
from io import BytesIO
import base64
from datetime import datetime
import matplotlib.pyplot as plt

# --- 全局配置 ---
plt.rcParams['font.sans-serif'] = ['SimHei']
plt.rcParams['axes.unicode_minus'] = False

app = Flask(__name__)


# --- 数据库连接函数 ---
def get_db_connection():
    """创建并返回一个MySQL连接"""
    try:
        connection = mysql.connector.connect(
            host="192.168.121.134",
            user="root",
            password="123456",
            database="sparkdb",
            charset='utf8'
        )
        return connection
    except Exception as e:
        print(f"数据库连接失败: {e}")
        return None


# --- 辅助函数：生成图表 ---
def generate_chart_image(keywords, counts):
    """根据关键词和计数生成图表的Base64编码"""
    plt.figure(figsize=(12, 7))
    bars = plt.barh(keywords, counts, color='skyblue')
    plt.xlabel('搜索次数', fontsize=12)
    plt.title('实时热词排名 (Top 10)', fontsize=16)
    plt.gca().invert_yaxis()

    for bar in bars:
        width = bar.get_width()
        plt.text(width + max(counts) * 0.01, bar.get_y() + bar.get_height() / 2, f'{int(width)}',
                 ha='left', va='center')

    img = BytesIO()
    plt.savefig(img, format='png', bbox_inches='tight')
    img.seek(0)
    chart_url = base64.b64encode(img.getvalue()).decode('utf8')
    plt.close()
    return chart_url


# --- 路由和视图函数 ---

@app.route('/')
def index():
    """主页，用于初次渲染"""
    conn = get_db_connection()
    if conn is None:
        return "无法连接到数据库", 500

    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT keyword, count, updatetime FROM hotkeywords ORDER BY count DESC LIMIT 10")
    hot_words = cursor.fetchall()
    cursor.close()
    conn.close()

    keywords = [word['keyword'] for word in hot_words]
    counts = [word['count'] for word in hot_words]

    # 首次加载时也生成图表
    chart_url = generate_chart_image(keywords, counts)

    now = datetime.now()
    # 添加缓存控制头，确保浏览器不缓存页面
    response = make_response(render_template('index.html',
                                             hot_words=hot_words,
                                             chart_url=chart_url,
                                             update_time=now.strftime('%Y-%m-%d %H:%M:%S'),
                                             now=now))
    response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate'
    response.headers['Pragma'] = 'no-cache'
    response.headers['Expires'] = '0'
    return response


@app.route('/api/refresh-data')
def api_refresh_data():
    """
    API路由，提供JSON格式的当前热词数据和图表，用于AJAX刷新
    """
    conn = get_db_connection()
    if conn is None:
        return jsonify({"error": "无法连接到数据库"}), 500

    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT keyword, count, updatetime FROM hotkeywords ORDER BY count DESC LIMIT 10")
    hot_words = cursor.fetchall()
    cursor.close()
    conn.close()

    if not hot_words:
        return jsonify({
            "data": [],
            "chart_url": "",
            "last_updated": datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        })

    keywords = [word['keyword'] for word in hot_words]
    counts = [word['count'] for word in hot_words]

    # 生成新的图表
    new_chart_url = generate_chart_image(keywords, counts)

    return jsonify({
        "data": hot_words,
        "chart_url": new_chart_url,
        "last_updated": datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    })


# (保留您原有的其他API路由，它们不会影响新功能)
@app.route('/api/hot-words')
def api_hot_words():
    conn = get_db_connection()
    if conn is None:
        return jsonify({"error": "无法连接到数据库"}), 500
    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT keyword, count, updatetime FROM hotkeywords ORDER BY count DESC")
    hot_words = cursor.fetchall()
    cursor.close()
    conn.close()
    return jsonify({
        "data": hot_words,
        "last_updated": datetime.now().isoformat()
    })
@app.route('/api/hot-words-history')
def api_hot_words_history():
    return jsonify({
        "message": "当前数据表只保存最新快照，无法提供历史数据。要启用此功能，请修改Spark应用以将数据追加到历史表。",
        "data": {},
        "last_updated": datetime.now().isoformat()
    })
# --- 主程序入口 ---
if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
