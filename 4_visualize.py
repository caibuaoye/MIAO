import matplotlib
matplotlib.use('TkAgg')
import matplotlib.pyplot as plt
import clickhouse_connect
import pandas as pd
import os
from dotenv import load_dotenv

load_dotenv()

# 连接配置
client = clickhouse_connect.get_client(
    host='cc-bp1x22hcbrhc778f1.public.clickhouse.ads.aliyuncs.com', port=8123, username='root', password=os.getenv("CLICKHOUSE_PASSWORD")
)

# 1. 数据拉取与清洗预处理
df = client.query_df("SELECT date, category_id, weighted_avg_price FROM dws_price_index ORDER BY date")
df['date'] = pd.to_datetime(df['date'])

# 2. Pivot 与 线性插值补全 (确保折线连续)
pivot_df = df.pivot(index='date', columns='category_id', values='weighted_avg_price')
all_dates = pd.date_range(start='2026-06-01', end='2026-06-30')
pivot_df = pivot_df.reindex(all_dates).interpolate(method='linear')

# 3. CPI 指数化：(当日均价 / 第一天均价) * 100
cpi_df = (pivot_df / pivot_df.iloc[0]) * 100

# 4. 绘图配置
plt.rcParams['font.sans-serif'] = ['SimHei']
plt.rcParams['axes.unicode_minus'] = False
plt.figure(figsize=(12, 6))

cpi_df.plot(marker='o', linewidth=2, markersize=4, ax=plt.gca())

plt.axhline(100, color='red', linestyle='--', alpha=0.5, label='基准线 (100)')
plt.title('电商类目消费者价格指数 (CPI) 走势分析', fontsize=16)
plt.xlabel('日期', fontsize=12)
plt.ylabel('CPI 指数 (基期=100)', fontsize=12)
plt.grid(True, linestyle='--', alpha=0.3)
plt.legend()
plt.tight_layout()

plt.savefig('cpi_trend.png')
plt.show()
print("✅ CPI 分析图表生成完毕！")