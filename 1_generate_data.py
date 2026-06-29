import numpy as np
import pandas as pd
from datetime import datetime, timedelta
import random
import os

print("🚀 开始初始化千万级电商模拟数据生成器...")

# ==========================================
# 1. 扩容维度数据：生成更丰富的分类与商品
# ==========================================
# 我们保留你原本的三大类，但扩充子类目和商品数量
categories = pd.DataFrame({
    'category_id': ['C01', 'C02', 'C03'],
    'category_name': ['手机数码', '电脑办公', '家用电器']
})
categories.to_csv('category.csv', index=False)

# 生成 1000 个商品 (模拟真实的电商商品库)
print("正在生成商品维度表 (1000 个商品)...")
product_data = []
base_prices = {}
for i in range(1, 1001):
    pid = f'P{i:04d}'
    # 随机分配分类
    cid = random.choice(['C01', 'C02', 'C03'])

    # 根据分类设定合理的基准价范围
    if cid == 'C01':
        base_p = random.randint(1000, 9000)
        pname = f"数码产品_{i}"
    elif cid == 'C02':
        base_p = random.randint(3000, 15000)
        pname = f"电脑整机_{i}"
    else:
        base_p = random.randint(500, 5000)
        pname = f"智能家电_{i}"

    product_data.append([pid, cid, pname])
    base_prices[pid] = base_p

products = pd.DataFrame(product_data, columns=['product_id', 'category_id', 'product_name'])
products.to_csv('product.csv', index=False)
print("✅ 商品维度表生成完毕。")

# ==========================================
# 2. 核心：生成海量交易流水记录 (几百MB级别)
# ==========================================
start_date = datetime(2026, 6, 1)
days_to_generate = 30
target_file = 'price.csv'

# 如果文件存在，先删除，防止追加导致数据错乱
if os.path.exists(target_file):
    os.remove(target_file)

# 写入 CSV 的表头
with open(target_file, 'w', encoding='utf-8') as f:
    f.write("date,product_id,price,sales\n")

print(f"🚀 准备生成 {days_to_generate} 天的逐笔交易明细 (预计数据量 200MB - 500MB)...")

total_records = 0
chunk_size = 500000  # 每次在内存中积累 50 万条就写入一次硬盘

# 我们将所有日期的所有商品打乱，生成真实的随机订单流
chunk_data = []

for day_offset in range(days_to_generate):
    current_date = (start_date + timedelta(days=day_offset)).strftime('%Y-%m-%d')

    # 每天生成 5万 到 8万 笔交易流水 (这样 30 天大约是 150万 - 240万 条记录)
    daily_orders = random.randint(50000, 80000)

    for _ in range(daily_orders):
        # 随机抽取一个商品被购买
        pid = random.choice(list(base_prices.keys()))
        base_p = base_prices[pid]

        # 价格波动极小 (控制 CPI 平稳)
        price = np.random.normal(loc=base_p, scale=base_p * 0.005)

        # 每笔订单的购买数量 (大多数人买 1 件，少数人买多件)
        sales = int(np.random.choice([1, 1, 1, 1, 2, 2, 3, 5], p=[0.5, 0.2, 0.1, 0.05, 0.05, 0.05, 0.025, 0.025]))

        # 脏数据注入保留 (课设必需)
        rand_val = random.random()
        if rand_val < 0.005:  # 0.5% 概率出现 0 元购
            price = 0.0
        elif rand_val < 0.01:  # 0.5% 概率价格翻十倍 (异常跳变)
            price = price * 10
        elif rand_val < 0.015:  # 0.5% 概率变成负数
            price = -99.0

        chunk_data.append([current_date, pid, round(price, 2), sales])
        total_records += 1

        # 内存保护机制：达到阈值则刷入磁盘
        if len(chunk_data) >= chunk_size:
            df_chunk = pd.DataFrame(chunk_data, columns=['date', 'product_id', 'price', 'sales'])
            df_chunk.to_csv(target_file, mode='a', header=False, index=False)
            print(f"   ...已写入 {total_records} 条数据...")
            chunk_data = []  # 清空内存

# 处理最后剩余的尾部数据
if chunk_data:
    df_chunk = pd.DataFrame(chunk_data, columns=['date', 'product_id', 'price', 'sales'])
    df_chunk.to_csv(target_file, mode='a', header=False, index=False)
    print(f"   ...已写入最后 {len(chunk_data)} 条数据...")

file_size_mb = os.path.getsize(target_file) / (1024 * 1024)
print("==========================================")
print(f"🎉 海量数据生成圆满完成！")
print(f"总计生成记录数: {total_records:,} 条")
print(f"price.csv 文件大小: {file_size_mb:.2f} MB")
print("==========================================")
print("💡 接下来请继续执行 2_upload_to_oss.py 和后续流程。这就是真正的工业级大数据体量！")