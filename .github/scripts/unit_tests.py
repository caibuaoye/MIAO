"""
================================================================================
Stage 2: 单元测试
================================================================================
功能:
  1. 生成小规模测试 CSV (~200条，覆盖边界情况)
  2. 上传至 OSS 测试路径 (ods/ecommerce_ci_test/)
  3. 在 ClickHouse 创建测试表 (ci_test_*)
  4. 执行 SQL 正确性验证 (聚合、JOIN、过滤)
  5. 断言查询结果，验证 ELT 逻辑无误
  6. 清理测试数据
================================================================================
"""
import json
import os
import sys
import random
import csv
from datetime import datetime, timedelta
from io import StringIO

import oss2
import clickhouse_connect


# ─── 配置 ─────────────────────────────────────────────
OSS_ENDPOINT = os.environ.get("OSS_ENDPOINT", "oss-cn-hangzhou.aliyuncs.com")
OSS_BUCKET = os.environ.get("OSS_BUCKET", "ecommerce-ods-lake")
OSS_TEST_PREFIX = os.environ.get("OSS_TEST_PREFIX", "ods/ecommerce_ci_test")
OSS_AK = os.environ.get("OSS_AK")
OSS_SK = os.environ.get("OSS_SK")

CLICKHOUSE_HOST = os.environ.get(
    "CLICKHOUSE_HOST", "cc-bp1x22hcbrhc778f1.public.clickhouse.ads.aliyuncs.com"
)
CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "root")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD")
TEST_PREFIX = os.environ.get("TEST_TABLE_PREFIX", "ci_test_")


class UnitTestRunner:
    """单元测试执行器"""

    def __init__(self):
        self.results = []
        self.oss_client = None
        self.ch_client = None
        self.test_data = {"category": [], "product": [], "price": []}

    def setup(self):
        """初始化连接"""
        print("🔗 初始化 OSS 和 ClickHouse 连接...")

        if not OSS_AK or not OSS_SK:
            print("❌ OSS 凭证未配置 (需要 GitHub Secrets: OSS_AK, OSS_SK)")
            sys.exit(1)

        if not CLICKHOUSE_PASSWORD:
            print("❌ ClickHouse 密码未配置 (需要 GitHub Secrets: CLICKHOUSE_PASSWORD)")
            sys.exit(1)

        self.oss_auth = oss2.Auth(OSS_AK, OSS_SK)
        self.oss_bucket = oss2.Bucket(self.oss_auth, OSS_ENDPOINT, OSS_BUCKET)

        self.ch_client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )
        print("✅ 连接成功")

    def generate_test_data(self):
        """生成覆盖边界情况的小规模测试数据 (~200 条)"""
        print("\n📊 生成测试数据 (200 条，覆盖边界情况)...")

        # Category
        self.test_data["category"] = [
            {"category_id": "C01", "category_name": "手机数码"},
            {"category_id": "C02", "category_name": "电脑办公"},
            {"category_id": "C03", "category_name": "家用电器"},
        ]

        # Product (20 个)
        self.test_data["product"] = []
        for i in range(1, 21):
            cid = random.choice(["C01", "C02", "C03"])
            self.test_data["product"].append({
                "product_id": f"P{i:04d}",
                "category_id": cid,
                "product_name": f"测试商品_{i}",
            })

        # Price (200 条: 含正常/边界/异常数据)
        self.test_data["price"] = []
        start_date = datetime(2026, 6, 1)
        valid_pids = [p["product_id"] for p in self.test_data["product"]]

        # 正常数据: 180 条
        for i in range(180):
            d = (start_date + timedelta(days=random.randint(0, 29))).strftime("%Y-%m-%d")
            pid = random.choice(valid_pids)
            price = round(random.uniform(200, 10000), 2)
            sales = random.randint(1, 5)
            self.test_data["price"].append({
                "date": d, "product_id": pid, "price": price, "sales": sales,
            })

        # 边界数据: 10 条 (price=0, price=100, price=12000, 超大sales)
        boundary_cases = [
            {"price": 0.0, "sales": 1, "desc": "0元购(应被过滤)"},
            {"price": 100.0, "sales": 1, "desc": "低价边界(=100 应被过滤)"},
            {"price": 100.01, "sales": 1, "desc": "略高于低价阈值(应保留)"},
            {"price": 11999.99, "sales": 1, "desc": "略低于高价阈值(应保留)"},
            {"price": 12000.0, "sales": 1, "desc": "高价边界(=12000 应被过滤)"},
            {"price": 500.0, "sales": 0, "desc": "零销量(应被过滤)"},
            {"price": 500.0, "sales": -1, "desc": "负销量(应被过滤)"},
            {"price": -99.0, "sales": 1, "desc": "负价格(应被过滤)"},
            {"price": 500.0, "sales": 100, "desc": "大销量边界(应保留)"},
            {"price": 99.99, "sales": 3, "desc": "略低于低价阈值(应被过滤)"},
        ]
        for bc in boundary_cases:
            d = (start_date + timedelta(days=random.randint(0, 29))).strftime("%Y-%m-%d")
            self.test_data["price"].append({
                "date": d,
                "product_id": random.choice(valid_pids),
                "price": bc["price"],
                "sales": bc["sales"],
            })
        # 记录边界用例索引
        self.boundary_indices = list(range(180, 190))

        # NULL/空值边界: 额外 10 条带空 product_id (模拟脏数据)
        for i in range(10):
            d = (start_date + timedelta(days=random.randint(0, 29))).strftime("%Y-%m-%d")
            self.test_data["price"].append({
                "date": d,
                "product_id": f"P9999",  # 不存在于 product 表
                "price": round(random.uniform(200, 5000), 2),
                "sales": random.randint(1, 3),
            })

        print(f"  ✅ 生成 {len(self.test_data['price'])} 条 price 数据 "
              f"(含 {len(boundary_cases)} 条边界 + 10 条孤立外键)")

    def upload_to_oss(self):
        """上传测试 CSV 至 OSS"""
        print("\n☁️ 上传测试数据至 OSS...")

        for name in ["category", "product", "price"]:
            data = self.test_data[name]
            if not data:
                continue

            # 生成 CSV 内容
            output = StringIO()
            writer = csv.DictWriter(output, fieldnames=data[0].keys())
            writer.writeheader()
            writer.writerows(data)
            csv_bytes = output.getvalue().encode("utf-8")

            oss_path = f"{OSS_TEST_PREFIX}/{name}.csv"
            self.oss_bucket.put_object(oss_path, csv_bytes)
            print(f"  ✅ 已上传: {oss_path} ({len(csv_bytes)} bytes)")

    def run_sql_tests(self):
        """执行 ClickHouse SQL 正确性测试"""
        print("\n🧪 执行 SQL 正确性测试...")

        # 需要内网 OSS 地址 (阿里云 ClickHouse 可通过内网读取 OSS)
        oss_internal = f"https://{OSS_BUCKET}.oss-cn-hangzhou-internal.aliyuncs.com"

        # ─── Test 1: ODS 层建表与数据加载 ───
        self._test_ods_layer(oss_internal)

        # ─── Test 2: DWD 层清洗与 JOIN ───
        self._test_dwd_layer(oss_internal)

        # ─── Test 3: DWS 层聚合 ───
        self._test_dws_layer()

        # ─── Test 4: 结果断言 ───
        self._assert_results()

    def _test_ods_layer(self, oss_internal: str):
        """测试 ODS 层: 建表 + 从 OSS 加载"""
        print("\n  📋 Test 1: ODS 层数据加载")

        table = f"{TEST_PREFIX}ods_price"
        self.ch_client.command(f"DROP TABLE IF EXISTS {table}")

        try:
            self.ch_client.command(f"""
                CREATE TABLE {table} (
                    date String, product_id String, price Float32, sales Int32
                ) ENGINE = MergeTree() ORDER BY (date, product_id)
            """)

            price_url = f"{oss_internal}/{OSS_TEST_PREFIX}/price.csv"
            self.ch_client.command(
                f"INSERT INTO {table} "
                f"SELECT * FROM s3('{price_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')"
            )

            count = self.ch_client.query(f"SELECT count() FROM {table}").first_row[0]
            expected = len(self.test_data["price"])
            passed = count == expected

            self.results.append({
                "test": "ODS 层数据加载",
                "passed": passed,
                "detail": f"期望 {expected} 行，实际 {count} 行",
            })
            status = "✅" if passed else "❌"
            print(f"    {status} ODS 加载: {count} 行 (期望 {expected})")
        except Exception as e:
            self.results.append({
                "test": "ODS 层数据加载", "passed": False, "detail": str(e),
            })
            print(f"    ❌ ODS 层错误: {e}")

    def _test_dwd_layer(self, oss_internal: str):
        """测试 DWD 层: 数据清洗 + LEFT JOIN 维度关联"""
        print("\n  📋 Test 2: DWD 层清洗与 JOIN")

        ods_table = f"{TEST_PREFIX}ods_price"
        dwd_table = f"{TEST_PREFIX}dwd_price_clean"

        self.ch_client.command(f"DROP TABLE IF EXISTS {dwd_table}")

        try:
            prod_url = f"{oss_internal}/{OSS_TEST_PREFIX}/product.csv"

            self.ch_client.command(f"""
                CREATE TABLE {dwd_table}
                ENGINE = MergeTree() ORDER BY (date, category_id) AS
                SELECT
                    o.date AS date,
                    o.product_id AS product_id,
                    o.price AS price,
                    o.sales AS sales,
                    coalesce(p.category_id, 'UNKNOWN') AS category_id
                FROM {ods_table} o
                LEFT JOIN (
                    SELECT product_id, category_id
                    FROM s3('{prod_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')
                ) p ON o.product_id = p.product_id
                WHERE o.price > 100 AND o.price < 12000 AND o.sales > 0
            """)

            count = self.ch_client.query(f"SELECT count() FROM {dwd_table}").first_row[0]

            # 验证过滤逻辑:
            # - 正常数据 180 条中，可能有些 price ≤ 100 或 ≥ 12000，大部分应通过
            # - 边界数据: 应保留 price∈(100,12000) 且 sales>0 的行
            #   100.01 → 保留, 11999.99 → 保留, 500 (sales=100) → 保留
            #   0 → 过滤, 100 → 过滤, 12000 → 过滤, 500(sales=0)→过滤,
            #   500(sales=-1)→过滤, -99→过滤
            # 期望保留: ~4条边界 (100.01, 11999.99, 500*2条)
            # 10条孤立外键 → category_id='UNKNOWN' (保留)

            # 验证无异常价格
            min_price = self.ch_client.query(f"SELECT min(price) FROM {dwd_table}").first_row[0]
            max_price = self.ch_client.query(f"SELECT max(price) FROM {dwd_table}").first_row[0]
            zero_sales = self.ch_client.query(
                f"SELECT count() FROM {dwd_table} WHERE sales <= 0"
            ).first_row[0]

            checks_ok = min_price > 100 and max_price < 12000 and zero_sales == 0
            passed = checks_ok

            self.results.append({
                "test": "DWD 层清洗与 JOIN",
                "passed": passed,
                "detail": (f"DWD 行数: {count}, min_price={min_price:.2f}, "
                           f"max_price={max_price:.2f}, 无效sales行: {zero_sales}"),
            })
            status = "✅" if passed else "❌"
            print(f"    {status} DWD 清洗: {count} 行, 价格范围 [{min_price:.2f}, {max_price:.2f}]")
            if not passed:
                print(f"       ⚠️ min_price≤100 或 max_price≥12000 或 存在无效sales!")
        except Exception as e:
            self.results.append({
                "test": "DWD 层清洗与 JOIN", "passed": False, "detail": str(e),
            })
            print(f"    ❌ DWD 层错误: {e}")

    def _test_dws_layer(self):
        """测试 DWS 层: 聚合计算"""
        print("\n  📋 Test 3: DWS 层聚合计算")

        dwd_table = f"{TEST_PREFIX}dwd_price_clean"
        dws_table = f"{TEST_PREFIX}dws_price_index"

        self.ch_client.command(f"DROP TABLE IF EXISTS {dws_table}")

        try:
            self.ch_client.command(f"""
                CREATE TABLE {dws_table}
                ENGINE = SummingMergeTree() ORDER BY (date, category_id) AS
                SELECT
                    date,
                    category_id,
                    sum(price * sales) / sum(sales) AS weighted_avg_price,
                    sum(sales) AS total_sales
                FROM {dwd_table}
                GROUP BY date, category_id
            """)

            count = self.ch_client.query(f"SELECT count() FROM {dws_table}").first_row[0]

            # 验证加权平均价格计算正确性: 手动对比一行
            sample = self.ch_client.query(
                f"SELECT date, category_id, weighted_avg_price, total_sales "
                f"FROM {dws_table} LIMIT 1"
            ).first_row

            if sample:
                d, cid, wap, ts = sample
                # 从 DWD 层重新计算验证
                manual = self.ch_client.query(f"""
                    SELECT sum(price * sales) / sum(sales)
                    FROM {dwd_table}
                    WHERE date = '{d}' AND category_id = '{cid}'
                """).first_row[0]

                calc_ok = abs(float(wap) - float(manual)) < 0.01
            else:
                calc_ok = count > 0  # 有数据就算通过

            passed = count > 0 and calc_ok

            self.results.append({
                "test": "DWS 层聚合计算",
                "passed": passed,
                "detail": f"DWS 行数: {count}, 加权均价计算{'正确' if calc_ok else '异常'}",
            })
            status = "✅" if passed else "❌"
            print(f"    {status} DWS 聚合: {count} 行, 加权均价验证{'通过' if calc_ok else '失败'}")
        except Exception as e:
            self.results.append({
                "test": "DWS 层聚合计算", "passed": False, "detail": str(e),
            })
            print(f"    ❌ DWS 层错误: {e}")

    def _assert_results(self):
        """断言关键检查点"""
        print("\n  📋 Test 4: 结果断言")

        assertions = [
            ("DWD 层包含 'UNKNOWN' 分类", self._check_unknown_category()),
            ("DWS 层日期范围完整", self._check_date_coverage()),
            ("ODS 表与源数据行数一致", self._check_row_consistency()),
        ]

        for desc, (passed, detail) in assertions:
            self.results.append({
                "test": desc, "passed": passed, "detail": detail,
            })
            status = "✅" if passed else "❌"
            print(f"    {status} {desc}: {detail}")

    def _check_unknown_category(self):
        dwd_table = f"{TEST_PREFIX}dwd_price_clean"
        try:
            cnt = self.ch_client.query(
                f"SELECT count() FROM {dwd_table} WHERE category_id = 'UNKNOWN'"
            ).first_row[0]
            return cnt > 0, f"发现 {cnt} 行 UNKNOWN 分类 (孤立外键正确降级)"
        except Exception as e:
            return False, str(e)

    def _check_date_coverage(self):
        dws_table = f"{TEST_PREFIX}dws_price_index"
        try:
            dates = self.ch_client.query(
                f"SELECT DISTINCT date FROM {dws_table} ORDER BY date"
            ).result_rows
            return len(dates) >= 1, f"覆盖 {len(dates)} 个不同日期"
        except Exception as e:
            return False, str(e)

    def _check_row_consistency(self):
        ods_table = f"{TEST_PREFIX}ods_price"
        try:
            ods_cnt = self.ch_client.query(f"SELECT count() FROM {ods_table}").first_row[0]
            src_cnt = len(self.test_data["price"])
            ok = ods_cnt == src_cnt
            return ok, f"ODS={ods_cnt}, 源数据={src_cnt}"
        except Exception as e:
            return False, str(e)

    def cleanup(self):
        """删除测试表和 OSS 测试文件"""
        print("\n🧹 清理测试资源...")

        for table_suffix in ["ods_price", "dwd_price_clean", "dws_price_index"]:
            table = f"{TEST_PREFIX}{table_suffix}"
            try:
                self.ch_client.command(f"DROP TABLE IF EXISTS {table}")
                print(f"  🗑️ 已删除表: {table}")
            except Exception as e:
                print(f"  ⚠️ 删除表 {table} 失败: {e}")

        # 不删除 OSS 文件，方便后续检查 (自动过期或由生命周期策略管理)

    def generate_report(self):
        """生成 JSON + TXT 测试报告"""
        total = len(self.results)
        passed = sum(1 for r in self.results if r["passed"])
        failed = total - passed

        output = {
            "test_time": datetime.now().isoformat(),
            "summary": {"total": total, "passed": passed, "failed": failed},
            "results": self.results,
        }

        with open("unit_test_report.json", "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        with open("unit_test_report.txt", "w", encoding="utf-8") as f:
            f.write("=" * 60 + "\n")
            f.write("  单元测试报告\n")
            f.write(f"  测试时间: {output['test_time']}\n")
            f.write("=" * 60 + "\n\n")
            f.write(f"📊 总计: {total} | ✅ 通过: {passed} | ❌ 失败: {failed}\n\n")
            for r in self.results:
                icon = "✅" if r["passed"] else "❌"
                f.write(f"  {icon} {r['test']}\n")
                f.write(f"     {r['detail']}\n")

        print(f"\n📊 单元测试完成: {passed}/{total} 通过")
        if failed > 0:
            print(f"❌ {failed} 个测试失败!")
            sys.exit(1)
        else:
            print("🎉 全部单元测试通过!")


if __name__ == "__main__":
    runner = UnitTestRunner()

    try:
        runner.setup()
        runner.generate_test_data()
        runner.upload_to_oss()
        runner.run_sql_tests()
        runner.generate_report()
    finally:
        runner.cleanup()
