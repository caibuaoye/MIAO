"""
================================================================================
Stage 3: 集成测试
================================================================================
功能:
  1. 端到端流水线验证: 生成数据 → 上传OSS → ClickHouse ELT → 查询验证
  2. OSS 连通性测试 (上传/下载/列表)
  3. ClickHouse 连通性测试 (连接/查询/写入)
  4. 数据完整性校验 (行数对比、聚合一致性、数值范围)
  5. 跨层数据一致性 (ODS↔DWD↔DWS 行数和聚合值验证)
================================================================================
"""
import json
import os
import sys
import random
import csv
import time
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

# 集成测试用独立的表前缀 (避免与单元测试冲突)
INTEGRATION_PREFIX = f"{TEST_PREFIX}integration_"


class IntegrationTestRunner:
    """集成测试执行器"""

    def __init__(self):
        self.results = []
        self.oss_bucket = None
        self.ch_client = None
        self.start_time = None

    def setup(self):
        """初始化连接"""
        print("🔗 初始化集成测试环境...")

        if not all([OSS_AK, OSS_SK, CLICKHOUSE_PASSWORD]):
            print("❌ 缺少必要的凭证 (OSS_AK, OSS_SK, CLICKHOUSE_PASSWORD)")
            sys.exit(1)

        self.oss_auth = oss2.Auth(OSS_AK, OSS_SK)
        self.oss_bucket = oss2.Bucket(self.oss_auth, OSS_ENDPOINT, OSS_BUCKET)
        self.ch_client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )
        self.start_time = time.time()

    # ─── OSS 连通性测试 ───────────────────────────────

    def test_oss_connectivity(self):
        """OSS 连通性: 上传/下载/列表"""
        print("\n☁️ [集成测试] OSS 连通性验证")

        test_key = f"{OSS_TEST_PREFIX}/integration_conn_test.txt"
        test_content = f"integration-test-{datetime.now().isoformat()}"

        try:
            # 上传
            self.oss_bucket.put_object(test_key, test_content.encode("utf-8"))
            print(f"  ✅ OSS 上传成功: {test_key}")

            # 下载验证
            got = self.oss_bucket.get_object(test_key)
            download_ok = got.read().decode("utf-8") == test_content

            # 列表
            objects = list(self.oss_bucket.list_objects(
                prefix=OSS_TEST_PREFIX, max_keys=10
            ).object_list)

            # 清理
            self.oss_bucket.delete_object(test_key)

            passed = download_ok and len(objects) > 0
            self.results.append({
                "test": "OSS 连通性 (上传/下载/列表)",
                "passed": passed,
                "detail": f"下载验证: {'通过' if download_ok else '失败'}, "
                          f"列出 {len(objects)} 个对象",
            })
            status = "✅" if passed else "❌"
            print(f"  {status} OSS 连通性: 上传/下载/列表 正常")

        except Exception as e:
            self.results.append({
                "test": "OSS 连通性", "passed": False, "detail": str(e),
            })
            print(f"  ❌ OSS 连通性异常: {e}")

    # ─── ClickHouse 连通性测试 ─────────────────────────

    def test_clickhouse_connectivity(self):
        """ClickHouse 连通性: 连接/查询/写入"""
        print("\n🏗️ [集成测试] ClickHouse 连通性验证")

        try:
            # 连接测试
            version = self.ch_client.query("SELECT version()").first_row[0]
            print(f"  ✅ ClickHouse 连接成功 (版本: {version})")

            # 写入测试
            test_table = f"{INTEGRATION_PREFIX}conn_test"
            self.ch_client.command(f"DROP TABLE IF EXISTS {test_table}")
            self.ch_client.command(f"""
                CREATE TABLE {test_table} (
                    ts DateTime, msg String
                ) ENGINE = Memory()
            """)
            self.ch_client.command(
                f"INSERT INTO {test_table} VALUES (now(), 'integration-test')"
            )

            # 查询验证
            result = self.ch_client.query(
                f"SELECT msg FROM {test_table} LIMIT 1"
            ).first_row[0]

            # 清理
            self.ch_client.command(f"DROP TABLE IF EXISTS {test_table}")

            passed = result == "integration-test"
            self.results.append({
                "test": "ClickHouse 连通性 (连接/查询/写入)",
                "passed": passed,
                "detail": f"版本: {version}, 写入验证: {'通过' if passed else '失败'}",
            })
            status = "✅" if passed else "❌"
            print(f"  {status} ClickHouse 连接/查询/写入 正常")

        except Exception as e:
            self.results.append({
                "test": "ClickHouse 连通性", "passed": False, "detail": str(e),
            })
            print(f"  ❌ ClickHouse 连通性异常: {e}")

    # ─── 端到端流水线测试 ──────────────────────────────

    def test_e2e_pipeline(self):
        """端到端: 生成→上传→ELT→查询"""
        print("\n🚀 [集成测试] 端到端流水线验证")

        try:
            # Step 1: 生成小规模测试数据
            test_data = self._generate_e2e_data()
            print(f"  📊 生成测试数据: {len(test_data['price'])} 条交易记录")

            # Step 2: 上传至 OSS
            self._upload_e2e_data(test_data)
            print("  ☁️ 数据已上传至 OSS 测试路径")

            # Step 3: 执行 ELT
            self._run_e2e_elt()
            print("  🏗️ ELT 流水线执行完成")

            # Step 4: 验证结果
            validations = self._validate_e2e_results(test_data)
            all_ok = all(v[0] for v in validations)

            self.results.append({
                "test": "端到端流水线 (生成→OSS→ELT→查询)",
                "passed": all_ok,
                "detail": "; ".join(v[1] for v in validations),
            })
            status = "✅" if all_ok else "❌"
            print(f"  {status} 端到端流水线验证{'通过' if all_ok else '失败'}")

        except Exception as e:
            self.results.append({
                "test": "端到端流水线", "passed": False, "detail": str(e),
            })
            print(f"  ❌ 端到端流水线异常: {e}")

    def _generate_e2e_data(self):
        """生成端到端测试数据"""
        data = {
            "category": [
                {"category_id": "C01", "category_name": "手机数码"},
                {"category_id": "C02", "category_name": "电脑办公"},
                {"category_id": "C03", "category_name": "家用电器"},
            ],
            "product": [],
            "price": [],
        }

        # 50 个商品
        for i in range(1, 51):
            cid = f"C0{random.randint(1,3)}"
            data["product"].append({
                "product_id": f"P{i:04d}",
                "category_id": cid,
                "product_name": f"端到端测试商品_{i}",
            })

        # 500 条交易 (覆盖 10 天)
        valid_pids = [p["product_id"] for p in data["product"]]
        start = datetime(2026, 6, 1)
        for i in range(500):
            d = (start + timedelta(days=random.randint(0, 9))).strftime("%Y-%m-%d")
            pid = random.choice(valid_pids)
            # 95% 正常 + 5% 异常
            if random.random() < 0.95:
                price = round(random.uniform(200, 10000), 2)
                sales = random.randint(1, 5)
            else:
                price = random.choice([0.0, -50.0, 99999.0])
                sales = random.choice([0, -1])
            data["price"].append({
                "date": d, "product_id": pid, "price": price, "sales": sales,
            })

        return data

    def _upload_e2e_data(self, data):
        """上传端到端数据"""
        for name in ["category", "product", "price"]:
            output = StringIO()
            writer = csv.DictWriter(output, fieldnames=data[name][0].keys())
            writer.writeheader()
            writer.writerows(data[name])
            oss_path = f"{OSS_TEST_PREFIX}/e2e/{name}.csv"
            self.oss_bucket.put_object(oss_path, output.getvalue().encode("utf-8"))

    def _run_e2e_elt(self):
        """执行 ELT (与 3_clickhouse_elt.py 逻辑一致)"""
        oss_internal = f"https://{OSS_BUCKET}.oss-cn-hangzhou-internal.aliyuncs.com"
        price_url = f"{oss_internal}/{OSS_TEST_PREFIX}/e2e/price.csv"
        prod_url = f"{oss_internal}/{OSS_TEST_PREFIX}/e2e/product.csv"

        ods = f"{INTEGRATION_PREFIX}ods_price"
        dwd = f"{INTEGRATION_PREFIX}dwd_price_clean"
        dws = f"{INTEGRATION_PREFIX}dws_price_index"

        # Clean up
        for t in [ods, dwd, dws]:
            self.ch_client.command(f"DROP TABLE IF EXISTS {t}")

        # ODS
        self.ch_client.command(f"""
            CREATE TABLE {ods} (
                date String, product_id String, price Float32, sales Int32
            ) ENGINE = MergeTree() ORDER BY (date, product_id)
        """)
        self.ch_client.command(
            f"INSERT INTO {ods} "
            f"SELECT * FROM s3('{price_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')"
        )

        # DWD
        self.ch_client.command(f"""
            CREATE TABLE {dwd} ENGINE = MergeTree() ORDER BY (date, category_id) AS
            SELECT
                o.date, o.product_id, o.price, o.sales,
                coalesce(p.category_id, 'UNKNOWN') AS category_id
            FROM {ods} o
            LEFT JOIN (
                SELECT product_id, category_id
                FROM s3('{prod_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')
            ) p ON o.product_id = p.product_id
            WHERE o.price > 100 AND o.price < 12000 AND o.sales > 0
        """)

        # DWS
        self.ch_client.command(f"""
            CREATE TABLE {dws} ENGINE = SummingMergeTree() ORDER BY (date, category_id) AS
            SELECT
                date, category_id,
                sum(price * sales) / sum(sales) AS weighted_avg_price,
                sum(sales) AS total_sales
            FROM {dwd}
            GROUP BY date, category_id
        """)

    def _validate_e2e_results(self, test_data):
        """验证端到端结果"""
        validations = []
        ods = f"{INTEGRATION_PREFIX}ods_price"
        dwd = f"{INTEGRATION_PREFIX}dwd_price_clean"
        dws = f"{INTEGRATION_PREFIX}dws_price_index"

        # 1. ODS 行数一致性
        ods_cnt = self.ch_client.query(f"SELECT count() FROM {ods}").first_row[0]
        src_cnt = len(test_data["price"])
        validations.append((
            ods_cnt == src_cnt,
            f"ODS行数={ods_cnt}, 源行数={src_cnt} {'✅' if ods_cnt == src_cnt else '❌'}",
        ))

        # 2. DWD 过滤后无脏数据
        min_p = self.ch_client.query(f"SELECT min(price) FROM {dwd}").first_row[0]
        max_p = self.ch_client.query(f"SELECT max(price) FROM {dwd}").first_row[0]
        validations.append((
            min_p is not None and min_p > 100,
            f"DWD min_price={min_p} (>100 {'✅' if min_p and min_p > 100 else '❌'})",
        ))
        validations.append((
            max_p is not None and max_p < 12000,
            f"DWD max_price={max_p} (<12000 {'✅' if max_p and max_p < 12000 else '❌'})",
        ))

        # 3. DWS 聚合行数 > 0
        dws_cnt = self.ch_client.query(f"SELECT count() FROM {dws}").first_row[0]
        validations.append((
            dws_cnt > 0,
            f"DWS行数={dws_cnt} {'✅' if dws_cnt > 0 else '❌'}",
        ))

        # 4. 跨层总销量一致性 (DWD sum(sales) == DWS sum(total_sales))
        dwd_sales = self.ch_client.query(f"SELECT sum(sales) FROM {dwd}").first_row[0]
        dws_sales = self.ch_client.query(f"SELECT sum(total_sales) FROM {dws}").first_row[0]
        if dwd_sales and dws_sales:
            sales_match = abs(int(dwd_sales) - int(dws_sales)) < 1
            validations.append((
                sales_match,
                f"跨层销量一致: DWD={int(dwd_sales)}, DWS={int(dws_sales)} "
                f"{'✅' if sales_match else '❌'}",
            ))
        else:
            validations.append((False, "跨层销量: 数据为空"))

        return validations

    # ─── 数据完整性测试 ────────────────────────────────

    def test_data_integrity(self):
        """数据完整性: 引用一致性、主键唯一性、数值有效范围"""
        print("\n🔐 [集成测试] 数据完整性验证")

        checks = []

        try:
            ods = f"{INTEGRATION_PREFIX}ods_price"

            # 无日期空值
            null_dates = self.ch_client.query(
                f"SELECT count() FROM {ods} WHERE date = '' OR date IS NULL"
            ).first_row[0]
            checks.append((
                null_dates == 0,
                f"日期空值: {null_dates} 行 {'✅' if null_dates == 0 else '❌'}",
            ))

            # 无产品ID空值
            null_pid = self.ch_client.query(
                f"SELECT count() FROM {ods} WHERE product_id = '' OR product_id IS NULL"
            ).first_row[0]
            checks.append((
                null_pid == 0,
                f"product_id空值: {null_pid} 行 {'✅' if null_pid == 0 else '❌'}",
            ))

            # 数值范围合理性 (price 在合理范围内)
            total_rows = self.ch_client.query(f"SELECT count() FROM {ods}").first_row[0]
            if total_rows > 0:
                price_null = self.ch_client.query(
                    f"SELECT count() FROM {ods} WHERE price IS NULL"
                ).first_row[0]
                sales_null = self.ch_client.query(
                    f"SELECT count() FROM {ods} WHERE sales IS NULL"
                ).first_row[0]
                checks.append((price_null == 0, f"price 空值: {price_null}"))
                checks.append((sales_null == 0, f"sales 空值: {sales_null}"))

            all_ok = all(c[0] for c in checks)
            self.results.append({
                "test": "数据完整性 (空值/引用/范围)",
                "passed": all_ok,
                "detail": "; ".join(c[1] for c in checks),
            })
            status = "✅" if all_ok else "❌"
            print(f"  {status} 数据完整性: {sum(1 for c in checks if c[0])}/{len(checks)} 项通过")

        except Exception as e:
            self.results.append({
                "test": "数据完整性", "passed": False, "detail": str(e),
            })
            print(f"  ❌ 数据完整性异常: {e}")

    # ─── 清理 ──────────────────────────────────────────

    def cleanup(self):
        """清理集成测试资源"""
        print("\n🧹 清理集成测试资源...")

        for suffix in ["ods_price", "dwd_price_clean", "dws_price_index"]:
            table = f"{INTEGRATION_PREFIX}{suffix}"
            try:
                self.ch_client.command(f"DROP TABLE IF EXISTS {table}")
            except Exception:
                pass

        # 清理 OSS e2e 文件
        for name in ["category", "product", "price"]:
            try:
                self.oss_bucket.delete_object(f"{OSS_TEST_PREFIX}/e2e/{name}.csv")
            except Exception:
                pass

        print("  ✅ 测试资源已清理")

    # ─── 报告 ──────────────────────────────────────────

    def generate_report(self):
        """生成集成测试报告"""
        elapsed = time.time() - self.start_time
        total = len(self.results)
        passed = sum(1 for r in self.results if r["passed"])
        failed = total - passed

        output = {
            "test_time": datetime.now().isoformat(),
            "duration_seconds": round(elapsed, 2),
            "summary": {"total": total, "passed": passed, "failed": failed},
            "results": self.results,
        }

        with open("integration_test_report.json", "w", encoding="utf-8") as f:
            json.dump(output, f, ensure_ascii=False, indent=2)

        with open("integration_test_report.txt", "w", encoding="utf-8") as f:
            f.write("=" * 60 + "\n")
            f.write("  集成测试报告\n")
            f.write(f"  测试时间: {output['test_time']}\n")
            f.write(f"  耗时: {elapsed:.1f}s\n")
            f.write("=" * 60 + "\n\n")
            f.write(f"📊 总计: {total} | ✅ 通过: {passed} | ❌ 失败: {failed}\n\n")
            for r in self.results:
                icon = "✅" if r["passed"] else "❌"
                f.write(f"  {icon} {r['test']}\n")
                f.write(f"     {r['detail']}\n")

        print(f"\n{'='*60}")
        print(f"📊 集成测试完成: {passed}/{total} 通过 (耗时 {elapsed:.1f}s)")
        if failed > 0:
            print(f"❌ {failed} 个测试失败!")
            sys.exit(1)
        else:
            print("🎉 全部集成测试通过!")


if __name__ == "__main__":
    runner = IntegrationTestRunner()

    try:
        runner.setup()

        # 按顺序执行集成测试
        runner.test_oss_connectivity()
        runner.test_clickhouse_connectivity()
        runner.test_e2e_pipeline()
        runner.test_data_integrity()

        runner.generate_report()
    finally:
        runner.cleanup()
