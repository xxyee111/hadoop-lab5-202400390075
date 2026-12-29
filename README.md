# 实验五 网站访问分析与页面推荐系统

学号 202400390075，姓名 李紫嫣。

系统使用 HDFS 存储 JSON Lines 日志，Spark RDD 在 YARN 上清洗与聚合，离线挖掘用户页面共现关联规则，HTML/SVG 页面展示结果并提供可操作的推荐体验。不依赖外部图表 CDN；前端只读取分析结果，不模拟 Spark 运算。

## 数据与统计口径

`scripts/generate_data.py` 固定种子 20261229，自行生成 600 位模拟用户在 2026-12-20 至 2026-12-26 的 27639 条访问记录，另含 2 条异常记录。不是实际网站日志，不含真实用户信息。JSON 字段包含 IP、用户、带时区时间、方法、路径、状态码、响应字节、浏览器和操作系统。所有时间转为 UTC+08:00，PV 包含全部有效状态，成功为 200–399，UV 按 user_id 去重，IP 数单独统计，流量为响应字节总和，使用十进制 MB。

## 复现分析

需要 Linux、Python 3.10、JDK 8、Hadoop 3.3.6、Spark 3.5.7 和已配置的 HDFS/YARN 单节点伪分布式环境。默认软件路径复用前次实验，可设置 JAVA_HOME、HADOOP_HOME、HADOOP_CONF_DIR、SPARK_HOME 覆盖。

```bash
python3 scripts/generate_data.py
python3 scripts/test_core.py
bash scripts/run-linux.sh
python3 scripts/verify.py
```

运行脚本按需启动缺少的 HDFS/YARN 守护进程，不格式化文件系统；输入上传到唯一时间戳目录。Spark 申请两个单核 executor，每个 512MB，输入至少 4 个分区。运行结果在 `results/analysis.json`，运行状态和原始日志一并保留。

## 打开界面

已有分析结果可以直接在 Windows 或 Linux 用标准库启动，无需安装 Spark：

```bash
python scripts/serve.py
```

浏览器访问 http://127.0.0.1:8055/web/ 。界面包含 PV、UV、流量、成功率、每日和每小时趋势、热门页面、浏览器与操作系统、HTTP 状态及可选择当前页面的推荐功能。页面使用 DOM textContent 输出数据。

## 算法与评估

训练集使用前 5 天 200–399 的记录，按用户聚合去重页面集合。并行统计单页面用户数和无序页面对共现用户数。对 A→B，支持度=count(A,B)/N，置信度=count(A,B)/count(A)，提升度=confidence/(count(B)/N)。保留共现至少20人、置信度≥0.2且提升度>1的规则。推荐分数为置信度×提升度，已访问页面排除，多个来源规则取最大分，分数相同时按路径字典序；不足3项补训练集热门页面。页面交互以单个当前页面为上下文。

后 2 天测试：每位用户首个成功页面为上下文，后续第一个不同页面为目标，评价 HitRate@3。热门基线同样排除上下文，取训练集覆盖用户数最高的3页。规则及热门列表完全由训练期生成。该任务是离线下一页面评估，不能解释为线上点击率或新物品发现能力。模拟数据刻意设置三类兴趣路径，容易产生较高命中率。

## 验证与局限

`scripts/verify.py` 使用独立标准库实现核对聚合、单项和页面对计数、规则全集及全部评估案例；检查 HDFS SHA256 和 YARN SUCCEEDED。`scripts/test_core.py` 覆盖时区、异常输入、去重、规则阈值、排除已访问及热门补全。`results/ui-verification.json` 保存界面自动检查结果，截图为实际页面截图。

这里只挖掘二项集关联规则，不是完整的任意长度 Apriori。用户页面集合使用 groupByKey，规则和测试案例收集至 Driver，适合本次600用户和11页面数据；页面基数增大时，二项枚举最坏为 O(m²)，需控制用户历史窗口、页面热度阈值或改为分布式模型存储。单节点运行证据不能证明多节点扩展性。
