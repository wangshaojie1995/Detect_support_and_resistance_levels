# Density Levels · DENSITY SR

**交流 QQ 群：1103996979**

> **基于 K 线（蜡烛图）数据自动检测支撑位与阻力位，适用于任意品种：股票、期货、外汇、加密货币等——只要有 K 线就能用。**

---

`Detect_support_and_resistance_levels` 是一个技术分析交易员专用工具，提供 Web UI 和 Python API，用于从 OHLCV K 线中识别支撑/阻力位，并给出每个关键位的历史统计置信度（触及概率 × 守住概率）。

![界面截图 1](png/1.png)

![界面截图 2](png/2.png)

![界面截图 3](png/3.png)

![界面截图 4](png/4.png)

![界面截图 5](png/5.png)

![界面截图 6](png/6.png)

## 核心特性

- **通用市场支持**
  - A股、期货、外汇、加密货币等任意有 K 线的品种
  - 支持日线、周线、小时线、分钟线等多时间框架
- **V3 融合算法**
  - 成交量分布 + 极值结构 + ATR 归一化
  - 多时间框架（MTF）共振验证
  - 历史分位档与样本外统计校准
- **概率输出**
  - 触及概率（价格在未来 N 根 K 线内到达该位）
  - 守住概率（到达后在该位附近获得反应的概率）
  - 综合有效概率与历史分位档实测表现
- **本地优先**
  - 黄金实盘通过 Futures Hub 订阅 XAUUSD，由 SQLite 长期保存已确认收盘的 K 线
  - 读取本地 parquet K 线文件，离线分析
- **Web 界面**
  - 选择本地数据文件夹
  - 单品种深度分析 + 全市场批量扫描
  - 交互式 K 线图与关键位可视化

## 支持的文件格式

将 K 线数据保存为 `.parquet` 文件，放入同一个文件夹即可。支持三种命名约定：

| 市场 | 文件名示例 | 周期 |
|------|-----------|------|
| 期货/主连 | `螺纹钢主连_D1.parquet` | `D1`, `W1`, `H1`... |
| MT5/通用 | `EURUSD_H1.parquet` | `D1`, `W1`, `H1`, `M5`... |
| A股 | `000001_daily.parquet` | `daily`, `60min`, `15min`, `5min` |

必需列：`time`（unix 秒或毫秒）、`open`、`high`、`low`、`close`、`tick_volume`。

## Docker 部署

在本项目目录运行以下命令，构建镜像并启动固定名称为 `density-sr` 的容器。命令会等待服务通过健康检查。

```bash
docker compose up --build -d --wait
```

在部署机器上打开 [Density SR Web 界面](http://127.0.0.1:5000)，局域网内的其他设备打开 `http://宿主机IP:5000`。把 K 线 Parquet 文件放入项目的 `klines/` 目录，点击【加载数据目录】即可刷新品种列表。该目录在容器内以只读方式挂载为 `/klines`。如果行情按子目录存放，可在页面输入例如 `/klines/期货` 并按回车。所选路径保存在 Docker 卷中，重建容器后会自动恢复。

要使用已有的行情目录，可以在 `compose.yaml` 同级的 `.env` 文件中设置 `DENSITY_SR_KLINE_DIR=/实际的行情目录`，然后重新运行上述命令。该目录须已存在，容器用户须有读取权限。服务监听 `0.0.0.0:5000`，可在同一文件中用 `DENSITY_SR_PORT` 更换宿主机端口。端口绑定及局域网验证要求见[容器部署规则](rules/docker.md)。

镜像构建默认从 PyPI 安装依赖。如需使用镜像源，可在 `.env` 中设置 `DENSITY_SR_PIP_INDEX_URL` 为镜像的 HTTPS simple 索引地址。

```bash
docker compose ps          # 查看运行状态
docker compose logs -f web # 查看日志
docker compose down        # 停止服务，保留行情和目录设置
```

## 黄金实盘

在 Hub 管理后台打开「系统配置 → 秘钥 → 黄金行情分析只读令牌」，设置一个随机令牌。在分析项目的 `.env` 中填写相同的值以及 Hub 根地址，再运行 `docker compose up -d --build --wait`。

```dotenv
DENSITY_SR_HUB_URL=http://host.docker.internal:8888
DENSITY_SR_HUB_TOKEN=填写在Hub中设置的令牌
```

上例适用于 Hub 与分析容器在同一台机器。远程 Hub 使用实际 HTTPS 根地址。令牌由 Flask 调用行情接口时发送。轮换时同步更新两端。原有 Sanctum 登录令牌也可访问这两个接口。

「黄金实盘」默认打开最新 M5 行情，初始窗口最多显示 120 根已收盘 K 线。拖动、缩放或切换周期后，图表停稳 300 毫秒，支撑阻力带、概率和摘要会按可见的已收盘 K 线更新。图表判定为部分可见的边缘 K 线也计入样本。图表上方显示首根开盘至末根收盘的北京时间范围和根数，参考价取末根已收盘 K 线的收盘价。

成交量分布、枢轴和历史触及统计使用所选窗口的全部已收盘 K 线。支撑和阻力带的中心须落在至少一根样本 K 线的最低价与最高价之间。带宽由 ATR 决定。

向左拖动可加载更早的行情，每页最多 300 根。回到图表右端即可跟随最新行情。页头右上角的数据源选择器可切换至「本地 Parquet」。

EMA20 从窗口内第 20 根已收盘 K 线开始显示。分析至少需要 60 根，形成中的 K 线仅供预览。勾选「多时间框架」时，各邻近周期只使用在同一窗口内开盘并收盘的行情，样本不足的周期会显示实际根数。概率模型使用股票样本校准。

SQLite 数据库位于持久卷的 `/var/lib/density-sr/market.sqlite3`，以 UTC 秒保存开盘时间和已确认覆盖区间。重建容器保留历史，离线时可以分析已保存的数据。

## 快速开始

### 1. 安装依赖

```bash
pip install -r requirements.txt
```

依赖：Flask、Pandas、NumPy、SciPy、PyArrow。

### 2. 准备数据

将你本地 parquet 格式的 K 线文件放入一个文件夹，例如：

```
D:\MT5_K线数据\
  ├─ EURUSD_D1.parquet
  ├─ EURUSD_H1.parquet
  ├─ XAUUSD_D1.parquet
  └─ ...
```

### 3. 启动 Web 应用

```bash
python app.py
```

然后在浏览器打开：http://127.0.0.1:5000

点击【选择数据文件夹】加载 K 线数据，选择品种和周期后即可查看支撑/阻力位分析。

### 4. 一键批量扫描

设置好数据文件夹后，点击【全部扫描】可对所有品种进行分析，并按综合有效概率排序，快速定位值得关注的交易机会。

## 主要 API

| 接口 | 方法 | 说明 |
|------|------|------|
| `/` | GET | Web 主界面 |
| `/api/data_dir` | POST | 设置本地数据文件夹路径 |
| `/api/instruments` | GET | 列出所有品种及可用周期 |
| `/api/gold/candles` | GET | 黄金图表取数。传 `tf` 获取最新行情，传 `start`、`end` 定位日期，或传 `before` 向前翻页。时间和游标均为 UTC 秒，`next_before` 为空表示已到历史起点 |
| `/api/analyze` | GET | 单品种分析。黄金视窗模式传 `scope=viewport`、`tf`、首根开盘时间 `start` 和末根收盘时间 `end`，返回区间、已收盘根数和分析结果 |
| `/api/analyze_all` | GET | 一键分析全部品种 |

示例：

```bash
# 设置数据目录
curl -X POST http://127.0.0.1:5000/api/data_dir \
  -H "Content-Type: application/json" \
  -d '{"path": "D:\\\\MT5_K线数据"}'

# 单品种分析
curl "http://127.0.0.1:5000/api/analyze?symbol=EURUSD&tf=D1&n_zones=3"
```

## 回测与验证

项目内置了完整的回测评测框架：

```bash
# 快速冒烟测试（20 只股票）
python scripts/run_eval.py --quick

# 完整评测（200 只股票）
python scripts/run_eval.py
```

输出包含：
- `levels.parquet`：逐关键位明细
- `geo.parquet`：逐决策点几何精度
- `report.txt`：汇总报告

关键算法改进均有实测数据支撑，详情见源码内 `OPTIMIZATION_PLAN.md` 及各模块 docstring。

## 技术栈

- **后端**：Python + Flask
- **核心算法**：Pandas / NumPy / SciPy
- **前端**使用原生 HTML 和 TradingView Lightweight Charts 5.3.0。价格走势使用官方蜡烛图、EMA20、成交量副图和支撑阻力价格带。图表脚本随应用本地分发。[TradingView Lightweight Charts](https://tradingview.github.io/lightweight-charts/)
- **数据格式**：Parquet

## 开源许可

本项目采用 [GNU General Public License v3.0](LICENSE)。

## 免责声明

本工具输出的支撑/阻力位及概率统计仅用于技术研究和辅助决策，不构成任何投资建议。市场有风险，交易需谨慎。
