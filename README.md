# FastSync

高性能跨服务器 Minecraft 玩家数据同步插件，支持 Paper / Folia 后端和 Velocity 代理端。采用 NBT 字节流序列化 + LZ4/ZSTD 压缩 + MySQL 持久化 + Redis 分布式锁协调，通过 fencing token + 版本号 CAS 保证数据一致性。

## 核心特性

### 数据安全

- **Dynamo 风格乐观并发控制**：版本号 CAS + fencing token 双重校验，防止脑裂写覆盖
- **DB 时间锁过期**：锁过期判断使用 MySQL `UNIX_TIMESTAMP()`，不依赖各节点 JVM 本地时钟，消除时钟漂移问题
- **Session ID 防重入**：同一服务器的快速重连不会被旧 session 干扰
- **冲突快照**：写冲突时自动保存旧版本快照，支持人工恢复
- **登录背压**：`loginLoadSemaphore` 限制并发加载数，登录风暴时快速拒绝而非排队拖死 DB
- **生产安全校验**：启动时拒绝 root/password 默认密码、拒绝远程明文连接、拒绝 cluster-id 与默认 table-prefix 的危险组合

### 性能优化

- **专用线程池**：主 async executor（bounded queue + AbortPolicy）+ finalSaveExecutor（QUIT/SHUTDOWN 专用通道）+ opLog executor（单线程审计日志）
- **Dirty Tracking**：事件驱动标记变更组件，周期保存跳过未变更部分，减少 80-95% 序列化成本
- **组件存储**：按组件写入独立行（inventory/vitals/exp/pdc...），而非每次全量 Blob
- **配置感知采集**：关闭某同步项真正跳过采集和序列化，而非仅跳过写入
- **可选 LZ4 / ZSTD**：v2 格式头自描述算法，兼容读取 v1 LZ4；LZ4 走热路径，ZSTD 提供更高压缩率
- **心跳批量刷新**：单 JDBC batch 刷新所有在线玩家锁，500 玩家 p99 < 100ms

### Folia 兼容

- **SchedulerUtil 抽象层**：自动检测 Folia 调度器，`runGlobal`/`runEntity`/`runRegion` 统一调度
- **WorldSaveEvent 线程安全**：用 `runGlobal` 包裹 `Bukkit.getOnlinePlayers()`
- **entity/region 线程零 DB I/O**：所有 JDBC 操作都在 async executor 上执行

### Redis 协调

- **RTopic Pub/Sub**：锁释放通知（fire-and-forget，低延迟）
- **RStream 可靠事件**：关键事件至少一次交付 + XAUTOCLAIM 恢复（消费者崩溃后自动重新投递）
- **MAXLEN 裁剪**：XADD 时自动裁剪旧条目，防止 Redis 内存无限增长（默认 100,000 条上限）
- **健康检查缓存**：`isHealthy()` 缓存 2 秒，避免登录风暴时频繁 ping Redis

## 架构

### 五层分离

| 层 | 技术 | 职责 |
|---|---|---|
| **序列化** | Sparrow-NBT + Paper `ItemStack.serializeItemsAsBytes()` | 整组物品直接写 NBT byte[]，无 String/base64/Kryo/Gson |
| **压缩** | `lz4-java` + `zstd-jni` | NBT byte[] → v3 自描述 LZ4/ZSTD Blob；旧信封直接拒绝 |
| **存储** | MySQL 8.0+ + jOOQ DSL + HikariCP | 乐观并发写入，`WHERE version=? AND fencing_token<=?` CAS |
| **协调** | Redis 6.2+ + Redisson | RTopic 锁通知 + RStream 可靠事件 |
| **日志** | 纯 Java NIO `FileChannel` | 每玩家独立 append-only 顺序文件日志 |

Paper 的单物品 NBT 内含 Minecraft `DataVersion`，读取时由服务端 DFU 转换到当前版本；FastSync 额外使用统一的 v3 数据库、payload、压缩信封和 WAL 代际，不把 NBT 转成 String。参见 [Paper ItemStack 二进制 API](https://jd.papermc.io/paper/1.21.11/org/bukkit/inventory/ItemStack.html)。

### 安全模型

核心安全边界在**数据库层**，不在 Redis：

```
玩家登录 (AsyncPlayerPreLoginEvent，事件返回前阻塞登录)
  ↓
loginLoadSemaphore.tryAcquire()  ← 登录背压
  ↓
acquireLock: INSERT ... ON DUPLICATE KEY UPDATE
  fencing_token = IF(locked_at IS NULL OR locked_at < expiredTime,  ← DB 时间
                     LAST_INSERT_ID(fencing_token + 1), fencing_token)
  ↓
loadPlayerData: SELECT data, version, checksum, ... FROM player_data
  ↓ decompress + deserialize
applyPlayerData: 对启用组件执行完整替换
  ↓
玩家退出 (PlayerQuitEvent)
  ↓
每 UUID 公平存储队列: CAS 写入 + 释放锁
  WHERE uuid=? AND version=? AND fencing_token=? AND locked_by=? AND lock_session_id=?
  ↓
Redis RStream: 发布 PLAYER_CHECKOUT 事件 → 其他服务器收到通知
```

Redis 只负责协调（通知谁该重试），数据库的 fencing token + version CAS 才是防脑裂写覆盖的真正保障。

### 线程模型

| 线程 | 用途 | DB I/O |
|------|------|--------|
| Paper 主线程 / Folia region 线程 | 事件采集、数据应用 | 禁止 |
| Folia global 线程 | `Bukkit.getOnlinePlayers()` 快照 | 禁止 |
| FastSync-Async-N | 主保存线程池（periodic/death/world_save） | 允许 |
| FastSync-FinalSave-N | QUIT/SHUTDOWN 最终保存专用 | 允许 |
| FastSync-OpLog-1 | 操作日志写入 | 无（纯文件 I/O） |
| AsyncPlayerPreLoginEvent 线程 | 登录加载（受 semaphore 限制） | 允许 |

## 支持版本

| 运行环境 | 版本 |
|---|---|
| Paper / Folia | **1.21.11–26.2**（同一 Java 21 字节码 JAR；双 API 编译 + 双真实服务端 E2E） |
| Velocity | 3.5.0-SNAPSHOT（官方只发布 snapshot） |
| JDK | Paper 1.21.11 使用 21+；Paper 26.2 服务端要求 25+ |
| MySQL | 8.0+（或 MariaDB 兼容） |
| Redis | 6.2+（可选但强烈建议） |

## 安装

### 1. 准备依赖

- MySQL 8.0+
- Redis 6.2+（可选但强烈建议）

### 2. 安装后端插件

将 `build/libs/FastSync-1.0.0.jar` 放到每个 Paper/Folia 服务端的 `plugins/` 目录。该文件是 thin JAR；Maven Central 依赖由 Paper 在首次启动时自动下载，Sparrow 依赖由 FastSyncPluginLoader 从 Momirealms 仓库解析。无需 `--add-opens` 或任何 JVM 参数。

同一 FastSync 集群应运行相同 Minecraft 数据版本。插件本身可分别运行于 1.21.11–26.2，但原生 ItemStack codec 无法保证把 26.2 新物品/组件无损降级到 1.21.11；不要让不同 Minecraft 版本共享同一个 `cluster-id` 数据命名空间。

### 3. 安装 Velocity 代理插件（可选）

代理插件不是必须的。后端插件可独立运行。安装后获得：
- `/fastsync status`：代理端聚合查看所有后端健康状态
- `/fastsync players`：查看所有玩家当前所在子服
- handoff 通知：代理记录切服关系并通知新后端；锁等待与最终放行由后端登录门禁完成

### 4. 基本配置

首次启动后编辑 `plugins/FastSync/config.yml`：

```yaml
server-name: "survival-1"    # 每个子服唯一标识
cluster-id: "survival-main"  # 同一逻辑集群保持一致，不能为空

database:
  host: "mysql.example.com"
  port: 3306
  database: "minecraft"
  username: "fastsync"
  password: "YOUR_PASSWORD"

redis:
  enabled: true
  host: "redis.example.com"
  port: 6379
```

所有子服的 `database` 和 `redis` 必须指向同一套服务。`server-name` 必须各不相同。

## 配置详解

### 数据库 (`database:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `type` | `mysql` | 数据库类型（mariaDB 兼容） |
| `host` | `localhost` | MySQL 主机地址 |
| `port` | `3306` | MySQL 端口 |
| `database` | `minecraft` | 数据库名 |
| `username` | `root` | 数据库用户名 |
| `password` | `password` | 数据库密码 |
| `table-prefix` | `fastsync_` | 表名前缀，仅允许字母数字下划线。多集群共用同一 MySQL 时必须各不相同 |
| `pool-size` | `10` | HikariCP 连接池大小 |
| `queue-capacity` | `256` | async executor 队列容量，满时 AbortPolicy |
| `connection-timeout` | `10000` | 连接超时（ms） |
| `idle-timeout` | `300000` | 空闲超时（ms） |
| `max-lifetime` | `1800000` | 连接最大生命周期（ms） |
| `leak-detection-threshold` | `60000` | 泄漏检测阈值（ms） |
| `parameters` | `sslMode=DISABLED&...` | JDBC 参数。不要用 `autoReconnect`。TLS 用 `sslMode=REQUIRED` |
| `allow-insecure-remote` | `false` | 远程明文连接开关。默认拒绝非回环 + DISABLED 的组合 |

### Redis (`redis:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `false` | 关闭后退化为 DB 轮询 |
| `host` | `localhost` | Redis 主机 |
| `port` | `6379` | Redis 端口 |
| `password` | `""` | Redis 密码 |
| `database` | `0` | Redis 数据库编号 |
| `ssl` | `false` | SSL 加密 |
| `timeout` | `5000` | 连接超时（ms） |
| `channel-prefix` | `fastsync:lock:` | Pub/Sub 频道前缀 |
| `streams-enabled` | `true` | Redis Streams 可靠事件 |
| `stream-maxlen` | `100000` | Stream 最大条数，0 = 不裁剪 |
| `stream-trim-approx` | `true` | 近似裁剪（~MAXLEN），性能更好 |

### 同步设置 (`sync:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `sync-inventory` | `true` | 同步背包 |
| `sync-ender-chest` | `true` | 同步末影箱 |
| `sync-health` | `true` | 同步血量 |
| `sync-food` | `true` | 同步饥饿值 |
| `sync-experience` | `true` | 同步经验 |
| `sync-potion-effects` | `true` | 同步药水效果 |
| `sync-game-mode` | `true` | 同步游戏模式 |
| `sync-fire-ticks` | `true` | 同步火焰 tick |
| `sync-air` | `true` | 同步氧气值 |
| `sync-advancements` | `true` | 同步成就 |
| `sync-statistics` | `true` | 同步统计 |
| `sync-attributes` | `true` | 同步属性基础值（Paper API 无法区分永久/临时 modifier，故不复制 modifier） |
| `sync-flight` | `true` | 同步飞行状态 |
| `sync-pdc` | `true` | 同步 PersistentDataContainer |
| `sync-location` | `false` | 同步位置（需同世界名+UUID 匹配） |
| `lock-timeout` | `60` | 锁超时（秒），使用 MySQL DB 时间 |
| `heartbeat-interval-seconds` | `10` | 心跳间隔（自动校正 ≤ lock-timeout/3） |
| `lock-retry-interval-ms` | `300` | 锁重试间隔 |
| `lock-max-retries` | `15` | 锁最大重试次数 |
| `clear-before-apply` | `true` | 应用前清空（防复制） |
| `periodic-save` | `true` | 周期保存开关；用于限制异常崩溃时的未落盘窗口 |
| `periodic-save-interval-seconds` | `60` | 周期保存间隔 |
| `periodic-save-batch-size` | `10` | 每批保存玩家数 |
| `max-concurrent-loads` | `min(pool-size-3, 6)` | 最大并发登录加载 |
| `save-on-death` | `false` | 死亡时保存 |
| `save-on-world-save` | `false` | 世界保存时触发 |
| `cancel-commands-while-locked` | `false` | 加载中禁止命令 |

### Dirty Tracking (`sync.dirty-tracking:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `true` | 事件驱动脏标记 |
| `validation-interval` | `5` | 每 N 次保存做一次完整校验 |

### 组件存储 (`sync.component-storage:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `true` | 组件级写入；选择性采集 + 单事务 fenced CAS，关闭后仍安全读取已有 overlay |
| `batch-size` | `15` | 每事务最大组件数 |

### 关闭超时 (`shutdown:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `pending-save-timeout-ms` | `30000` | 等待 pending 保存完成（ms），最小 5000 |
| `final-save-executor-timeout-seconds` | `30` | final-save executor 关闭超时（秒），最小 5 |

### PDC (`pdc:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `mode` | `registered-only` | `off` / `safe-all-paper`（Paper 1.21.11–26.2 公开 API）/ `registered-only`（推荐） |
| `clear-before-restore` | `true` | safe-all-paper: true=全量同步, false=合并 |
| `registered-keys` | `[]` | registered-only 模式下的 key 列表，格式 `namespace:key=TYPE` |

### 快照 (`snapshot:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `true` | 冲突快照开关 |
| `max-snapshots` | `16` | 每玩家最大快照数 |
| `backup-frequency-ms` | `14400000` | `save-trigger` 命中后的每玩家最小快照间隔（4 小时；设为 0 不限频） |
| `save-trigger` | `disconnect,shutdown` | `never` / `always` / 逗号分隔原因列表 |

### 集群 (`cluster-id`)

```yaml
cluster-id: "survival-main"
```

`cluster-id` 是必填的集群身份：它同时进入数据库复合主键，并隔离 Redis topic、stream 与 consumer group。同一逻辑集群的所有后端必须使用相同值；不同集群可在同一数据库与默认 `fastsync_` table-prefix 下安全共存。

### 操作日志 (`operation-log:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `true` | 每玩家 append-only 操作日志 |
| `retention` | `100` | 每玩家最大条目数 |

### 延迟监控 (`latency:`)

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `false` | p50/p99/p99.9 百分位统计 |
| `window-size` | `1000` | 滑动窗口样本数 |

## 管理命令

| 命令 | 说明 |
|------|------|
| `/fastsync reload` | 事务式热重载；心跳/周期保存会重排，DB、cluster、Redis、线程池等启动期参数变化会拒绝并提示重启 |
| `/fastsync status` | 查看 DB/Redis 状态、在线玩家、pending 数、final-save 队列/fallback 计数、OpLog 状态、HikariCP 池、延迟百分位 |
| `/fastsync debug` | 开关本次运行期调试模式（持久化请编辑 config.yml） |
| `/fastsync saveall` | 强制保存所有在线玩家（Folia 安全两阶段） |
| `/fastsync log <player> [n]` | 查看玩家操作日志（默认 20 条，最多 50） |

权限：`fastsync.admin`（默认 op）。命令别名：`/fsync`、`/fs`。

## 构建

```bash
git clone --recursive https://github.com/EllanServer/FastSync.git
cd FastSync

# 如果子模块为空
git submodule update --init --recursive

# 构建并测试
./gradlew build

# 完整 CI 流水线
./gradlew ci

# 仅运行故障注入压测（需要 Docker）
./gradlew stressTest

# 对照最新支持端 Paper API（需 JDK 25）
./gradlew clean compileJava compileTestJava -Ppaper.version=26.2.build.40-alpha

# LZ4/ZSTD、checksum、事件编码 JMH
./gradlew jmhBenchmark
```

产物：
- `build/libs/FastSync-1.0.0.jar`：Paper/Folia 后端插件
- `build/libs/FastSync-Proxy-1.0.0.jar`：Velocity 代理插件

## 数据库表结构

当前存储代际为 **v3**，使用 Paper 批量物品 NBT 格式，与 v2 不兼容。启动时发现旧 `schema_version` 会只读拒绝，不会迁移、覆盖或删除旧表；v1/v2 final-save WAL 也会保留并拒绝自动重放。升级时必须先停止所有 FastSync 节点，备份旧库并归档旧 WAL 目录，再切换到新的空数据库或 `table-prefix` 和新的空 WAL 目录；不要删除尚未人工恢复的旧 WAL，也不要让 v2/v3 节点同时写同一组表。

### `player_data` 表

```sql
CREATE TABLE fastsync_player_data (
    uuid                VARCHAR(36) NOT NULL,
    data                LONGBLOB NOT NULL,
    version             BIGINT NOT NULL DEFAULT 0,
    checksum            BIGINT NOT NULL DEFAULT 0,
    fencing_token       BIGINT NOT NULL DEFAULT 0,
    locked_by           VARCHAR(64) DEFAULT NULL,
    locked_at           BIGINT DEFAULT NULL,
    lock_session_id     VARCHAR(64) DEFAULT NULL,
    last_server         VARCHAR(64) DEFAULT NULL,
    last_updated        BIGINT NOT NULL DEFAULT 0,
    component_bitmap    BIGINT NOT NULL DEFAULT 0,
    component_generation BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (uuid),
    INDEX idx_locked (locked_by, locked_at)
);
```

### `player_component` 表（Phase 2）

```sql
CREATE TABLE fastsync_player_component (
    uuid        VARCHAR(36) NOT NULL,
    component   VARCHAR(32) NOT NULL,
    generation  BIGINT NOT NULL DEFAULT 0,
    data        LONGBLOB NOT NULL,
    version     BIGINT NOT NULL DEFAULT 0,
    checksum    BIGINT NOT NULL DEFAULT 0,
    updated_at  BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (uuid, component),
    INDEX idx_uuid_generation (uuid, generation)
);
```

## 灰度上线建议

### 推荐第一波配置

```yaml
production:
  enabled: true
  require-redis: true

redis:
  enabled: true
  streams-enabled: true

sync:
  periodic-save: true
  periodic-save-interval-seconds: 60
  dirty-tracking:
    enabled: true
  component-storage:
    enabled: true
  sync-location: false

final-save:
  spool:
    enabled: true
    fsync: true
    replay-on-startup: true

snapshot:
  enabled: true
  save-trigger: "disconnect,shutdown"
```

生产模式会拒绝关闭周期保存、校验和、WAL fsync/启动回放、冲突快照或备份快照，也会在启动回放后仍有 pending/failed WAL 记录时拒绝开放登录。`retain-failed-days` 必须为 `0`（永久保留）；先完成恢复和留档，再由管理员清理记录，避免用新会话覆盖尚未恢复的最终状态。WAL 目录必须放在支持原子替换和目录 fsync 的本地文件系统（如 ext4/xfs），不要放在 NFS/CIFS/FUSE 网络挂载上。

插件内快照不能替代数据库级灾备。生产模式要求 MySQL 使用 `innodb_flush_log_at_trx_commit=1`、`log_bin=ON` 和 `sync_binlog=1`，并校验 `serialization.max-wrapped-bytes` 小于当前会话 `max_allowed_packet` 且保留 64 KiB 协议余量。MySQL 8 的默认包上限通常是 64 MiB，旧版本常见的 4 MiB 不是 `LONGBLOB` 固有限制；FastSync 默认仍只允许 2.5 MiB wrapped payload。参见 [MySQL Packet Too Large](https://dev.mysql.com/doc/refman/8.0/en/packet-too-large.html)、[MySQL Backup and Recovery](https://dev.mysql.com/doc/refman/8.4/en/backup-and-recovery.html) 与 [Point-in-Time Recovery](https://dev.mysql.com/doc/refman/8.4/en/point-in-time-recovery-binlog.html)。

安全边界：final-save WAL 保护已经进入最终保存流程的数据；若进程被强杀或整机断电，尚未到达周期保存点的纯内存变化仍可能暴露在最多 60 秒的窗口内。FastSync 当前不宣称整机故障下的绝对 RPO=0；要做到这一点，需要完整覆盖所有玩家变更的逐变更持久化日志，并复制到独立故障域。

### 上线前必须压测的 5 个场景

1. 100 人同时登录
2. 100 人同时退出
3. 玩家 A 服退出后 1 秒内进 B 服
4. MySQL 暂停 10-30 秒后恢复
5. Redis 暂停 10-30 秒后恢复

### 重点观察指标

- `/fastsync status` 中的 `finalSaveSyncFallbackTotal`：> 0 说明 DB 或队列不健康
- `pending saves` / `pending loads`：不应持续增长
- `DB pool waiting`：不应 > 0
- `protection mode`：不应频繁激活
- `conflict snapshot` 数量：不应大量出现

## 故障注入测试

项目包含 FoundationDB 风格的确定性仿真测试（`src/test/java/com/fastsync/stress/FaultInjectionStressTest.java`），覆盖：

- 同 UUID 双服登录拒绝
- 旧 fencing token 写入被拒
- QUIT 成功后锁释放
- QUIT 失败后锁不释放
- 周期保存与 QUIT 保存交错
- DB 延迟 + 随机失败下的 50 玩家高并发
- 服务器崩溃后锁恢复

```bash
./gradlew stressTest
```

## 性能基准

以下是 2026-07-10 的本机代表值；绝对值随 CPU/JIT/文件系统变化，CI 主要约束回归：

| 组件 | 256 KiB 压缩 / 解压 | 压缩率 |
|------|----------------------|--------|
| LZ4 | 2,637 / 525 MB/s | 25.2x |
| ZSTD level 3 | 697 / 944 MB/s | 38.9x |

同轮 CRC32 为 7,601 MB/s，StreamEvent `toMap + fromMap` 为 250,314 ops/s。完整参数矩阵运行 `./gradlew jmhBenchmark`。

操作日志复用最多 128 个 LRU `FileChannel` 后，单线程逐条提交从约 4,844 提升到 43,261 ops/s（约 8.9x），四线程提交约 84,929 ops/s。批量物品格式仅计算外层 NBT 包装时，36 槽在 256 B、4 KiB、64 KiB/槽下分别由 220,107 / 17,201 / 779 提升到 307,803 / 19,212 / 842 ops/s。Paper 的公开 bulk API 内部仍逐件调用 `serializeAsBytes()`；这些数字只代表 FastSync 外层从每槽 NBT tag 改为一个容器的收益，不代表物品 codec 次数下降。

## 常见问题

**Q: 不使用 Redis 可以吗？**
A: 可以。关闭 `redis.enabled` 后退化为数据库轮询，延迟和数据库负载都会增加。

**Q: 玩家跨服时数据被覆盖怎么办？**
A: 版本号 CAS + fencing token 双重校验防止覆盖。冲突时自动保存快照，可用 `/fastsync log <player>` 查看。

**Q: 多集群共用一个 MySQL 怎么办？**
A: 每个集群必须使用不同的 `table-prefix`（如 `survival_`、`creative_`）或不同的 `database`。cluster-id 只隔离 Redis 消息。非空 cluster-id + 默认 `fastsync_` 前缀会被拒绝启动。

**Q: 需要给 Paper/Folia 节点配 NTP 吗？**
A: 不再是硬性要求。锁过期使用 MySQL 服务器时间（`UNIX_TIMESTAMP`），不依赖各节点 JVM 时钟。但建议 MySQL 和 Redis 配置 NTP。

**Q: Folia 上有注意事项吗？**
A: 插件已自动适配 Folia 区域调度器，无需额外配置。

**Q: 操作日志文件在哪？**
A: `plugins/FastSync/data/player-log/{uuid}.log`，每玩家独立 append-only 文件。可安全删除整个目录清理历史。

**Q: component-storage 可以关闭吗？**
A: 可以。关闭只停止新组件写入；已有 bitmap overlay 仍会被读取，随后一次 full save 会安全折叠回 baseline Blob，不会回滚到旧数据。

**Q: 为什么不把玩家数据改成 Protobuf？**
A: 物品主体已经是 Paper/Minecraft 原生二进制 NBT，外套 Protobuf 不会消除 NBT 编码，只会增加一层 schema 和运行时。Protobuf 更适合 Tachyon 那类 gRPC 自定义组件协议；FastSync 当前直接批量编码物品并写入 `LONGBLOB`。

## 致谢

### 理论参考

- **Dynamo**（Amazon SOSP 2007）— 乐观并发控制，版本号 CAS，primary-key-only access
- **Kleppmann "Designing Data-Intensive Applications"** — Fencing token 防脑裂写覆盖
- **FoundationDB**（SIGMOD 2021）— 确定性仿真测试，读写路径分离
- **DynamoDB**（USENIX ATC 2022）— 公平性限流，尾延迟 SLA
- **Google "The Tail at Scale"** — p99/p99.9 监控
- **Spanner**（Google）— 自增 ID 排序而非墙钟时间戳
- **Nakama Storage Engine** — collection/key/version 组件存储模型
- **Unity Cloud Save** — write lock 语义
- **PlayFab Player Data** — additive update / DataVersion

### 依赖项目

| 项目 | 用途 |
|------|------|
| [Redisson](https://github.com/redisson/redisson) | Redis 分布式协调 |
| [jOOQ](https://github.com/jOOQ/jOOQ) | 类型安全 SQL DSL |
| [LZ4 Java](https://github.com/yawkat/lz4-java) | LZ4 压缩 |
| [zstd-jni](https://github.com/luben/zstd-jni) | ZSTD 压缩 |
| [HikariCP](https://github.com/brettwooldridge/HikariCP) | JDBC 连接池 |
| [Sparrow-NBT](https://github.com/MrCraftCod/Sparrow) | NBT 序列化 |
| [PaperMC](https://papermc.io/) | Paper / Folia API |
| [Velocity](https://papermc.io/software/velocity) | Velocity 代理 API |

## 许可

MIT License
