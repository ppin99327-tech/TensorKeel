# PostgreSQL / 跨站容灾执行清单（需要真实 PG 环境验收）
0.12 提供 SQLite 实际备份、外部对象完整性校验、恢复库锁定与人工提升；以下 PostgreSQL 步骤只在已授权独立测试集群执行，尚未验证。
- 本站 HA：0.6 CNPG 三节点同步复制与 failover quorum；同步复制不等于跨站灾备。
- 异地备份：由 DBA 配置 CNPG 持续 WAL 归档与外部备份仓库，基于目标 RPO/RTO 演练 PITR，并独立保留结果对象的版本/快照。对象的生命周期不得早于任何可恢复 DB 快照。
- 逻辑演练选用已安装、兼容版本的 pg_dump --format=custom 与 pg_restore --exit-on-error --single-transaction；认证用受控环境（PGSERVICE / PGPASSFILE），不得将凭据写入清单或备份。DB 状态与不可变对象引用需要在一致快照中核对；恢复到新隔离库，禁止覆盖活动主库。
- 先停止旧站 API 流量、Worker 入口和数据库可写路径，确认不会双主，网络/凭据/基础设施 fencing；按恢复点冻结未知 queued/running 作业，拒绝重放历史推理，废弃所有旧 lease，检查对象校验和 idempotency ledger。用户确认源站已隔离后在新站显式提升。真实 PostgreSQL 自动化尚未实现，不直接将 SQLite 工具用于 PG。
- 生产必须做跨站故障演练并记录 RTO 和 RPO、带外 fencing 证据、同步写保障、恢复对象校验、网络隔离、加密、对象锁定和保留期限。

## 0.29 verified logical recovery path

The checklist above remains the production physical/PITR requirement. The application-level same-major logical path now has an actual test and operator workflow: see [docs/pg-logical-recovery.md](../docs/pg-logical-recovery.md). It uses a trusted HMAC-authenticated data-only PostgreSQL archive and existing immutable result storage, a brand-new guarded target DB, explicit external fencing evidence, and no unknown-job replay. Do not use the SQLite recovery tool on PostgreSQL; do not substitute logical recovery for agreed production WAL/PITR.
