# TensorKeel 中文简介

原项目名 GPU Fabric；自 0.44 起采用 TensorKeel 品牌。现有 API 路径、Kubernetes chart/资源名、环境变量与存储协议标识仍兼容，不要求迁移已有配置。

面向 Kubernetes 中可信应用的 NVIDIA 整卡资源池和企业级应用调度平台。

**1.0.0-rc2 仅源码技术预览版，原创源码 Apache-2.0。R13 单卡及双 RTX A6000 参考验收通过；非生产认证。**

最新实测：595/595 次本地非GPU测试，591个唯一用例；额外21项PG18复测；6项实际浏览器套件；同卡软件切片8/8、整卡Worker TLS+PG 11/11、双卡16/16及独立NCCL两卡参考计算通过。没有硬件级显存或SM隔离，不等于跨主机RDMA、真实128卡、当前OCI镜像或生产认证。参阅[当前版本验收证据和限制](rc2-release-notes.md)。以下版本记录均为历史材料。

本预览仅供本地可信 CPU 参考评估和模拟控制台，不提供 OCI 镜像、模型权重及生产部署支持。源码中的未验收构建配方、依赖锁仅供审核；不要构建、拉取或启动 vLLM、SGLang、distributed、development 等未经完整验收的镜像。发布仓库禁用 Actions，完整企业门禁仍在私有验证中执行。最终源码的完整托管 CI 尚未全部通过；上游依赖安全问题、第三方权利及各目标市场 FTO 审查仍未解决，不代表商业或专利许可。

本候选包括 [企业级专项验收范围](rc2-qualification.md) 与 [租户、模型和 Worker 资源核算](resource-accounting.md)；估算成本、未计价和未归因数据明确标注，不冒充真实GPU成本。

一个 Worker 独占一张物理卡，由 Hub 将受支持的应用任务分配至合适的 Worker。
支持逻辑配额、队列公平性、批处理、租约隔离、结果幂等、租户治理、成本和 SLA
估算、四语运维界面、PostgreSQL 高可用、存储恢复、严格网络策略与监控告警。
不提供虚拟 GPU、任意 CUDA 容器的透明显存切片、MPS/MIG 或透明显存交换。

## 0.38.2 首次上手与发版准备

新增真实本地 CPU API 演示、租户客户端与 Git 文件清单校验。见[首次运行手册](first-run.md)、[首次公开发版核对表](first-public-release.md)。仅技术预览，不宣称生产认证。

## 0.38.1 非 GPU 发版验收

见[验收结果与未决门禁](non-gpu-release-qualification.md)。本版重点是实测控制面、数据库、TLS 对象存储、监控、部署 API、浏览器及源码交付；修复安全和配置缺陷。不将历史 GPU、镜像扫描或物理容灾证据视为当前版本通过。

## 0.38 同卡异构模型片（实验性）

同一物理卡可配置不同审核模型 profile，按租户分别绑定模型/Tokenizer/KV 预算，
软件片进程独立加载/故障恢复/闲置回收。增加只读重新分配规划和受权实机资格验收工具；
配置层覆盖1–128卡和2/4片情形，不等同于真实硬件规模验收。详见[技术方案](heterogeneous-model-slices.md)。

## 0.37 独立模型片与生命周期（实验性）

每张卡同一审核模型配置，多个独立租户实例，分别预留模型、固定 KV 与运行空间，
按需启动、独立健康检查、故障重建、闲置回收及无法确认清理时阻断。当前非流式请求，
真实本地两个模拟引擎进程验收，不冒充 vLLM 真模型/CUDA 或硬件隔离。见[方案与验收边界](vllm-software-slices.md)。

## 0.36 软件隔离切分原型（实验性）

一个父 Worker 独占整张物理卡，按租户划定软件片预算，独立可信计算子进程。
四片 CPU/HTTP 实际演练，杀死单片子进程时另外三片结果正常；CUDA 进程使用公开的 PyTorch
应用 allocator 上限。不是硬件显存、SM 或故障隔离，不支持任意 CUDA 容器，
没有实机 CUDA 切分验收；非商业模式才能开启。见[详细方案](software-slices.md)。

## 0.35.1 尾延迟专项试验

小队尾部使用同一 Worker 会话近期成功租约时间、KV 估算余量、短暂静默和严格等待上限，选择是否由低压力快 Worker 完成收尾。24 组稳定模拟对照中，混合场景普通租户 P95 从 15 降至 12 tick；突然变慢的压力场景有延迟和总耗时回归。因此选项默认关闭，商业模式禁止启用；不能作为真实 GPU 性能结论。见[试验与边界](dynamic-vllm-scheduling.md)。

## 0.35 四阶段本地交付验收

- [一键离线诊断、安装和回退](offline-delivery.md)，真实 CPU 进程版切换、账本结果与幂等性。
- [企业集成演练](enterprise-local-acceptance.md)：模拟 1–128 卡的多档规模，真实本地 HTTP/SQLite/POSIX 结果及故障隔离。
- [实机负载验收客户端](live-workload-benchmark.md)：固定负载，显式授权真实模型端点后才能运行；记录客户端 P95、服务报告的 TTFT 和 token 统计。
- [可复现源码发布](source-release.md)：明确源码文件清单，确定性 ZIP、完整性校验和独立发布门禁。

## 0.34 基础能力（本地开发候选版）

- GPU Worker 离线镜像准备、精确依赖锁、运行时校验、镜像 SBOM 与漏洞扫描门禁。
- 模型/KV 压力感知调度、租户任务量配额、混合长度批处理；默认不开启新策略。
- OAuth2 在线令牌检查及组织级授权边界；真实外部 IdP 尚待验收。
- 多故障域备用容量与维护计划；离线计算，不是自动生产切换。
- 本地对照基准：`python3 benchmark_vllm_policy.py`。使用模拟引擎压力，不能代替 GPU 吞吐测试。

以上新增模块尚未在真实 GPU/生产 Kubernetes 中复验，历史验收与当前候选版分开记录。

## 本地运行

Python 3.10+；UI 测试需要 Node.js。CPU 参考路径不需要 GPU 或云账号。

```sh
python3 quickstart.py
make smoke
python3 demo_console.py
```

第一条命令实际启动独立 Hub 和两个 CPU Worker，通过 HTTP 完成矩阵计算并验证幂等。
演示控制台的 128 卡库存为模拟数据，仅供本机体验，不等于真实 GPU 验收。

## 部署与验证

- [部署方式](deploy.md)、[API](api.md)、[PG-only CPU 镜像](pg-only-runtime.md)
- [严格网络策略和 TLS](strict-network.md)、[监控](monitoring.md)
- [滚动升级](worker-rollout.md)、[PostgreSQL 逻辑容灾](pg-logical-recovery.md)
- [企业级验收矩阵](enterprise-acceptance.md)、[实体 GPU 验收](hardware-acceptance.md)
- [发布门禁](readiness.md)、[真实 Kubernetes GPU 验收工具](kube-gpu-gate.md)

目前 0.33 全部 7 项 CI 已通过，真实 PostgreSQL 186 项测试，128 个模拟设备槽位、
256 个实际 CPU HTTP 任务、72 组真实浏览器页面组合、Calico 隔离与 TLS 18 项验收。
两类 PG-only CPU 镜像在当次审计中均无 Critical 或 High 扫描发现。
以上不是实体 128 GPU 压测、物理多机/多机房容灾或实际 GPU 镜像安全验收。

真实 A100 80GB PCIe + PostgreSQL 16.16 同机端到端验收 **11/11** 全通过，5 个 CUDA 任务及完成计数正确，空闲 Worker 被强制停止后 19.991 秒识别离线，新会话/旧会话拒绝及 Hub 重启后的结果持久化通过。完整运行 36.21 秒。[可复现命令、依赖锁和实测证据](a100-single-card.md)。不等于 Kubernetes 真 GPU、多卡性能或物理机故障验证。

本地同时修复验收器对 NaN/负数遥测时效、非法容量、MIG 状态、重复 Worker 和消失计数的错误通过风险。此前 A100 实测为历史记录，新验收器尚未在 GPU 上重跑。

本地新增 Kubernetes 验收工具，逐卡核对设备插件、Node/Pod、实际 GPU UUID、镜像、Hub、PG 账本与逐 Worker 完成数；1–128 卡（每个数值）离线模拟全部通过，尚未在真实 GPU Pod 执行。

正式生产使用仍需要实际多卡硬件、客户网络与身份、模型负载性能、生产容灾、第三方许可
与专利 FTO 审查；Apache-2.0 并不代替这些审核。

## 新增管理模块（0.39.0）

- [网络与 RDMA](rdma-fabric-planning.md)：Linux 链路发现、NUMA/PCI、1–128 卡拓扑规划；实际跨机 RDMA/NCCL 和分布式执行尚未实现/实测。
- [模型安装中心](model-install.md)：固定版本、许可证复核、本地 Safetensors 安装校验及 CLI/GUI，安装不代表上线。

## 0.40.0 企业级模型服务

[企业服务平面](enterprise-serving.md)：审核专用推理副本、受限 OpenAI/Anthropic API、Token 配额、API Key 生命周期、部署版本规划及共享仓库缓存。仅支持 NVIDIA 整卡；实际模型与部署环境仍待验收。

## 0.41.0 P0 上线运维

[四项部署与验收](p0-operations.md)：安全自动扩缩控制器、审核模型上线工作流、专用 NVIDIA 多引擎镜像契约、签名节点纳管。实际 GPU 与 Kubernetes 环境验收仍为独立门禁。

## 0.42.0 企业运维、P1/P2

新增请求缓存亲和、故障域隔离恢复、受控节点准入与多 GPU 独立整卡验收运行器，企业控制台展示运维待办及可解释队列趋势。[验收和边界](p1-p2-qualification.md)。
