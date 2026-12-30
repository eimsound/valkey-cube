# Valkey-Cube 公理设计基线（Axiomatic Design）

> 基线日期：2026-12-30  
> 上游约束：[.agents/PRINCIPLES.md](../.agents/PRINCIPLES.md)（P01–P06）  
> 目标范围：基于 `../Cubebuilder`（.NET 11 Native AOT）构建面向 **Valkey 9.2+** 的生产级 Kubernetes Operator，覆盖 Cluster/Sentinel 部署、多分片多副本、自动故障转移、在线扩缩容、滚动升级、主节点自动回切、PVC 持久化、TLS/mTLS、ACL、Prometheus Exporter、拓扑感知调度、动态配置更新、原生备份恢复与自动弹性伸缩。

---

## 1. 硬约束（Constraints, Cs）

- **C1（运行时与编译）**：目标框架 `.NET 11`，基于 `../Cubebuilder`（`KubeMachinery`、`ControllerRuntime`、`ControllerTools.Cli`）；所有发布二进制（Operator 本体与 `valkey-tool`）开启 `PublishAot=true`、`TreatWarningsAsErrors=true`、`TrimmerSingleWarn=false`，严禁出现或压制任何 `IL2xxx`/`IL3xxx` 告警。
- **C2（目标引擎版本）**：仅支持 **Valkey 9.2+**（依赖 `CLUSTER MIGRATESLOTS ... AUTH`、`INFO TLS`、双端 `tls-auto-reload-interval`、`SENTINEL FAILOVER COORDINATED` 与 RDB `VALKEY081` 协商）；不兼容 Redis OSS 或 Valkey 9.2 以下版本。
- **C3（数据面形态）**：官方 `valkey/valkey:9.2+` 镜像，不在数据 Pod 驻留自研 Agent Sidecar；仅通过只读 `/bin/sh` 启动守卫（非 root UID/GID、`umask 077`）做轻校验后 `exec valkey-server`；按需挂载标准 `oliver006/redis_exporter` Sidecar（P03）；备份与冷恢复通过短命 `Job` / `InitContainer` 执行，物理/AOF/百 GB 级快照走 CSI `VolumeSnapshot`。
- **C4（协议与依赖边界）**：控制面与无盘 `PSYNC` 备份共用自研受限单连接 `Socket`/`SslStream` RESP3 适配器（无多路复用、无 Pub/Sub、无槽路由、无隐式重连/重试、无未授权节点发现）；对象存储使用已实测 0 AOT 告警的 `AWSSDK.S3 4.1.100.3`。
- **C5（API 与所有权边界）**：API 组为 `valkey.valkey-cube.io/v1alpha1`；顶层拆为独立 `ValkeyCluster`（仅分片）与 `ValkeySentinel`（自含主从数据节点 + 哨兵组），两者均暴露 `/scale` 子资源映射到各自弹性只读池 `spec.readReplicas`；外围 `ValkeyUser`、`ValkeyBackup`、`ValkeyScheduledBackup`、`ValkeyRestore` 通过同命名空间不可变 `targetRef`（`kind` + `name`）引用并在执行前锁定目标 UID（P04）；所有 CR 启用 Cubebuilder `--ssa`，严格分离 GitOps、HPA `/scale`、分片规划器与控制器的 `fieldManager`（P05）；子资源命名按 Kind + UID/代次隔离防同名碰撞；PVC 默认保留不挂级联 GC ownerRef（P06）。
- **C6（Cubebuilder 与准入边界）**：
  - `/scale` 必须用 `[KubebuilderSubresourceScale]` 特性声明（`FakeClient` 仅识别 CLR 元数据），且仅映射弹性只读池；HA 分片与哨兵 PDB 必须使用非重叠**整型 `minAvailable`**（避免 K8s Disruption Controller 按只读 `/scale` 误算 `maxUnavailable`）；
  - `Status` 字段保持可空，`Conditions` 显式标注 `ListType="map"` + `ListMapKeys=["type"]` 以支持 SSA 局部状态补丁；
  - 初期不建空 Mutating Webhook，默认值与跨字段规则优先走 OpenAPI 默认值与 CEL；仅对超出 CEL 表达范围的 `ValkeyCluster`、`ValkeySentinel`、`ValkeyUser` 启用 Validating Webhook（且尽量限定 `CREATE`/`UPDATE`，不做实时外部集群查询）；
  - 可选外部 CRD（`cert-manager.io/v1` `Certificate`、`monitoring.coreos.com/v1` `ServiceMonitor`、CSI `VolumeSnapshot`）通过 `RestMapper.TryMapAsync` + `ApplyConfiguration.FromUnstructured` + Watch 关联 `Secret` 与有界 Requeue 对接（`Watches<UnstructuredObject>` 尚不支持 GVK）；
  - `FakeClient` 不校验真实 PDB 驱逐预算、CEL/准入与真实 `/scale` 冲突（其 `ScaleSubresource` 还会把缺失 desired 补成 1），这些必须在真实 API Server / Kind 集成测试中覆盖。

---

## 2. L1–L2 功能需求与设计参数映射（FR–DP）

| L1 | 功能需求（FR：系统必须做什么） | 设计参数（DP：唯一负责模块/机制） |
|---|---|---|
| **FR1** | **声明式契约、校验与字段所有权**<br>• FR1.1 独立拓扑与运维窄 CRD（`ValkeyCluster`/`ValkeySentinel`/`ValkeyUser`/`ValkeyBackup`/`ValkeyScheduledBackup`/`ValkeyRestore`）与同命名空间不可变 `targetRef`（P04）<br>• FR1.2 OpenAPI 默认值、CEL、双顶层 `/scale`（弹性只读池）、可空 SSA `/status`、有界原子 `status.operation` 检查点与定向 Validating Webhook（P05）<br>• FR1.3 PVC 保留策略（`whenScaled`/`whenDeleted`/`whenReplaced` 默认 `Retain`）与受管配置白名单元模型（标量/累加如 `save`/禁覆盖动态态，P06） | **DP1 `Api` + `Webhooks`**<br>Cubebuilder `--ssa` 强类型 CRD 模型、OpenAPI/CEL 标注、`[KubebuilderSubresourceScale]`、`ApplyConfiguration` 生成代码、配置白名单元模型与 `ValkeyCluster`/`ValkeySentinel`/`ValkeyUser` 校验 Webhook |
| **FR2** | **受控数据面协议与对象存储传输**<br>• FR2.1 单连接单飞 RESP3 适配器（`Socket`/`SslStream`/`PipeReader`、定长受限 RESP3 子集、`AllowTlsResume=false` 完整握手采集叶子证书指纹与序列号）<br>• FR2.2 Valkey 9.2+ 类型化管理命令（`INFO`/`ROLE`/`CLUSTER *`/`SENTINEL *`/`CONFIG *`/`ACL *`/`REPLICAOF`）与 `valkey-tool` 版本化任务参数/产物契约常量<br>• FR2.3 无盘 `PSYNC` RDB 捕获校验与 S3 传输（`REPLCONF version` + `capa eof` + `rdb-only 1` + 滚动 40 字节 `$EOF` 尾 + Jones CRC64 + 字节上限熔断 + `AWSSDK.S3` + 单行 `appendonly.aof.manifest` 冷恢复落盘） | **DP2 `ValkeyCube.Protocol` + `ValkeyCube.Storage`**<br>零外部依赖的 AOT `ValkeyClient` / `Resp3Codec` / `ReplicationTransferClient` / 工具契约常量与 `S3ArtifactStore`，作为 Operator 与 `valkey-tool` 的单一协议真源 |
| **FR3** | **直接工作负载原语与生态投影**<br>• FR3.1 直管数据节点与哨兵 Pod/PVC/Headless Service/Seed&Role Service/非重叠整型 `minAvailable` PDB（按 Kind+UID/代次防撞命名、代次 PVC、优先 `RWOP`、拓扑感知调度与反亲和，P02/P03/P06）<br>• FR3.2 基础设施声明式投影（`--include /etc/valkey/managed.conf` 配置、ACL Secret 目录、只读 `/bin/sh` 启前身份守卫、可选 `oliver006/redis_exporter`、`cert-manager` `Certificate`、`ServiceMonitor`、CSI `VolumeSnapshot` 探测与投影，P03）<br>• FR3.3 受控驱逐与一次性任务模板（`policy/v1` Eviction + UID 前置条件、显式 PVC 删除保护、引用 DP2 冻结参数契约的 3 步 Backup Job 与 Restore InitContainer/Job 模板） | **DP3 `Workloads`**<br>基于 `KubeMachinery.Apply.Builtins` 与 `ApplyConfiguration.FromUnstructured` 的 SSA 投影器与 K8s 资源原语库（不依赖 DP5 步骤或 DP7 CLI） |
| **FR4** | **只读多源观测与拓扑状态建模**<br>• FR4.1 K8s 成员清单聚合（基于 `ApiReader`/Informer 核对 Pod UID、PVC UID、Node/AZ、Secret 版本与成员代次）<br>• FR4.2 Valkey/Sentinel 受控端点只读采集（仅使用只读能力，受并发上限约束，读取 `run_id`、`MYID`/voter ID、角色、复制 offset/lag、16384 槽位、迁移任务、ACL 摘要、配置差异与强制完整握手 TLS 证书）<br>• FR4.3 确定性拓扑快照裁决（证据冲突、失联或超时一律产出显式 `Unknown`/`Degraded`/`RecoveryRequired` 类型，纯只读不修现场） | **DP4 `Observation`**<br>纯只读观测器（`ClusterObserver` / `SentinelObserver`）与不可变 `ObservedTopology` 快照模型 |
| **FR5** | **无副作用规划引擎**<br>• FR5.1 拓扑放置与自动回切规划（跨 AZ 均衡主节点、3 AZ 容灾法定人数门禁、连续健康样本 + 复制延迟 + 冷却防抖与区隔离，P01/P03）<br>• FR5.2 滚动升级、动态配置/ACL/TLS 纠偏与冷恢复槽差集规划（先从后主受控切主、静态参数转滚动替换、移除参数显式复位、维护暂停模式放行、恢复时计算缺失槽范围差集，P01/P05）<br>• FR5.3 双维度伸缩与在线扩缩容规划（固定核心 HA 与 `/scale` 弹性只读池解耦、Cluster 原子槽迁移批次计划、缩容前最坏分片内存/RSS 上界门禁，P01/P03/P05） | **DP5 `Planning`**<br>纯函数规划器集合：输入不可变 `(Spec, ObservedTopology, OperationCheckpoint, Clock, PolicyEvidence)`，输出一次性类型化 `TransitionPlan`/`TransitionStep` 或阻塞条件（零 I/O/时钟/随机副作用） |
| **FR6** | **串行变更执行器与持久操作状态机**<br>• FR6.1 单集群单并发操作锁与断点记录（仅 DP6 通过新鲜 `resourceVersion` CAS 写入 `status.operation` 检查点，独立于 SSA Conditions，P01）<br>• FR6.2 计划内原子步骤执行（同连接先验身份再发 `CLUSTER FAILOVER` / `SENTINEL FAILOVER <name> COORDINATED` / `CLUSTER MIGRATESLOTS AUTH` / `CLUSTER FORGET` / `CONFIG SET` / `ACL LOAD` 与 Pod 驱逐；丢响应/超时/丢租约一律判“结果未知”关连接交下轮观测，严禁解锁重放）<br>• FR6.3 备份与恢复屏障协同（与迁移/切主互斥、捕获前后核验 epoch/槽位、复核并执行 DP5 产出的差集 `CLUSTER ADDSLOTSRANGE`） | **DP6 `Execution`**<br>统一 `TransitionExecutor` 与持久操作状态机 |
| **FR7** | **控制器协调与一次性工具入口**<br>• FR7.1 6 个窄 CRD 控制器与最小权限 RBAC 标注（`ValkeyCluster`、`ValkeySentinel`、`ValkeyUser`、`ValkeyBackup`、`ValkeyScheduledBackup`、`ValkeyRestore`，含 Finalizer、无环就绪门禁、管理员双凭据轮转防自锁、Event 与 Operator `/metrics`）<br>• FR7.2 `valkey-tool` 独立 AOT CLI 入口（复用 DP2 实现 `capture` / `upload` / `restore` 子命令，零 K8s 依赖） | **DP7 `Controllers` + `ValkeyCube.Tool`**<br>Cubebuilder `Manager` 宿主、Informer/Watch 注册、各 CRD Reconciler 壳层与独立 `valkey-tool` 可执行程序 |

---

## 3. FR–DP 下三角依赖矩阵

`X` 表示主实现模块，`x` 表示允许的单向低层依赖；上三角全空（零环依赖）。

| FR \ DP | DP1 `Api` | DP2 `Protocol` | DP3 `Workloads` | DP4 `Observation` | DP5 `Planning` | DP6 `Execution` | DP7 `Controllers/CLI` |
|---|---|---|---|---|---|---|---|
| **FR1 契约与校验** | **X** | | | | | | |
| **FR2 协议与传输** | | **X** | | | | | |
| **FR3 工作负载原语** | x | x | **X** | | | | |
| **FR4 只读观测** | x | x | x | **X** | | | |
| **FR5 纯规划引擎** | x | | | x | **X** | | |
| **FR6 串行执行器** | x | x | x | x | x | **X** | |
| **FR7 控制器与工具** | x | x | x | x | x | x | **X** |

---

## 4. 模块分层红线与关键不变量

1. **单一真源（Single Source of Truth）**：
   - CRD Schema、CEL、`/scale`、Webhook 配置与 `ApplyConfiguration` 由 `DP1` 经 `controller-gen` 生成，最小权限 RBAC 标注归属 `DP7` 各 Reconciler（并裁掉脚手架宽泛权限），禁止手改生成清单或手工镜像结构体。
   - RESP3 编解码、Valkey 9.2 命令解析、Jones CRC64（反射多项式 `0x95AC9329AC4BC9B5`）、`PSYNC` 传输与 `valkey-tool` 版本化参数契约常量只存在于 `DP2`，由 Operator、`DP3` 任务模板与 `valkey-tool` 直接项目引用共享。
2. **禁止跨层白盒与副作用越界**：
   - `DP4` 严格只读，任何观测函数不得调用写命令、不得触发自我修复或修改全局状态。
   - `DP5` 严格纯函数，不注入 `IKubeClient` 或 `ValkeyClient`，所有时间/随机输入通过参数显式传入，确保 100% 确定性单测。
   - `DP7` 里的外围控制器（`ValkeyUser`、`ValkeyBackup`、`ValkeyRestore`）不得绕过 `DP6` 的单集群操作锁直接向数据面下发冲突变更，也不得直接改写 `ValkeyCluster`/`ValkeySentinel` 的私有状态字段。
3. **显式类型，禁止魔数哨兵**：
   - 禁止用 `0`、`-1`、`""` 表达“未知/未就绪/禁用”。观测结果、复制延迟、配置合并模式、操作状态一律使用显式判别类型（如 `Observation<T>` 区分 `Known` / `Unknown(reason)` / `Unreachable(error)`）。
4. **已实测确认的关键领域不变量**（直接落成单元测试与集成门禁）：
   - **配置覆盖**：Cluster 数据节点采用只读配置 + 运行时 `CONFIG SET`；Sentinel 数据节点采用可写 `/data/valkey.conf --include /etc/valkey/managed.conf`，累加型参数（`save`）前置 `save ""`，动态角色/仲裁指令（`replicaof`、`sentinel monitor`、voter `myid`）禁止写入覆盖层。
   - **启动身份守卫**：数据 Pod 与哨兵 Pod 通过只读 `/bin/sh` 守卫校验卷代次与非空 `nodes.conf`/`sentinel.conf` 中的 `myself`/`myid`，异常直接阻断启动保盘（P06）。
   - **Cluster 拓扑安全**：固定 `cluster-allow-replica-migration no`；`CLUSTER MEET` 始终传核准 Pod 的数字 IP；`CLUSTER CANCELSLOTMIGRATIONS` 不带 `ALL` 且仅在确认独占所有权时调用；3 AZ 严格容灾校验覆盖扩缩容中间态。
   - **Sentinel 最小 ACL 与选主边界**：Sentinel 指向数据节点的 **`auth-user`**（区别于哨兵间通信的 `sentinel-user`）必须同时拥有 `+failover` 和 `+client|pause`；数据节点 `aclfile` 绝不写 `+sentinel`；执行 `SENTINEL FAILOVER <primary-name> COORDINATED` 后以观测结果为准（不承诺精准指定目标节点）；Sentinel TLS 轮转通过 `AllowTlsResume=false` 完整握手采集对端叶子证书校验（`INFO TLS` 在 Sentinel 上为空）。
   - **备份与恢复安全**：`PSYNC` 前必须发 `REPLCONF version <9.2.x>`；滚动 40 字节 `$EOF` 尾至连接关闭；3 步 Backup Job（`capture` → 官方镜像 `valkey-check-rdb` 只读零凭据 `verify` → `AWSSDK.S3` `upload`），字节上限与 `ENOSPC` 硬熔断；冷恢复默认建新集群 UID，支持单行 `appendonly.aof.manifest` 与差集 `CLUSTER ADDSLOTSRANGE`。
   - **ACL 防自锁**：保留内置管理员/复制/哨兵/探针/备份身份；管理员凭据轮转采用双凭据重叠并在全部节点用新连接验证通过后再撤旧。

---

## 5. 实施顺序（Wave / Task DAG）

按第 3 节下三角矩阵直接映射为无环实施波次：

- **Wave 0（仓库脚手架与构建门禁）**
  - 配置仓库外隔离的本地 `../Cubebuilder` NuGet feed/cache（`NuGet.Config`）与 `CONTROLLER_GEN`；初始化 `valkey-cube` 工程（`valkey.valkey-cube.io/v1alpha1`）、6 个 `--ssa` CRD 骨架、`ValkeyCluster`/`ValkeySentinel`/`ValkeyUser` 校验 Webhook，以及 `src/ValkeyCube.{Protocol,Storage,Tool}` 与 `Tests/{Protocol,Storage}` 项目壳层。
  - 建立 CI/本地门禁：`make generate manifests`（连跑两次校验确定性）、`dotnet format --verify-no-changes`、`dotnet build ValkeyCube.slnx -warnaserror`、`dotnet test ValkeyCube.slnx`、以及双可执行程序（`ValkeyCube` + `ValkeyCube.Tool`）全目标 RID `dotnet publish -c Release -warnaserror -p:TrimmerSingleWarn=false`（0 `IL2xxx`/`IL3xxx` 告警）。
- **Wave 1（DP1 + DP2，可并行）**
  - **DP1**：完成 6 个 CRD 的完整 Spec/Status/CEL/`[KubebuilderSubresourceScale]`/保留策略/配置白名单模型与准入 Webhook 校验单测。
  - **DP2**：实现单连接单飞 `ValkeyClient`（含 `AllowTlsResume=false` 证书采集）、受限 RESP3 解析器、Valkey 9.2 命令适配器、`ReplicationTransferClient`（`REPLCONF version` + 滚动 40B `$EOF` + Jones CRC64）与 `S3ArtifactStore`。**强制门禁**：分片截断/黏包/重放标记/坏结构有效 CRC/写后取消/丢 `+OK`/零未授权外联测试 + Valkey 9.2.2 Docker 实测。
- **Wave 2（DP3）**
  - 实现直管 Pod/PVC/Service/PDB SSA 投影、`guard.sh` 启前脚本模板、`--include` 配置与 ACL Secret 渲染、`redis_exporter` 可选 Sidecar、外部 `Certificate`/`ServiceMonitor` 无结构探测与投影、Eviction 与 3 步 Backup/Restore Job 模板。
- **Wave 3（DP4）**
  - 实现 `ClusterObserver` 与 `SentinelObserver`（K8s 清单 + Valkey/Sentinel 并发受控只读采集 + 不可变拓扑快照 + 冲突判 `Unknown` 单测）。
- **Wave 4（DP5）**
  - 实现纯函数规划器：拓扑放置与 Failback（含 3 AZ 法定人数与冷却防抖）、滚动升级（先从后主）、动态配置/ACL/TLS 纠偏、HPA 弹性只读池与分片在线扩缩容（含缩容内存/RSS 上界）。覆盖全表驱动与属性单测。
- **Wave 5（DP6）**
  - 实现单集群串行 `TransitionExecutor` 与 Status CAS 操作状态机：受控 `CLUSTER FAILOVER` / `SENTINEL FAILOVER COORDINATED`、原子槽迁移与下线 `CLUSTER FORGET`、备份/恢复屏障与差集 `ADDSLOTSRANGE`。
- **Wave 6（DP7 — 核心部署与高可用闭环）**
  - 接线 `ValkeyClusterReconciler` 与 `ValkeySentinelReconciler`（含首次引导、动态配置、TLS/mTLS 轮转、Exporter、拓扑调度、滚动升级、Failback、PVC 保留策略与 Operator `/metrics`），完成 FakeClient + 真实 Kind 集群端到端验证。
- **Wave 7（DP7 — 运维生态与弹性闭环）**
  - 接线 `ValkeyUserReconciler`（含防管理员自锁双凭据轮转与撤销断连）、`ValkeyBackupReconciler` / `ValkeyScheduledBackupReconciler` / `ValkeyRestoreReconciler`、`valkey-tool` CLI（3 步 Backup Job + Restore InitContainer + CSI `VolumeSnapshot`）、以及 HPA `/scale` + 分片自动弹性伸缩与 GitOps SSA 共存验证。

---

## 6. Post-Hoc Implementation Audit (事后公理设计审计)

按第 3 节的 FR 顺序复核项目引用、命名空间引用、实际调用方向和写入边界。下表路径相对于仓库根目录，同目录文件省略重复前缀。

| 设计参数 | 实现与责任 |
|---|---|
| DP1 | `Api/V1alpha1/ValkeyCluster.cs`、`ValkeySentinel.cs`、四个外围 CR、`ValkeyCommonTypes.cs`、`ValkeyConfigSchema.cs`、`ValkeyAclPolicy.cs` 与 `Webhooks/V1alpha1/ValkeyAdmissionRules.cs` 及三个校验入口定义契约和准入规则。 |
| DP2 | `src/ValkeyCube.Protocol/` 的 `Resp3Codec.cs`、`ValkeyClient.cs`、`ValkeyCommands.cs`、`ValkeyReplies.cs`、`ReplicationTransferClient.cs` 和 `src/ValkeyCube.Storage/` 的 `S3ArtifactStore.cs`、`ColdRestoreStager.cs` 负责传输与落盘。 |
| DP3 | `Workloads/WorkloadProjector.cs`、`PodBuilder.cs`、`StartupGuardScript.cs`、`PvcRetentionGuard.cs`、`EcosystemProjector.cs` 及 `Jobs/{BackupJobBuilder,ColdRestoreBuilder,VolumeSnapshotProjector}.cs` 生成工作负载和任务。 |
| DP4 | `Observation/KubernetesInventoryReader.cs`、`ValkeyNodeProbe.cs`、`SlotLedger.cs`、`ClusterObserver.cs`、`SentinelObserver.cs` 只读合并身份、槽位与仲裁证据。 |
| DP5 | `Planning/Planner.cs`、`Membership.cs`、`ShardSlots.cs`、`Convergence.cs`、`Verification.cs`、`ShardAutoscalingPlanner.cs` 根据显式时间和观测证据生成计划。 |
| DP6 | `Execution/OperationStateMachine.cs`、`TransitionExecutor.cs`、`WireSteps.cs`、`PeripheralOperationCoordinator.cs`、`BackupBarrier.cs` 通过 CAS 串行执行并复核结果。 |
| DP7 | `Program.cs`、`Controllers/OperatorCliOptions.cs`、`TopologyReconciler.cs` 与六个资源控制器负责接线和生命周期。`Metrics/ValkeyOperatorMetrics.cs` 暴露指标。`src/ValkeyCube.Tool/ValkeyToolCli.cs`、`CaptureCommand.cs`、`StorageCommands.cs` 实现独立工具入口。 |

**独立性公理。** 功能依赖保持下三角，上三角强耦合 `X` 和弱耦合 `x` 均为 0，无反向调用环。第 3 节简表省略了 DP5 对 DP2 的槽范围、备份清单及 DP3 的成员和工作负载值类型的直接引用，两者都在下三角。按文件扫描还可见 `Api/V1alpha1/DeepCopy.g.cs` 中四处 `Workloads.MemberTier` 引用，均为 controller-gen 生成的宿主 AOT 序列化元数据。CRD 字段与校验逻辑不调用工作负载实现。

**信息公理与单一真源。** DP2 的 `ValkeyToolContract` 统一任务参数和产物格式，`ValkeyTlsPem` 统一证书解析与完整握手选项。DP1 的 `ValkeyAclPolicy` 同时约束准入与执行，DP4 的 `AclUserSelection` 统一观测和控制器的用户选择。任务模板无需引用工具可执行程序，规划器无需连接客户端。

**验证范围。** `Tests/Integration/` 在 Valkey 9.2.2 上验证六节点 ACL 轮转、从副本捕获 RDB、官方镜像校验、S3 回环上传、八节点冷恢复及带 AUTH 的在线迁移。逐片核对 4096 个槽并读回迁移键，覆盖副本 IMPORT 缺少两端 ID 和首批迁移完成后继续均衡两种情况。Sentinel 用 mTLS 验证三个投票者、只读池及协调切主。HTTPS 准入、HTTP 指标与探针通过回环请求验证，SSA 与 `/scale` 使用加载六份 CRD 的 FakeClient，真实 API Server 的边界见第 1 节 C6。管理器与工具均按 Release Native AOT、`-warnaserror`、`TrimmerSingleWarn=false` 发布并执行 `--help`，告警为 0。
