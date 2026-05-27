# 一、整体部署与概念对齐
## 1. 环境部署：DevStack + KubeRay
### 1.1 部署说明
- **DevStack**：一键快速搭建单节点 OpenStack（开发/测试首选，替代传统手动部署 OpenStack），提供底层 IaaS 算力、网络、卷挂载，对应你 `/mnt/c/` `/mnt/d/` 等目录持久化存储。
- **KubeRay**：K8s 官方 Ray 运维组件，原生支持 **`K8sJobMode` + RayJobs**，完全承接上文中 DLC 风格 YAML 任务编排、生命周期管理、分布式执行。

### 1.2 核心概念对应
1. **`runtimeEnvYAML`**：KubeRay / RayJob 标准运行环境配置文件，**和你前文定义的 DLC 风格任务 YAML 规范完全对齐**，仅做字段映射、语义统一。
2. **RayJob**：K8s 中以 Job 形式运行 Ray 任务，天然支持：串行生命周期、容器运行、目录挂载、日志映射、任务结束自动回收、后置清理，完美匹配四大类程序启动场景。
3. 目录约定（全局固定，所有任务统一挂载）
```
# WSL/Ubuntu 统一宿主机目录（容器/进程统一映射）
/mnt/c/mylogs/        # 容器/进程日志落地，MLK 日志系统监控
/mnt/c/myexe/         # Windows .exe 程序存放（WSL 调用）
/mnt/c/mytmp/         # 音视频/临时文件，按 时间戳-UUID 分目录，定时7天清理
/mnt/d/myscript/      # 各类脚本：bash/ts/python/java 源码与执行入口
```

---

## 2. 四大任务类型统一约定
基于 `runtimeEnvYAML`（KubeRay RayJob 标准格式），封装 4 类固定任务行为：
| 序号 | 任务类型 | 行为规则 | 结束动作 |
| ---- | ---- | ---- | ---- |
| 1 | WSL 调用 Windows EXE | Linux 命令行直接调用 `/mnt/c/myexe/` 下 `.exe`，捕获标准输出 | 程序执行完毕**自动退出** |
| 2 | Ubuntu 原生 Bash 脚本 | 执行 `/mnt/d/myscript/` 下脚本，捕获**输出 + 退出状态码** | 脚本执行完毕退出 |
| 3 | `docker run --rm` 单次容器 | 一次性容器，运行后自动删除容器，捕获单次输出 | 容器执行完自动销毁（`--rm`） |
| 4 | `docker-compose` 多微服务 | `up -d` 后台启动集群 → 监听 `/mnt/c/mytmp/[时间戳-UUID]/output/` 日志文件 → 任务结束执行 `docker compose down` 销毁集群 | 关停所有联动容器、清理进程 |

> 公共约束：
> 1. 临时文件统一路径：`/mnt/c/mytmp/${TIMESTAMP}-${UUID}/output/`
> 2. 日志统一落地：`/mnt/c/mylogs/`，按任务类型/UUID 分目录，对接 MLK 日志监控
> 3. 定时任务：系统级 crontab 清理 `/mnt/c/mytmp/` 下超过7天的目录

---

# 二、前置环境准备（DevStack + KubeRay + 目录挂载）
## 2.1 DevStack 部署 OpenStack（单节点）
```bash
# 安装依赖
apt update && apt install git python3-pip -y
git clone https://github.com/openstack/devstack.git
cd devstack

# 编辑 local.conf（最小化配置）
cat > local.conf <<EOF
[[local|localrc]]
ADMIN_PASSWORD=devstack
DATABASE_PASSWORD=\$ADMIN_PASSWORD
RABBIT_PASSWORD=\$ADMIN_PASSWORD
SERVICE_PASSWORD=\$ADMIN_PASSWORD
SERVICE_TOKEN=devstack

# 关闭不必要组件，加快部署
disable_service n-net
enable_service q-svc q-agt q-dhcp q-l3 q-meta
ENABLED_SERVICES+=,q-horizon

# 本地持久化目录（对应 /mnt 挂载）
DATA_DIR=/opt/stack/data
EOF

# 执行部署
./stack.sh
```

## 2.2 K8s + KubeRay 部署
DevStack 节点内部署 K8s，再安装 KubeRay：
```bash
# 1. 安装 K8s（单机）
# 2. 安装 KubeRay CRD & Operator
helm repo add kuberay https://ray-project.github.io/kuberay-helm/
helm repo update
helm install kuberay-operator kuberay/kuberay-operator -n kuberay --create-namespace

# 3. 部署 Ray 集群（供 RayJob 调度）
helm install raycluster kuberay/ray-cluster -n ray
```

## 2.3 全局目录创建 & 权限（固定挂载目录）
```bash
# 创建约定目录
mkdir -p /mnt/c/mylogs /mnt/c/myexe /mnt/c/mytmp /mnt/d/myscript

# 赋权（容器/普通用户可读写）
chmod -R 777 /mnt/c /mnt/d

# 定时任务：清理 /mnt/c/mytmp 7天以上目录
crontab -e
# 追加内容：每天凌晨2点清理
0 2 * * * find /mnt/c/mytmp -type d -mtime +7 -exec rm -rf {} \; > /mnt/c/mylogs/clean_tmp.log 2>&1
```

## 2.4 WSL 调用 Windows EXE 前置依赖
WSL2 环境默认支持跨系统调用 Windows 程序，无需额外配置：
- Windows 程序放置：`C:\myexe\` → WSL 内路径 `/mnt/c/myexe/`
- 调用方式：直接执行 `cmd.exe /c "C:\myexe\test.exe"` 或 `./test.exe`

---

# 三、统一 `runtimeEnvYAML` 规范（KubeRay RayJob 格式）
整体基于 **RayJob + K8s JobMode** 编写，分为：
1. 通用头部（RayJob 元信息、全局挂载、环境变量）
2. 任务类型区分字段 `taskCategory`（标识4大类任务）
3. 运行配置、生命周期命令、日志/输出路径
4. 后置清理指令（对应原 cleanup 阶段）

## 3.1 通用模板（基础结构）
```yaml
# runtimeEnvYAML 标准模板（KubeRay RayJob 规范）
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: ray-task-${UUID}
  namespace: ray
  labels:
    task-uuid: ${UUID}
    task-category: ${taskCategory} # 区分4类任务：exe-wsl / bash-script / docker-run / docker-compose
spec:
  # 关联已部署的 Ray 集群
  rayClusterSelector:
    matchLabels:
      ray.io/cluster: raycluster

  # 全局环境变量（内置路径、时间戳、UUID）
  env:
    - name: TASK_UUID
      value: ${UUID}
    - name: TASK_TIMESTAMP
      value: ${TIMESTAMP}
    - name: TMP_BASE
      value: "/mnt/c/mytmp"
    - name: LOG_BASE
      value: "/mnt/c/mylogs"
    - name: EXE_BASE
      value: "/mnt/c/myexe"
    - name: SCRIPT_BASE
      value: "/mnt/d/myscript"

  # 固定目录挂载（所有任务强制挂载约定目录）
  volumes:
    - name: vol-c-logs
      hostPath:
        path: /mnt/c/mylogs
    - name: vol-c-exe
      hostPath:
        path: /mnt/c/myexe
    - name: vol-c-tmp
      hostPath:
        path: /mnt/c/mytmp
    - name: vol-d-script
      hostPath:
        path: /mnt/d/myscript
  volumeMounts:
    - name: vol-c-logs
      mountPath: /mnt/c/mylogs
    - name: vol-c-exe
      mountPath: /mnt/c/myexe
    - name: vol-c-tmp
      mountPath: /mnt/c/mytmp
    - name: vol-d-script
      mountPath: /mnt/d/myscript

  # 任务执行入口 + 生命周期（核心：对应五阶段）
  entrypoint: |
    # 1. Prepare 阶段：初始化临时目录
    TMP_DIR="${TMP_BASE}/${TASK_TIMESTAMP}-${TASK_UUID}/output"
    mkdir -p ${TMP_DIR}
    LOG_FILE="${LOG_BASE}/${taskCategory}/${TASK_UUID}.log"

    # 2. PreRun + Run 阶段：执行具体任务（按 taskCategory 分流）
    {{RUN_COMMAND}}

    # 3. PostRun 阶段：结果落地、日志归档
    echo "Task finished, output saved to ${TMP_DIR}" >> ${LOG_FILE}

    # 4. Cleanup 阶段：强制清理（根据任务类型执行销毁）
    {{CLEANUP_COMMAND}}

  # 资源配额（对标 DLC/OpenStack 资源限制）
  resources:
    limits:
      cpu: "2"
      memory: "4Gi"
    requests:
      cpu: "1"
      memory: "2Gi"

  # 任务超时（全局防挂死）
  timeoutSeconds: 1800
  # 任务结束后保留 Ray Pod 时长，方便查日志
  ttlSecondsAfterFinished: 3600
```

---

# 四、分类型 `runtimeEnvYAML` 实例（4大类全覆盖）
## 类型1：WSL 调用 Windows .exe 程序
**taskCategory: exe-wsl**
- 路径：`/mnt/c/myexe/` 下 exe
- 调用方式：WSL 内调用 Windows 可执行文件
- 行为：执行 → 输出捕获 → 自动退出

```yaml
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: ray-task-8f2e1d
  namespace: ray
  labels:
    task-uuid: 8f2e1d
    task-category: exe-wsl
spec:
  rayClusterSelector:
    matchLabels:
      ray.io/cluster: raycluster
  env:
    - name: TASK_UUID
      value: "8f2e1d"
    - name: TASK_TIMESTAMP
      value: "20260526143000"
    - name: TMP_BASE
      value: "/mnt/c/mytmp"
    - name: LOG_BASE
      value: "/mnt/c/mylogs"
    - name: EXE_BASE
      value: "/mnt/c/myexe"
    - name: SCRIPT_BASE
      value: "/mnt/d/myscript"
  volumes:
    - name: vol-c-logs
      hostPath: {path: /mnt/c/mylogs}
    - name: vol-c-exe
      hostPath: {path: /mnt/c/myexe}
    - name: vol-c-tmp
      hostPath: {path: /mnt/c/mytmp}
    - name: vol-d-script
      hostPath: {path: /mnt/d/myscript}
  volumeMounts:
    - name: vol-c-logs
      mountPath: /mnt/c/mylogs
    - name: vol-c-exe
      mountPath: /mnt/c/myexe
    - name: vol-c-tmp
      mountPath: /mnt/c/mytmp
    - name: vol-d-script
      mountPath: /mnt/d/myscript

  entrypoint: |
    TMP_DIR="${TMP_BASE}/${TASK_TIMESTAMP}-${TASK_UUID}/output"
    mkdir -p ${TMP_DIR}
    LOG_FILE="${LOG_BASE}/exe-wsl/${TASK_UUID}.log"

    # Run：WSL 调用 Windows EXE，捕获输出
    EXE_PATH="${EXE_BASE}/demo.exe"
    echo "Start run Windows exe: ${EXE_PATH}" > ${LOG_FILE}
    # 调用exe，输出保存到临时文件
    cmd.exe /c "${EXE_PATH}" > ${TMP_DIR}/exe_output.txt 2>> ${LOG_FILE}

    # Cleanup：exe 执行完自动退出，无额外容器/进程，仅日志收尾
    echo "Windows exe task done" >> ${LOG_FILE}

  resources:
    limits:
      cpu: "1"
      memory: "1Gi"
    requests:
      cpu: "0.5"
      memory: "512Mi"
  timeoutSeconds: 600
  ttlSecondsAfterFinished: 3600
```

---

## 类型2：Ubuntu 执行 Bash 脚本
**taskCategory: bash-script**
- 脚本路径：`/mnt/d/myscript/`
- 采集：**标准输出 + 进程退出码**
- 执行完毕脚本进程自动退出

```yaml
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: ray-task-7a3b21
  namespace: ray
  labels:
    task-uuid: 7a3b21
    task-category: bash-script
spec:
  rayClusterSelector:
    matchLabels:
      ray.io/cluster: raycluster
  env:
    - name: TASK_UUID
      value: "7a3b21"
    - name: TASK_TIMESTAMP
      value: "20260526143500"
    - name: TMP_BASE
      value: "/mnt/c/mytmp"
    - name: LOG_BASE
      value: "/mnt/c/mylogs"
    - name: SCRIPT_BASE
      value: "/mnt/d/myscript"
  volumes:
    - name: vol-c-logs
      hostPath: {path: /mnt/c/mylogs}
    - name: vol-c-tmp
      hostPath: {path: /mnt/c/mytmp}
    - name: vol-d-script
      hostPath: {path: /mnt/d/myscript}
  volumeMounts:
    - name: vol-c-logs
      mountPath: /mnt/c/mylogs
    - name: vol-c-tmp
      mountPath: /mnt/c/mytmp
    - name: vol-d-script
      mountPath: /mnt/d/myscript

  entrypoint: |
    TMP_DIR="${TMP_BASE}/${TASK_TIMESTAMP}-${TASK_UUID}/output"
    mkdir -p ${TMP_DIR}
    LOG_FILE="${LOG_BASE}/bash-script/${TASK_UUID}.log"
    SCRIPT_PATH="${SCRIPT_BASE}/run.sh"

    # Run：执行bash脚本，捕获输出 + 退出码
    echo "Start bash script: ${SCRIPT_PATH}" > ${LOG_FILE}
    bash ${SCRIPT_PATH} > ${TMP_DIR}/bash_output.txt 2>> ${LOG_FILE}
    EXIT_CODE=$?
    # 保存退出状态码
    echo "exit_code: ${EXIT_CODE}" > ${TMP_DIR}/exit_code.txt

    # Cleanup：脚本执行完毕自动退出，无残留进程
    echo "Bash script done, exit code: ${EXIT_CODE}" >> ${LOG_FILE}

  resources:
    limits:
      cpu: "1"
      memory: "1Gi"
    requests:
      cpu: "0.5"
      memory: "512Mi"
  timeoutSeconds: 900
  ttlSecondsAfterFinished: 3600
```

> 扩展：`/mnt/d/myscript/` 下可存放 `.py`/`.ts`/`.java`，仅需修改执行命令：
> - Python：`python3 ${SCRIPT_BASE}/app.py`
> - TypeScript：`ts-node ${SCRIPT_BASE}/main.ts`

---

## 类型3：`docker run --rm` 单次容器任务
**taskCategory: docker-run**
- 特性：`--rm` 运行结束**自动删除容器**
- 捕获容器单次运行输出
- 无需手动删容器

```yaml
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: ray-task-9c1f44
  namespace: ray
  labels:
    task-uuid: 9c1f44
    task-category: docker-run
spec:
  rayClusterSelector:
    matchLabels:
      ray.io/cluster: raycluster
  env:
    - name: TASK_UUID
      value: "9c1f44"
    - name: TASK_TIMESTAMP
      value: "20260526144000"
    - name: TMP_BASE
      value: "/mnt/c/mytmp"
    - name: LOG_BASE
      value: "/mnt/c/mylogs"
  volumes:
    - name: vol-c-logs
      hostPath: {path: /mnt/c/mylogs}
    - name: vol-c-tmp
      hostPath: {path: /mnt/c/mytmp}
  volumeMounts:
    - name: vol-c-logs
      mountPath: /mnt/c/mylogs
    - name: vol-c-tmp
      mountPath: /mnt/c/mytmp

  entrypoint: |
    TMP_DIR="${TMP_BASE}/${TASK_TIMESTAMP}-${TASK_UUID}/output"
    mkdir -p ${TMP_DIR}
    LOG_FILE="${LOG_BASE}/docker-run/${TASK_UUID}.log"

    # Run：docker run --rm 一次性容器，输出落地
    echo "Start docker run --rm task" > ${LOG_FILE}
    docker run --rm \
      -v ${TMP_DIR}:/container/output \
      -v ${LOG_BASE}:/container/logs \
      my-single-task:latest > ${TMP_DIR}/docker_out.txt 2>> ${LOG_FILE}

    # Cleanup：--rm 自动删容器，仅日志标记
    echo "Docker run --rm task finished, container auto removed" >> ${LOG_FILE}

  resources:
    limits:
      cpu: "2"
      memory: "4Gi"
    requests:
      cpu: "1"
      memory: "2Gi"
  timeoutSeconds: 1200
  ttlSecondsAfterFinished: 3600
```

---

## 类型4：`docker-compose` 多微服务集群
**taskCategory: docker-compose**
核心流程：
1. `docker compose up -d` 后台启动多服务
2. 监听 `/mnt/c/mytmp/[时间戳-UUID]/output/` 输出文件
3. 任务完成 → `docker compose down` 销毁集群、杀所有进程
4. 日志统一映射到 `/mnt/c/mylogs/`，供 MLK 监控

```yaml
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: ray-task-2d8e77
  namespace: ray
  labels:
    task-uuid: 2d8e77
    task-category: docker-compose
spec:
  rayClusterSelector:
    matchLabels:
      ray.io/cluster: raycluster
  env:
    - name: TASK_UUID
      value: "2d8e77"
    - name: TASK_TIMESTAMP
      value: "20260526144500"
    - name: TMP_BASE
      value: "/mnt/c/mytmp"
    - name: LOG_BASE
      value: "/mnt/c/mylogs"
    - name: COMPOSE_DIR
      value: "/mnt/d/myscript/compose" # compose.yml 存放目录
  volumes:
    - name: vol-c-logs
      hostPath: {path: /mnt/c/mylogs}
    - name: vol-c-tmp
      hostPath: {path: /mnt/c/mytmp}
    - name: vol-d-script
      hostPath: {path: /mnt/d/myscript}
  volumeMounts:
    - name: vol-c-logs
      mountPath: /mnt/c/mylogs
    - name: vol-c-tmp
      mountPath: /mnt/c/mytmp
    - name: vol-d-script
      mountPath: /mnt/d/myscript

  entrypoint: |
    TMP_DIR="${TMP_BASE}/${TASK_TIMESTAMP}-${TASK_UUID}/output"
    mkdir -p ${TMP_DIR}
    LOG_FILE="${LOG_BASE}/docker-compose/${TASK_UUID}.log"
    COMPOSE_FILE="${COMPOSE_DIR}/docker-compose.yml"

    # PreRun + Run：后台启动compose集群
    echo "Start docker compose cluster" > ${LOG_FILE}
    cd ${COMPOSE_DIR}
    docker compose up -d >> ${LOG_FILE} 2>&1

    # 异步等待：监听输出文件生成（模拟业务运行）
    echo "Waiting for service output file..." >> ${LOG_FILE}
    while [ ! -f "${TMP_DIR}/service_result.txt" ]; do
      sleep 2
    done
    echo "Detected output file, compose task complete" >> ${LOG_FILE}

    # Cleanup：强制销毁compose集群，杀所有联动容器/进程
    docker compose down >> ${LOG_FILE} 2>&1
    echo "Docker compose cluster stopped and cleaned" >> ${LOG_FILE}

  resources:
    limits:
      cpu: "4"
      memory: "8Gi"
    requests:
      cpu: "2"
      memory: "4Gi"
  timeoutSeconds: 1800
  ttlSecondsAfterFinished: 3600
```

---

# 五、架构闭环 & 对应关系总结
## 5.1 组件对应关系
1. **DevStack(OpenStack)**
   - 提供底层虚拟机、网络、存储卷
   - 托管 `/mnt/c` `/mnt/d` 持久化目录、权限、资源配额
   - 对标 IaaS 层 Terraform 资源定义

2. **K8s + KubeRay**
   - `RayJob` = 你的异步任务载体
   - `runtimeEnvYAML` = 统一任务配置规范（对标阿里云 DLC YAML）
   - `entrypoint` 内脚本 = `prepare/pre_run/run/post_run/cleanup` 五生命周期串行执行

3. **目录体系**
   - `/mnt/c/mylogs`：容器/进程日志 → MLK 日志系统监控、分类归档
   - `/mnt/c/myexe`：Windows EXE（WSL 调用）
   - `/mnt/c/mytmp`：临时音视频/输出文件，7天自动清理
   - `/mnt/d/myscript`：bash/python/ts/java/compose 源码与配置

## 5.2 任务调用流程
```
OpenClaw Skills / 客户端请求
        ↓
APISIX 网关 → 生成 UUID + 时间戳
        ↓
提交 KubeRay RayJob（加载对应 runtimeEnvYAML）
        ↓
Ray 集群执行 entrypoint 脚本（五阶段串行）
        ├─ 初始化临时目录(prepare)
        ├─ 启动程序/容器/集群(pre_run + run)
        ├─ 结果输出到 /mnt/c/mytmp/xxx/output
        ├─ 日志落地 /mnt/c/mylogs/
        └─ 执行清理(cleanup)：杀进程/停容器/compose down
        ↓
Redis/Etcd 记录任务状态 + 文件路径
        ↓
客户端轮询 / 下游消费 RocketMQ 获取结果
```

## 5.3 核心优势
1. **全规范统一**：一套 `runtimeEnvYAML` 搞定 4 类程序，和前文 DLC 配置范式打通
2. **零重复开发**：完全复用 DevStack、KubeRay、Docker、Compose 原生能力
3. **运维标准化**：目录、日志、临时文件、清理策略全局统一，适配 MLK 日志体系
4. **生命周期强保障**：RayJob + 脚本兜底 `cleanup`，彻底解决进程/容器残留、磁盘膨胀