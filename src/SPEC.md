


结合阿里云 DLC（深度学习训练平台）任务配置范式，同时适配你现有架构：**Terraform 管IaAS + K8s+Ray Actor 做编排 + 五阶段生命周期 + 多类型技能（Docker/SD/API/脚本）+ 线程执行+结果采集**，我设计一套**标准 YAML 配置规范**，完全对标 DLC 语法风格，兼顾易用性、扩展性、字段语义对齐，同时落地本地程序启停、线程管理、结果获取、中间件联动。

# 一、设计思路
1. **对标阿里云 DLC 配置体系**
   沿用 DLC 核心字段：`任务基础信息、资源规格、运行环境、执行入口、生命周期钩子、数据挂载、网络配置、日志/结果输出`，降低学习成本。
2. **融合你的业务诉求**
   - 内置 `prepare/pre_run/run/post_run/cleanup` 五阶段生命周期
   - 原生支持：Docker 容器、Stable Diffusion/ComfyUI、HTTP API、Bash/Python/Shell 脚本、命令行工具
   - 支持**线程池/独立线程**执行、标准输出/文件/接口返回三类结果采集
   - 对接 Redis/Etcd/RocketMQ 做状态、结果、消息推送
3. **分层结构**
   配置分为：**元数据层、资源层、环境层、生命周期层、技能执行层、结果输出层、中间件联动层**，结构清晰，可复用模板。

---

# 二、整体 YAML 配置规范（标准版）
文件后缀：`.task.yaml`，全局统一语法、字段、约束，所有技能/任务共用一套规范。
## 2.1 完整通用模板（含字段释义）
```yaml
# ===================== 1. 任务元数据（对标 DLC 任务基础信息） =====================
metadata:
  # 任务唯一标识，对应系统 requestID
  task_id: ""
  # 任务名称/技能名称，对应 OpenClaw Skills
  task_name: "llm_infer_skill"
  # 任务类型：区分业务技能，用于路由 Ray Actor
  task_type: "ollama_llm"
  # 任务标签，用于分类、筛选、权限控制
  labels:
    business: "ai_infer"
    engine: "ollama"
  # 全局超时时间（单位：秒），超时强制执行清理
  global_timeout: 1800
  # 执行模式：thread(独立线程) / process(独立进程)
  exec_mode: "thread"

# ===================== 2. 资源规格（对标 DLC 计算资源配置，对接 OpenStack/K8s 配额） =====================
resource:
  # CPU 核数
  cpu: 2
  # 内存 单位: GiB
  memory: 4GiB
  # GPU 卡数，0 表示不使用GPU
  gpu: 1
  # 资源队列/分组（K8s 命名空间、OpenStack 租户）
  queue: "ray-task-queue"

# ===================== 3. 运行环境（对标 DLC 环境配置，uv/Docker/系统依赖） =====================
environment:
  # 全局环境变量，全生命周期共享
  envs:
    MODEL_DIR: "/opt/models"
    FILE_SERVER: "http://127.0.0.1:8081/files"
    REDIS_ADDR: "redis://127.0.0.1:6379"
    ROCKETMQ_NAMESRV: "127.0.0.1:9876"
  # 虚拟环境：uv / venv / conda
  venv:
    enable: true
    init_cmd: "uv venv && uv pip install -r requirements.txt"
  # 系统依赖/预装命令
  system_deps: []

# ===================== 4. 生命周期（核心五阶段：串行执行，对标你定义的流程） =====================
lifecycle:
  # 阶段1: Prepare 环境初始化
  prepare:
    enable: true
    timeout: 120
    retry_times: 1
    # 执行前置钩子
    pre_hook: "echo '[Prepare] Start task {{task_id}}'"
    # 主体执行命令
    command: ""
    # 执行后置钩子
    post_hook: "redis-cli SET task:{{task_id}}:stage prepare_finish"

  # 阶段2: PreRun 前置服务拉起（Docker/SD/后台服务）
  pre_run:
    enable: true
    timeout: 60
    retry_times: 1
    pre_hook: ""
    command: ""
    post_hook: "etcdctl put /task/{{task_id}}/status ready"

  # 阶段3: Run 核心技能执行（Docker/脚本/API/SD 统一入口）
  run:
    enable: true
    timeout: 300
    retry_times: 0
    pre_hook: ""
    # 技能执行主体，区分不同执行类型
    skill:
      # 技能类型：docker / shell / python / http_api / sd_webui / comfyui
      type: "shell"
      # 具体执行配置，不同type字段不同
      config: {}
    post_hook: ""

  # 阶段4: PostRun 结果整理、文件转存、数据上报
  post_run:
    enable: true
    timeout: 90
    retry_times: 0
    pre_hook: ""
    command: "mv /tmp/output/* {{FILE_SERVER}}/{{task_id}}/"
    post_hook: ""

  # 阶段5: Cleanup 资源清理（必执行，防内存/进程泄漏）
  cleanup:
    enable: true
    timeout: 60
    retry_times: 1
    pre_hook: "echo '[Cleanup] Recycle resource for {{task_id}}'"
    command: ""
    post_hook: |
      redis-cli DEL task:{{task_id}}:*
      etcdctl del /task/{{task_id}}/ --prefix

# ===================== 5. 技能详细配置（Run 阶段核心，适配所有本地程序） =====================
# 拆分 6 种常用技能类型，全覆盖你的场景：Docker、脚本、API、SD、ComfyUI、命令行
skill_def:
  # 公共配置：线程结果采集规则
  result_collect:
    # 结果来源：stdout(标准输出) / file(本地文件) / api_response(接口返回)
    source: "stdout"
    # 结果文件路径（source=file 时生效）
    file_path: "/tmp/result.json"
    # 结果编码
    encoding: "utf-8"
    # 结果存入中间件配置
    persist:
      redis:
        enable: true
        key: "task:{{task_id}}:final_result"
      rocketmq:
        enable: true
        topic: "task_result_topic"
        tag: "ai_skill"

# ===================== 6. 挂载配置（对标 DLC 数据挂载，目录/卷映射） =====================
mount:
  # 本地目录挂载
  local_mount:
    - source: "/opt/workspace"
      target: "/app/workspace"
  # Docker 卷挂载（仅 docker 类型技能生效）
  docker_volume:
    - host_path: "/opt/models"
      container_path: "/models"

# ===================== 7. 网络配置（对接 OpenStack/APISIX 网关） =====================
network:
  # 端口映射（本地服务/API 暴露端口）
  port_mapping:
    - host: 11434
      container: 11434
  # 访问白名单
  allow_ip: ["127.0.0.1", "10.0.0.0/24"]
```

---

## 2.2 字段通用规则
1. **变量渲染**：配置内 `{{xxx}}` 为模板变量，运行时自动替换：
   - 内置变量：`{{task_id}}`、`{{task_name}}`、环境变量（`{{MODEL_DIR}}`）
2. **执行模式**
   - `exec_mode: thread`：独立子线程执行（推荐，轻量任务）
   - `exec_mode: process`：独立子进程执行（重度任务、隔离内存）
3. **生命周期约束**
   五阶段**严格串行**，`cleanup` 阶段无论任务成败**强制执行**，杜绝进程/容器残留。
4. **结果采集**
   统一从「标准输出/本地文件/HTTP 返回体」抓取结果，自动存入 Redis、推送 RocketMQ。

---

# 三、分场景实战配置（覆盖你所有本地程序）
基于上面通用规范，给出 **6 类高频技能** 的完整 YAML 示例，可直接落地使用。

## 场景1：Shell/Bash 脚本任务
执行本地 bash/sh 脚本、命令行工具，线程执行+采集标准输出
```yaml
metadata:
  task_name: "bash_script_skill"
  task_type: "bash_task"
  global_timeout: 300
  exec_mode: "thread"
resource:
  cpu: 1
  memory: 1GiB
  gpu: 0
environment:
  envs:
    SCRIPT_PATH: "/opt/scripts/demo.sh"
  venv:
    enable: false
lifecycle:
  prepare:
    enable: true
    command: "chmod +x {{SCRIPT_PATH}}"
  pre_run:
    enable: false
  run:
    skill:
      type: "shell"
      config:
        cmd: "bash {{SCRIPT_PATH}} {{input_params}}"
  post_run:
    enable: false
  cleanup:
    command: "rm -rf /tmp/script_cache"
skill_def:
  result_collect:
    source: "stdout"
    persist:
      redis:
        enable: true
        key: "task:{{task_id}}:result"
      rocketmq:
        enable: true
        topic: "script_result"
mount: {}
network: {}
```

## 场景2：Python 脚本任务（uv 虚拟环境）
适配 `uv run` 启动 Python 脚本，复用虚拟环境配置
```yaml
metadata:
  task_name: "python_script_skill"
  task_type: "python_task"
  global_timeout: 600
  exec_mode: "thread"
resource:
  cpu: 1
  memory: 2GiB
  gpu: 0
environment:
  envs:
    PY_SCRIPT: "/opt/scripts/main.py"
  venv:
    enable: true
    init_cmd: "uv venv && uv pip install -r requirements.txt"
lifecycle:
  prepare:
    enable: true
    command: ""
  pre_run:
    enable: false
  run:
    skill:
      type: "python"
      config:
        cmd: "uv run python {{PY_SCRIPT}} --args {{input_params}}"
  post_run:
    enable: true
    command: "cp /tmp/py_out.json /opt/file_server/"
  cleanup:
    command: "pkill -f python {{PY_SCRIPT}}"
skill_def:
  result_collect:
    source: "file"
    file_path: "/tmp/py_out.json"
mount:
  local_mount:
    - source: "/opt/scripts"
      target: "/app/scripts"
network: {}
```

## 场景3：Docker 容器启停 + 容器内任务
标准 Docker 场景：`pre_run 启动容器 → run 调用容器服务 → cleanup 停止容器`
```yaml
metadata:
  task_name: "docker_asr_skill"
  task_type: "docker_asr"
  global_timeout: 600
  exec_mode: "thread"
resource:
  cpu: 2
  memory: 4GiB
  gpu: 0
environment:
  envs:
    DOCKER_NAME: "asr-service"
lifecycle:
  prepare:
    enable: false
  pre_run:
    enable: true
    command: "docker start {{DOCKER_NAME}}"
  run:
    skill:
      type: "docker"
      config:
        container_name: "{{DOCKER_NAME}}"
        # 容器内执行命令 / 调用容器API
        run_cmd: "curl http://127.0.0.1:8002/asr"
  post_run:
    enable: false
  cleanup:
    command: "docker stop {{DOCKER_NAME}}"
skill_def:
  result_collect:
    source: "stdout"
    persist:
      redis:
        enable: true
mount:
  docker_volume:
    - host_path: "/opt/audio"
      container_path: "/audio"
network:
  port_mapping:
    - host: 8002
      container: 8002
```

## 场景4：HTTP API 调用（大模型/ASR/TTS 接口）
调用本地部署的各类 AI API、通用接口，采集 HTTP 返回结果
```yaml
metadata:
  task_name: "llm_api_skill"
  task_type: "http_api"
  global_timeout: 300
  exec_mode: "thread"
resource:
  cpu: 1
  memory: 1GiB
  gpu: 0
environment:
  envs:
    API_URL: "http://127.0.0.1:11434/api/generate"
lifecycle:
  prepare:
    enable: false
  pre_run:
    enable: true
    command: "systemctl start ollama"
  run:
    skill:
      type: "http_api"
      config:
        method: "POST"
        url: "{{API_URL}}"
        headers:
          Content-Type: "application/json"
        body: '{"model":"qwen:7b","prompt":"{{prompt}}"}'
  post_run:
    enable: false
  cleanup:
    command: "systemctl stop ollama && pkill -f ollama"
skill_def:
  result_collect:
    source: "api_response"
    persist:
      rocketmq:
        enable: true
        topic: "llm_result"
mount: {}
network: {}
```

## 场景5：Stable Diffusion WebUI 图生图/文生图
启动 SD 本地服务、执行生成任务、清理进程
```yaml
metadata:
  task_name: "sd_generate_skill"
  task_type: "sd_webui"
  global_timeout: 900
  exec_mode: "thread"
resource:
  cpu: 4
  memory: 8GiB
  gpu: 1
environment:
  envs:
    SD_PATH: "/opt/stable-diffusion-webui"
lifecycle:
  prepare:
    enable: true
    command: "cd {{SD_PATH}} && uv pip install -r requirements.txt"
  pre_run:
    enable: true
    command: "cd {{SD_PATH}} && python webui.py --api &"
  run:
    skill:
      type: "sd_webui"
      config:
        api_url: "http://127.0.0.1:7860/sdapi/v1/txt2img"
        prompt: "{{user_prompt}}"
  post_run:
    enable: true
    command: "mv {{SD_PATH}}/outputs/* /opt/file_server/{{task_id}}/"
  cleanup:
    command: "pkill -f webui.py && rm -rf {{SD_PATH}}/tmp/*"
skill_def:
  result_collect:
    source: "file"
    file_path: "/opt/file_server/{{task_id}}/img.png"
mount:
  local_mount:
    - source: "/opt/sd_models"
      target: "{{SD_PATH}}/models"
network:
  port_mapping:
    - host: 7860
      container: 7860
```

## 场景6：ComfyUI 工作流任务
专门适配 ComfyUI 可视化工作流执行，用法同 SD
```yaml
metadata:
  task_name: "comfyui_skill"
  task_type: "comfyui"
  global_timeout: 900
  exec_mode: "thread"
resource:
  cpu: 4
  memory: 8GiB
  gpu: 1
environment:
  envs:
    COMFY_PATH: "/opt/ComfyUI"
lifecycle:
  pre_run:
    command: "cd {{COMFY_PATH}} && python main.py &"
  run:
    skill:
      type: "comfyui"
      config:
        workflow_file: "{{COMFY_PATH}}/workflows/gen_video.json"
        api_url: "http://127.0.0.1:8188/prompt"
  cleanup:
    command: "pkill -f ComfyUI/main.py"
skill_def:
  result_collect:
    source: "file"
    file_path: "{{COMFY_PATH}}/output/result.mp4"
```

---

# 四、代码对接：解析YAML + 线程执行 + 结果采集（极简胶水代码）
基于上面 YAML 规范，编写**轻量化解析&执行代码**，对接 Ray Actor、线程池、中间件，代码量极少。
## 4.1 核心依赖
```bash
pip install pyyaml ray redis rocketmq-client python-dotenv
```

## 4.2 核心执行代码 `dlc_task_runner.py`
```python
import yaml
import threading
import subprocess
import json
import redis
from rocketmq.client import Producer, Message
import ray
from typing import Dict, Any

# 初始化中间件（K8s/本地直接使用）
redis_client = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)

# 变量模板渲染
def render_template(content: str, ctx: Dict[str, str]) -> str:
    for k, v in ctx.items():
        content = content.replace(f"{{{{{k}}}}}", str(v))
    return content

# 执行单条命令，返回输出
def run_command(cmd: str) -> str:
    if not cmd.strip():
        return ""
    return subprocess.getoutput(cmd)

# 线程执行器 + 结果采集
class SkillThread(threading.Thread):
    def __init__(self, cfg: Dict[str, Any], render_ctx: Dict[str, str]):
        super().__init__()
        self.cfg = cfg
        self.ctx = render_ctx
        self.result = None
        self.success = False

    def run(self):
        """子线程执行技能，并采集结果"""
        skill = self.cfg["lifecycle"]["run"]["skill"]
        skill_type = skill["type"]
        # 执行不同类型技能
        if skill_type in ("shell", "python"):
            cmd = render_template(skill["config"]["cmd"], self.ctx)
            self.result = run_command(cmd)
        elif skill_type == "http_api":
            import requests
            url = render_template(skill["config"]["url"], self.ctx)
            body = render_template(skill["config"]["body"], self.ctx)
            resp = requests.post(url, json=json.loads(body))
            self.result = resp.text
        elif skill_type == "docker":
            cmd = render_template(skill["config"]["run_cmd"], self.ctx)
            self.result = run_command(cmd)
        elif skill_type in ("sd_webui", "comfyui"):
            import requests
            url = render_template(skill["config"]["api_url"], self.ctx)
            resp = requests.post(url, json=skill["config"])
            self.result = resp.text
        self.success = True

# Ray Actor：对标 DLC 任务调度，串行执行五生命周期
@ray.remote
class DLCTaskActor:
    def load_yaml_config(self, yaml_path: str) -> Dict[str, Any]:
        """加载DLC风格YAML配置"""
        with open(yaml_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)

    def execute_lifecycle(self, task_id: str, yaml_path: str, input_params: dict):
        """完整五生命周期串行执行"""
        cfg = self.load_yaml_config(yaml_path)
        # 全局渲染上下文
        ctx = {"task_id": task_id, **input_params, **cfg["environment"]["envs"]}
        lifecycle = cfg["lifecycle"]
        skill_def = cfg["skill_def"]

        try:
            # 1. Prepare
            stage = lifecycle["prepare"]
            if stage["enable"]:
                run_command(render_template(stage["command"], ctx))
                run_command(render_template(stage["post_hook"], ctx))

            # 2. PreRun
            stage = lifecycle["pre_run"]
            if stage["enable"]:
                run_command(render_template(stage["command"], ctx))
                run_command(render_template(stage["post_hook"], ctx))

            # 3. Run 核心技能（独立线程执行）
            stage = lifecycle["run"]
            thread = SkillThread(cfg, ctx)
            thread.start()
            thread.join(timeout=stage["timeout"])
            if not thread.success:
                raise Exception("技能线程执行失败")

            # 结果采集 & 持久化
            res = thread.result
            collect = skill_def["result_collect"]
            if collect["persist"]["redis"]["enable"]:
                redis_client.set(render_template(collect["persist"]["redis"]["key"], ctx), res)
            if collect["persist"]["rocketmq"]["enable"]:
                producer = Producer("task_group")
                producer.connect("127.0.0.1:9876")
                msg = Message(collect["persist"]["rocketmq"]["topic"])
                msg.set_body(json.dumps({"task_id": task_id, "result": res}))
                producer.send(msg)

            # 4. PostRun
            stage = lifecycle["post_run"]
            if stage["enable"]:
                run_command(render_template(stage["command"], ctx))

        except Exception as e:
            return {"task_id": task_id, "status": "failed", "error": str(e)}
        finally:
            # 5. Cleanup 强制清理
            stage = lifecycle["cleanup"]
            if stage["enable"]:
                run_command(render_template(stage["command"], ctx))
                run_command(render_template(stage["post_hook"], ctx))

        return {"task_id": task_id, "status": "success", "result": res}

# 启动入口
if __name__ == "__main__":
    ray.init(address="auto")
    actor = DLCTaskActor.remote()
    # 模拟调用
    # future = actor.execute_lifecycle.remote(
    #     task_id="test-001",
    #     yaml_path="./sd_task.yaml",
    #     input_params={"prompt": "a cat"}
    # )
    # print(ray.get(future))
```

---

# 五、架构联动 & 复用说明
## 5.1 整体链路（对标阿里云 DLC 完整流程）
```
客户端/OpenClaw Skills
    ↓
APISIX 网关 → 生成 task_id(requestID)
    ↓
Ray DLCTaskActor 加载 DLC 风格 YAML 配置
    ↓
串行执行五生命周期：
   Prepare → PreRun → 【子线程启动本地程序】 → PostRun
    ↓
线程采集执行结果 → 写入Redis + 推送RocketMQ
    ↓
Final: Cleanup 清理容器/进程/临时文件（必执行）
    ↓
客户端轮询 Redis 获取结果 / 下游消费 RocketMQ
```

## 5.2 优势总结
1. **完全对齐阿里云 DLC 配置习惯**
   字段、分层、资源/挂载/网络配置和官方 DLC 训练任务一致，运维、迁移成本极低。
2. **一套配置规范全覆盖**
   同时支持：Docker、SD/ComfyUI、HTTP API、Shell/Python 脚本、命令行工具。
3. **线程隔离 + 结果标准化采集**
   所有本地程序统一用子线程运行，结果从 `stdout/文件/接口` 三类来源统一抓取。
4. **生命周期强约束**
   五阶段串行，`cleanup` 兜底清理，彻底解决内存、进程、容器泄漏。
5. **极低自研代码**
   仅做 **YAML解析+线程调度+中间件调用**，核心能力全部复用开源组件。

## 5.3 扩展建议
1. **配置中心**：将 YAML 配置统一托管到 Etcd，实现动态下发、在线编辑。
2. **任务模板**：抽象公共模板（如通用Docker模板、通用脚本模板），减少重复配置。
3. **监控**：对接 Prometheus 采集线程状态、任务耗时、成功率。
4. **权限**：结合 OpenStack 租户、K8s 命名空间做多租户隔离，和 DLC 租户体系对齐。
---

# 整体方案：基于 OpenStack + K8s + Ray + IaC 实现轻量化异步任务编排
核心思路：**复用 OpenStack 成熟 IaAS 基础设施能力 + K8s 容器编排 + Ray Actor 做任务生命周期串行调度 + 中间件（Redis/Etcd/RocketMQ）做状态/结果流转**，采用 **Terraform(HCL) 定义 IaAS 资源 + YAML 分阶段声明5个生命周期步骤**，最大限度复用开源组件，**自研代码量降到最低**。

## 一、架构总览（零/少自研代码核心选型）
### 1. 分层架构 & 组件分工（全开源复用，仅做胶水层）
| 层级 | 能力诉求 | 复用开源组件 | 作用 |
|------|----------|--------------|------|
| **IaAS 资源层** | 虚拟机/裸机/网络/存储/资源配额、环境初始化 | **OpenStack**（核心复用）+ Terraform(HCL) | Terraform 声明 OpenStack 云资源（VM、卷、网络、安全组），统一管理底层算力节点；替代自研资源管控、机器启停 |
| **容器&集群层** | 服务编排、进程托管、集群通信、依赖等待 | **Kubernetes(K8s)** | 统一调度 Ray 集群、中间件、业务服务；提供集群内服务发现、网络、自愈、滚动更新 |
| **任务调度层** | 5阶段生命周期串行编排、异步任务、状态持有 | **Ray Actor 模型** | 用 Actor 天然状态机特性，固化 `prepare → pre_run → run → post_run → cleanup` 串行逻辑；替代自研状态机、任务流 |
| **配置层** | 分阶段步骤定义、生命周期脚本 | **YAML 分段配置 + Terraform HCL** | HCL 描述 IaAS 资源；独立 YAML 分别定义5个生命周期执行步骤，解耦配置与代码 |
| **数据&消息层** | 状态缓存、结果存储、消息推送、集群元数据 | **Redis(状态/结果缓存) + Etcd(配置/元数据) + RocketMQ(消息队列)** | 任务状态、执行结果落盘；跨集群消息推送、异步解耦 |
| **网关入口** | 接口暴露、请求转发、requestID 路由 | **APISIX** | 统一入口，转发请求到 Ray 任务集群，无需自研网关 |

### 2. 核心逻辑简化（为什么能少写代码）
1. **放弃自研 IaAS**：直接复用 OpenStack 做算力节点管理（机器创建/销毁/启停/资源隔离），Terraform 对接 OpenStack 做 **IaC 声明式管理**。
2. **放弃自研任务流/状态机**：Ray Actor 本身是**有状态常驻单元**，天然实现**串行生命周期 + 执行Hook + 步骤等待**，不用手写流程编排代码。
3. **放弃自研存储/消息**：全量复用 Redis/Etcd/RocketMQ 做缓存、元数据、消息投递，仅调用客户端 SDK。
4. **放弃自研集群通信**：K8s 提供集群网络、服务发现、节点依赖等待，Ray 跑在 K8s 上完成跨节点任务通信。
5. **配置驱动**：所有执行脚本、步骤、Hook 全部下沉到 YAML，代码只做**配置解析 + 组件调用**。

---

## 二、1. IaAS 层：Terraform + OpenStack 标准 IaC 规范（HCL 定义）
### 目标
用 **Terraform OpenStack Provider** 声明底层基础设施（虚拟机、算力节点、存储、网络、安全组），替代自研机器/资源管理，**纯配置、零业务代码**。

### 1.1 前置依赖
- 已有可用 OpenStack 集群（计算、网络、镜像、块存储）
- 节点安装 `terraform`，配置 OpenStack 凭证（`clouds.yaml`）
- Terraform 启用 `openstack` 官方 Provider

### 1.2 Terraform HCL 示例（`main.tf`）
标准 IaAS 描述，定义任务执行所需的云主机、网络、资源规格、挂载卷，**所有底层资源由 OpenStack 托管**：
```hcl
# 声明 OpenStack 提供商
terraform {
  required_providers {
    openstack = {
      source  = "terraform-provider-openstack/openstack"
      version = "~> 1.54.0"
    }
  }
}

provider "openstack" {
  cloud = "openstack-default" # 对应本地 clouds.yaml 配置
}

# 1. 网络资源（OpenStack 虚拟网络）
resource "openstack_networking_network_v2" "task_net" {
  name           = "ray-task-network"
  admin_state_up = "true"
}

resource "openstack_networking_subnet_v2" "task_subnet" {
  name       = "ray-task-subnet"
  network_id = openstack_networking_network_v2.task_net.id
  cidr       = "192.168.100.0/24"
  ip_version = 4
}

# 2. 安全组（放行 Ray/K8s/APISIX/中间件端口）
resource "openstack_networking_secgroup_v2" "task_sg" {
  name        = "ray-task-sg"
  description = "Allow Ray, K8s, Redis, RocketMQ ports"
}

# 3. 计算实例（任务执行节点，Ray Worker 宿主机）
resource "openstack_compute_instance_v2" "ray_worker_node" {
  count        = 3 # 横向扩容3个算力节点
  name         = "ray-worker-${count.index}"
  image_name   = "ubuntu22-ray-k8s" # OpenStack 预制镜像（预装Ray、Docker、Tmux、运行时）
  flavor_name  = "8C-16G-100G"      # 机器规格（CPU/内存/磁盘）
  key_pair     = "os-ssh-key"

  network {
    uuid = openstack_networking_network_v2.task_net.id
  }

  security_groups = [openstack_networking_secgroup_v2.task_sg.name]

  # 启动脚本：节点初始化、注册K8s、启动Ray Worker（OpenStack 原生user-data，无需自研）
  user_data = <<-EOF
              #!/bin/bash
              systemctl start kubelet
              systemctl start ray-worker
              EOF
}

# 4. 块存储（任务临时文件/结果持久化卷）
resource "openstack_blockstorage_volume_v2" "task_volume" {
  name = "ray-task-data-vol"
  size = 100
}
```

### 1.3 执行逻辑（纯命令，无代码）
```bash
# 初始化OpenStack provider
terraform init
# 预览资源变更
terraform plan
# 创建/销毁 IaAS 资源（OpenStack 自动创建虚拟机、网络、存储）
terraform apply -auto-approve
```
> 优势：**完全复用 OpenStack 做算力生命周期管理**，机器扩缩容、故障重建、资源隔离全部交给开源组件，不用手写服务器管控代码。

---

## 三、2. 任务生命周期：YAML 分段配置 5 阶段串行步骤
不再把脚本写在代码/HCL 里，**拆分为独立 YAML**，一对一对应 `prepare / pre_run / run / post_run / cleanup` 5 个生命周期，支持 Hook、超时、重试、环境变量。

### 2.1 目录结构（配置解耦，易维护）
```
task_lifecycle/
├── llm_task.yaml        # 大模型任务全生命周期配置
├── sd_task.yaml         # 图像生成任务
├── asr_docker_task.yaml # Docker+ASR任务
└── common_hooks.yaml    # 全局公共Hook（统一日志、告警）
```

### 2.2 单任务 YAML 标准格式（`llm_task.yaml`）
分阶段定义**执行命令、超时、重试、前置依赖、输出变量、中间件动作**，代码仅做解析执行：
```yaml
# 任务基础元信息
task_meta:
  task_type: "llm_infer"
  description: "大模型异步推理任务"
  global_timeout: 1800

# 全局环境变量（全阶段共享）
env:
  MODEL_PATH: "/opt/ollama"
  FILE_SERVER: "http://file-svr:8081"
  REDIS_ADDR: "redis://redis:6379"
  ROCKETMQ_ADDR: "rocketmq-namesrv:9876"

# ========== 5个串行生命周期阶段（严格按顺序执行） ==========
lifecycle:
  # 阶段1: Prepare 环境准备
  prepare:
    enable: true
    timeout: 120
    retry: 1
    run_cmd: "uv venv && uv pip install -r requirements.txt"
    # 执行前Hook
    pre_hook: "echo [Prepare Start] $(date)"
    # 执行后Hook：结果写入Redis缓存
    post_hook: "redis-cli SET task:{{requestID}}:prepare_status success"

  # 阶段2: PreRun 运行前置（拉起Docker/服务/Tmux）
  pre_run:
    enable: true
    timeout: 60
    run_cmd: "docker start ollama-svc"
    post_hook: "etcdctl put /task/{{requestID}}/pre_run ready"

  # 阶段3: Run 核心业务执行
  run:
    enable: true
    timeout: 300
    run_cmd: "curl http://127.0.0.1:11434/api/generate -d '{\"prompt\":\"{{prompt}}\"}'"
    # 输出内容存入Redis
    output_to_redis: true
    redis_key: "task:{{requestID}}:result_text"

  # 阶段4: PostRun 后置处理（文件转存、结果组装）
  post_run:
    enable: true
    timeout: 90
    run_cmd: "mv /tmp/output.bin ${FILE_SERVER}/{{requestID}}.bin"
    # 推送结果到RocketMQ消息队列
    mq_push:
      mq_topic: "task_result_topic"
      body: '{"requestID":"{{requestID}}","file_url":"${FILE_SERVER}/{{requestID}}.bin"}'

  # 阶段5: Cleanup 资源清理（必执行，防泄漏）
  cleanup:
    enable: true
    timeout: 60
    run_cmd: "docker stop ollama-svc && pkill -f ollama && rm -rf /tmp/*"
    post_hook: "etcdctl del /task/{{requestID}}/*"

# 阶段依赖：控制串行等待（默认顺序执行，可自定义依赖）
deps:
  pre_run: ["prepare"]
  run: ["pre_run"]
  post_run: ["run"]
  cleanup: ["post_run"]
```

> 核心价值：**所有执行逻辑配置化**，新增/修改任务只改 YAML，无需改代码。

---

## 四、3. 任务编排核心：Ray Actor + K8s 集群（实现串行生命周期）
### 3.1 选型理由
1. **Ray Remote Task 是无状态**，不适合持有多阶段串行状态；**Ray Actor 是有状态常驻实例**，完美承载「五步串行状态机」。
2. Ray 原生支持部署在 **K8s** 上，K8s 负责集群服务发现、网络通信、节点依赖等待，不用自研集群通信。
3. Actor 内部串行执行 5 个生命周期步骤，天然实现**步骤等待、顺序约束、Hook 串联**。

### 3.2 K8s 部署 Ray 集群（复用官方镜像，零容器镜像开发）
直接使用 Ray 官方 K8s 部署模板，把 Ray Head / Ray Worker 以 Pod 形式跑在 K8s 集群中：
1. 应用 Ray 官方 `ray-cluster.yaml` 快速拉起集群
2. K8s 内部统一域名访问：`ray-head.ray-system.svc.cluster.local`
3. 中间件（Redis/Etcd/RocketMQ）同样以 K8s Deployment 部署，集群内直接服务发现

### 3.3 Ray Actor 模型设计（最少代码实现编排）
**仅编写轻量胶水代码**，能力：解析 YAML、按顺序调用5个阶段、操作中间件、执行Hook。
Actor 内部状态流转：
`IDLE → PREPARE → PRE_RUN → RUN → POST_RUN → CLEANUP → FINISH`

#### 极简核心代码（`ray_actor_scheduler.py`）
```python
import ray
import yaml
import redis
from rocketmq.client import Producer, Message
import subprocess
import time

# ========= 初始化客户端（K8s 服务发现，直接用内部域名） =========
redis_cli = redis.Redis(host="redis", port=6379, decode_responses=True)
# RocketMQ、Etcd 客户端同理，直接复用开源SDK

# 加载YAML生命周期配置
def load_task_yaml(yaml_path: str) -> dict:
    with open(yaml_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

# 执行Shell命令
def exec_cmd(cmd: str) -> str:
    if not cmd:
        return ""
    return subprocess.getoutput(cmd)

# ========= Ray 有状态 Actor（核心编排单元） =========
@ray.remote
class TaskLifecycleActor:
    def __init__(self):
        self.status = "IDLE"
        self.cfg = None
        self.req_id = ""
        self.params = {}

    # 入口：接收请求，启动全生命周期
    def start_task(self, req_id: str, task_yaml_path: str, params: dict):
        self.req_id = req_id
        self.params = params
        self.cfg = load_task_yaml(task_yaml_path)
        env = self.cfg["env"]
        # 全局变量渲染 {{key}}
        render_ctx = {"requestID": req_id, **params, **env}

        # 严格串行执行 5 个生命周期
        try:
            self._prepare(render_ctx)
            self._pre_run(render_ctx)
            self._run(render_ctx)
            self._post_run(render_ctx)
        finally:
            # Cleanup 强制执行，兜底防泄漏
            self._cleanup(render_ctx)

        return {"requestID": req_id, "status": "finished"}

    # 1. Prepare 阶段
    def _prepare(self, ctx):
        self.status = "PREPARE"
        stage = self.cfg["lifecycle"]["prepare"]
        exec_cmd(stage["pre_hook"].format(**ctx))
        exec_cmd(stage["run_cmd"].format(**ctx))
        exec_cmd(stage["post_hook"].format(**ctx))

    # 2. PreRun 阶段
    def _pre_run(self, ctx):
        self.status = "PRE_RUN"
        stage = self.cfg["lifecycle"]["pre_run"]
        exec_cmd(stage["run_cmd"].format(**ctx))
        exec_cmd(stage["post_hook"].format(**ctx))

    # 3. Run 核心执行
    def _run(self, ctx):
        self.status = "RUN"
        stage = self.cfg["lifecycle"]["run"]
        res = exec_cmd(stage["run_cmd"].format(**ctx))
        # 结果写入Redis
        if stage.get("output_to_redis"):
            redis_cli.set(stage["redis_key"].format(**ctx), res)

    # 4. PostRun 后置处理 + 推MQ
    def _post_run(self, ctx):
        self.status = "POST_RUN"
        stage = self.cfg["lifecycle"]["post_run"]
        exec_cmd(stage["run_cmd"].format(**ctx))
        # 推送RocketMQ
        mq_cfg = stage["mq_push"]
        producer = Producer("group1")
        producer.connect("rocketmq-namesrv:9876")
        msg = Message(mq_cfg["mq_topic"])
        msg.set_body(mq_cfg["body"].format(**ctx))
        producer.send(msg)

    # 5. Cleanup 清理（finally 必执行）
    def _cleanup(self, ctx):
        self.status = "CLEANUP"
        stage = self.cfg["lifecycle"]["cleanup"]
        exec_cmd(stage["run_cmd"].format(**ctx))
        exec_cmd(stage["post_hook"].format(**ctx))
        self.status = "FINISH"

# ========= 启动入口（K8s + Ray 集群内运行） =========
if __name__ == "__main__":
    # 连接K8s内部Ray集群
    ray.init(address="ray://ray-head.ray-system.svc.cluster.local:10001")
    # 创建Actor实例（可批量创建做多实例负载）
    actor = TaskLifecycleActor.remote()
    # 模拟调用
    # future = actor.start_task.remote("uuid-123", "./task_lifecycle/llm_task.yaml", {"prompt":"hello"})
    # ray.get(future)
```

### 关键特性（复用能力）
1. **串行编排**：Actor 单线程依次执行5个阶段，天然满足「分步串行」，无需手写流程引擎。
2. **状态持有**：Actor 常驻内存，记录当前执行阶段，配合 Etcd 持久化全局状态。
3. **集群通信**：依托 K8s 服务发现，Ray 跨节点 Actor 直接通信，无需自研 RPC/集群管理。
4. **中间件复用**：直接使用 Redis/Etcd/RocketMQ 官方 Python SDK，仅做调用。

---

## 五、4. 全链路整合 & OpenStack 复用方案（整体流转）
### 4.1 完整调用链路（从请求到结果闭环）
```
客户端请求
    ↓
APISIX（网关，K8s部署）→ 生成 requestID
    ↓
Ray Head 节点 → 调度 Ray Actor（有状态任务实例）
    ↓
Actor 加载对应 YAML 配置 → **串行执行5个生命周期**
    ├─ Prepare → 操作Redis/Etcd 记录状态
    ├─ PreRun → 拉起Docker/进程（底层机器由 OpenStack 托管）
    ├─ Run → 执行业务脚本/模型推理
    ├─ PostRun → 结果写入Redis + 推送RocketMQ
    └─ Cleanup → 强制清理资源，销毁进程/容器
    ↓
结果分流：
  1. 客户端轮询 → 查 Redis/Etcd 获取状态&文本/文件链接
  2. 下游服务 → 消费 RocketMQ 队列获取异步结果
```

### 4.2 OpenStack 深度复用场景（彻底减少自研代码）
1. **算力节点生命周期**
   - 闲时缩容、忙时扩容：Terraform + OpenStack API 动态创建/销毁虚拟机，**不用写机器管理代码**。
   - 节点故障：OpenStack 虚拟机自愈、重启，K8s 重建 Pod，双层容错。
2. **资源配额&隔离**
   - OpenStack Flavor 定义 CPU/内存/磁盘配额，实现任务资源隔离，替代自研限流/配额。
3. **网络&安全**
   - OpenStack 网络、安全组统一管控端口、访问权限，不用自研防火墙/网络规则。
4. **存储挂载**
   - OpenStack 块存储卷挂载到计算节点，统一管理任务临时文件、模型文件。

> 总结：**底层硬件/虚拟机/网络/存储 100% 交给 OpenStack**，上层只关心「任务生命周期编排」。

---

## 六、5. 整体部署清单（全开源组件，最小化自研）
### 组件清单（全部成熟开源，无自研中间件）
1. **IaAS**：OpenStack + Terraform（HCL）→ 底层资源声明与管理
2. **集群编排**：Kubernetes(K8s) → Ray、中间件、网关容器化部署、服务发现
3. **任务调度**：Ray（Actor模型）→ 5阶段生命周期串行编排、异步任务
4. **配置中心**：YAML（生命周期步骤）+ Etcd（动态配置/元数据）
5. **缓存**：Redis → 任务状态、执行结果缓存（供轮询查询）
6. **消息队列**：RocketMQ → 结果异步推送、解耦上下游
7. **网关**：APISIX → 统一接口入口、路由、限流
8. **运行时**：Docker、Tmux、uv、Python/Shell 脚本（原生工具）

### 自研代码体量（极少）
1. YAML 解析器 + Ray Actor 编排逻辑（几百行 Python）
2. 各中间件简单调用（Redis/Etcd/RocketMQ SDK 封装）
3. APISIX 简单路由配置（无代码）
4. Terraform HCL + 任务 YAML（纯配置，不算代码）

**整体自研代码 < 1000 行**，绝大部分能力由开源组件承接。

---

## 七、6. 扩展与生产优化（基于现有架构）
1. **横向扩容**
   - Ray Actor 做多实例部署，K8s HPA 弹性扩缩 Pod。
   - OpenStack + Terraform 弹性增减算力虚拟机。
2. **状态持久化**
   - 关键阶段状态写入 Etcd，集群重启不丢失任务进度。
3. **重试&容错**
   - YAML 内配置单阶段重试、超时，Actor 捕获异常后执行 Cleanup。
4. **监控告警**
   - 复用 Prometheus + Grafana 监控 K8s、Ray、中间件、OpenStack 指标。
5. **权限&鉴权**
   - APISIX 鉴权 + OpenStack 租户隔离，双层权限控制。

---

## 八、总结（核心复用逻辑复盘）
1. **IaAS 层面**：用 **Terraform(HCL) + OpenStack** 实现标准 IaC，彻底放弃自研服务器/网络/存储管理。
2. **任务流程层面**：用 **Ray Actor 有状态模型** 实现 5 生命周期串行编排，替代自研状态机/流程引擎。
3. **配置层面**：拆分 **YAML 分阶段配置**，所有执行脚本、Hook、中间件动作配置化。
4. **集群&通信**：**K8s** 统一托管所有服务、提供集群网络与服务发现，Ray 跑在 K8s 之上。
5. **数据&消息**：直接复用 **Redis/Etcd/RocketMQ** 做缓存、元数据、消息推送，仅调用SDK。

这套架构完全遵循「**开源组件拼装 + 配置驱动 + 极简易研胶水代码**」原则，符合云原生 + IaC 标准，同时完美落地你要求的：Terraform IaAS、YAML 生命周期、Ray Actor 编排、K8s 集群通信、多中间件结果流转。