# Cloud2qB

面向公益保种（如 Anna's Archive）的 **网盘 WebDAV → libtorrent 边车热喂片 → 单机 / 双机 qBittorrent 自动救种系统**。适合网盘已有完整副本、BT 群里仍有下载者卡在少量缺片的场景。默认只用本机，不需要第二台机器、WebSeed 代理或 AI Key。

**先让 BT 自己跑，再把网盘流量花在最难拿到的片上。** qBittorrent 负责写盘和对外分发；边车只与指定的 qB 节点交换数据。请仅用于有权下载和分发的内容，遵守网盘、网络和站点的使用规则。

## 数据流

```mermaid
flowchart LR
    M[候选清单 + 网盘目录] --> S[探路与准入]
    S --> P[领跑集群 / 稀缺片计划]
    P -->|按需 Range| D[WebDAV / CDN]
    D -->|断点续传 + 字节计量| V[SHA-1 校验]
    V -->|仅合格片| H[临时 upload-only 边车]
    H -->|回环 BT| L[本机 qBittorrent]
    H -.->|内网 BT，可选| R[远端 qBittorrent]
    L <--> W[BT 节点群]
    R <--> W
    L -->|WebUI| F[分片状态 / 增量上传反馈]
    R -.-> F
    F -->|debt / uptake| P
    F --> A[快照归档 / 可选 AI 审核]
    A -.-> S
    F --> U[三速率 HUD]
```

- **零停种热喂片** · `relay_hot.py` 只加载校验过的 v1 元数据和分片，移除发现源，关闭 DHT、PeX、LSD、端口映射，精确放行一个接收 IP。通过标准 BT 协议送片，再查 qB 的 `pieceStates`。热喂片本身不写 qB 数据目录、不需要停种或强制重校验。
- **主动探路和定向补缺** · `pikpak_auto_relay.py` 以 `1 KiB/s` 选一个小文件，避免全不选时进入 `forcedUP` 看不到需求。`relay_b2.py`、`relay_flow.py` 和 `relay_rolling.py` 根据领跑集群进度、外部供给与可用度推断最稀缺片，优先复用缓存。根据已花费字节（`debt`）和新增消费（`uptake`）限流；默认留一个哨兵文件，尽量保持整包 `<100%` 观察其他节点毕业。发现 `total_wanted` 明显低于选中量时，尝试切换文件优先级 `6 → 1` 自愈。
- **抗抖动 WebDAV** · `pikpak_supplement.py` 限速解析 `dav.mypikpak.com` 的 302，缓存直链，复用 `dl-*` CDN HTTPS 连接。滚动调度默认最多 16 个下载线程，支持慢连接熔断、分片内 HTTP Range 续传和跨文件拼片。`BatchMeter` 记录实际读取、重试和中断后不确定的字节，不把整包大小当作消耗。
- **可选多模态审核** · `relay_ai_review.py` 用 Pillow 生成 qB 风格节点表和分片可用度热力条。可调用 OpenAI 兼容接口（如支持图像输入的 `deepseek-flash` 部署），进行准入审核和连续 10 帧近零速裁决（每帧间隔 15 秒，阈值 ≤4 KiB/s）。关闭或缺 Key 时用规则；本地仍保存开始快照，并在毕业或结束删种前尝试保存结束快照和对比报告。
- **迅雷风格三速率悬浮窗** · `relay_hud.py` 用 PySide6 显示置顶圆角半透明面板和波形，每 1.5 秒刷新。`↓` 网盘供给来自日志滑窗，`◈` 去重净有效上传按活跃接收者数折算，`↑` 物理总上传来自受管任务的 qB 实时速率。净速率是估算值，不是逐包去重统计。

> **运行边界**：零停种指默认热喂片过程，不是整个任务生命周期。调度器会添加磁链、调整优先级和限速，准备阶段可能短暂停止受管任务；拒绝、毕业或放弃时可删除受管种子及其独占数据。请使用独立 qB 实例和空数据目录，不要指向已有生产任务。毕业后删除网盘目录默认关闭。

## 快速开始（Linux）

### 1. 安装与离线测试

需要 Python 3.10+、带 Python 绑定的 libtorrent 2.1、Pillow、GNU `du`，建议安装 Noto Sans CJK 字体。使用 qBittorrent 5.x 的 WebUI v2 API，需支持 `pieceAvailability`、`pieceStates`、`torrentPeers`、导出元数据和文件优先级操作。

```bash
cd Cloud2qB
python3 -m venv --system-site-packages .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
python3 -m unittest discover -s . -p "test_*.py"
```

若 PyPI 没有对应平台的 libtorrent wheel，请通过发行版或源码安装 **2.1 系列 Python 绑定**，并使用与绑定匹配的 Python。若系统包未提供 pip 元数据，可单独安装 Pillow。用 `python3 -c 'import libtorrent as lt; print(lt.__version__); assert hasattr(lt.torrent_info, "layout")'` 检查。测试共 90 个，使用合成元数据、模拟接口、临时目录和回环 BT 传输，不需要真实账号。

### 2. 创建私有配置

```bash
umask 077
cp config.example.json config.json
chmod 600 config.json
```

填写 `local` 和 `webdav` 的 `username`、`password`，也可用下表环境变量。启用本机 qB WebUI，确认 URL 和监听端口可用。创建分类 `pikpak_relay`，关闭自动管理路径，设置**未完成下载目录为 `<local.data_dir>/.incomplete`**。默认保存目录为仓库下的 `runtime/data`，qB 看到的路径须与调度器一致。请为该目录和网盘副本预留空间并单独备份。

### 3. 准备候选清单和网盘副本

默认读取 `runtime/relay/manifest.tsv`，UTF-8，制表符分隔。最小列为 `btih`、`name`、`num_files`；可选 `source`、`size_gb`、`live_seeders`、`live_leechers`。下例只创建表头，随后填入你获授权的真实记录：

```bash
mkdir -p runtime/relay runtime/data/.incomplete
printf 'btih\tname\tnum_files\tsource\n' > runtime/relay/manifest.tsv
```

- `btih` 为 40 位十六进制 v1 InfoHash。需多文件平铺结构 `根目录/文件名`，最多 7000 个文件，不能有同名文件。纯 v2、嵌套目录不适用。
- WebDAV 账户应能对 `/My Pack` 执行 `PROPFIND`，支持 HTTPS 和 Range。比如 `r_123.torrent` 对应 `/My Pack/123/`，目录内直接放各文件。调度器还会尝试以清单中的完整名称匹配目录。准入前检查文件名及字节大小，真正送片前再校验 SHA-1。
- 还可导入 `runtime/relay/swarm_triage.json`（含 `rows` 数组）和 `runtime/torrents/annas_torrents_*.json.gz`（可补全来源及文件数）。没有文件数的候选不会调度。`runtime/torrents/retired_hashes.txt` 中的哈希会被排除。
- 可选：`python3 -m tools.pikpak_finder --limit 20 --export-batches` 会访问公开候选数据源并尝试从已配置的 qB 去重。检查输出的 `pikpak_<N>_manifest.tsv`，补全缺失文件数，确认授权后再导入 `manifest.tsv`。**不会自动把数据搬入网盘。**

### 4. 查看状态，再启动

```bash
python3 pikpak_auto_relay.py --status   # 登录并查询状态，不调度任务；不验证 WebDAV
python3 pikpak_auto_relay.py --daemon   # 前台持续运行，实际操作 qB
```

`--once` 运行一轮并等待在途作业，**不是试运行**。默认热喂片无需启动 WebSeed 服务。桌面可另开终端运行 `python3 -m pip install PySide6` 和 `python3 relay_hud.py`。

## 配置参考

按顺序选择**一份**配置：`CLOUD2QB_CONFIG` 指向的文件 → 项目根目录 `config.json` → `$XDG_CONFIG_HOME/cloud2qb/config.json`（默认 `~/.config/cloud2qb/config.json`）。工作区和本机数据目录的相对路径以项目根目录为基准。修改后在下次启动时加载。

| 配置项 | 含义 |
| --- | --- |
| `workspace` | 默认 `runtime`，下分 `relay/` 状态、`torrents/` 目录索引和 `data/` 下载数据。自定义工作区建议放在仓库外。 |
| `local` | `url`、`username`、`password`、`data_dir` 和展示名 `name`。`data_dir` 为空时随工作区。边车固定 `127.0.0.1 → 127.0.0.1`。 |
| `remote` | 可省略或设 `enabled: false`。状态键始终为 `local` / `remote`，显示名可自定义，不参与文件路径构造。 |
| `webdav` | `url` 默认 `https://dav.mypikpak.com`，另填 WebDAV 专用凭证。其他服务需具备相同的目录和 Range 语义。 |
| `ban_cheating_peers` | 默认 `false`，只在当前任务过滤疑似异常节点。设为 `true` 后还会调用 qB 的全局 `banPeers`，详见下文。 |
| `protected_hashes` | 不参与调度的完整 v1 哈希数组。已记录的保护项也会保留在工作区状态中。 |
| `ai` | 同时设置 `enabled: true`、`base_url`、`api_key` 才启用；`model` 须支持图片及 JSON 响应。基址如 `https://api.example.org/v1`，代码追加 `/chat/completions`。 |
| `delete_remote_on_graduation` | 默认为 `false`。开启后还需运行同配置的 WebSeed 网关。毕业证据和已验证目录通过检查后会删除整个云目录，包括其中额外文件。勿与其他用途共用目录。 |

凭证环境变量优先于 JSON：`CLOUD2QB_LOCAL_USER` / `CLOUD2QB_LOCAL_PASSWORD`、`CLOUD2QB_REMOTE_USER` / `CLOUD2QB_REMOTE_PASSWORD`、`CLOUD2QB_WEBDAV_USER` / `CLOUD2QB_WEBDAV_PASSWORD`、`CLOUD2QB_AI_API_KEY`。不要将真实凭证写入示例、命令行、日志或 Git。

### 节点进度异常检测

调度器按任务、按 IP 汇总各连接的增量上传，双机同时上报时取较高进度。首次观察建立基线，不拿升级前累计的流量判定异常。仅当对方当前进度大于 0 且低于 99.5% 时检查：

- **进度倒退（`rewind`）**：基线后已上传至少 64 MiB，当前进度比历史最高值低 **超过 2.5 个百分点**。换端口重连也会检查。
- **上传与进度不符（`ratio-cheat`）**：基线后已上传至少 256 MiB，按最高进度估算的新增数据量加上 32 MiB 容差，仍不足上传量的 25%。

命中后记一条掩码 IP 的 `PBH-FILTER` 日志，不再计入有效等待者、领跑集群或后续消费反馈，并撤销该 IP 的毕业计数。实际上传字节仍保留在账本中。**过滤不等于阻止 qB 上传**。共享出口、客户端延迟上报可能导致误判，建议先看日志。开启自动封禁后，会在观察到该 IP 的每个 qB 实例上分别封禁，影响该实例的所有种子；失败 60 秒后若仍在线再试。关闭开关不会撤销已有封禁。

### 双机部署

调度器和 DAV 热补下载仍在本机运行。仅在需要第二个 qB 时启用 `remote.enabled`，替换示例的 RFC 5737 文档地址：

1. `bind_ip` 是**调度机**实际拥有的内网 IPv4，`peer_ip` 是**远端 qB** 的内网 IPv4。仅通过可信内网或加密隧道访问 WebUI 和 BT TCP 监听端口，不将管理端口暴露到公网。
2. 配置远端 WebUI 地址及凭证、独立分类和绝对 `data_dir`，预建该目录并同样配置 `.incomplete`。两个节点各自维护数据，不要求共享盘。
3. 配置非交互 SSH，预先核验主机密钥。`ssh_host` 可填 SSH 配置别名或 `用户@主机`，留空取 `peer_ip`。远端需 Python 3.10+、GNU `df`；容量检查、释放统计和兼容批处理通过 SSH 执行。单机模式不会发起远端登录或 SSH。

### 可选网关和后台服务

- `python3 -m tools.pikpak_webseed_daemon` 启动可选 BEP-19 网关，监听回环 `18088`，启用远端时还会绑定指定内网 IP。管理接口仅限回环；网关不会修改 qB 的安全设置。`--prefer-a` 是旧 WebSeed 路径，120 秒无流量可回退。`tools/relay_batch.py` 为共用 worker；`relay_urgent.py` 保留兼容处理。独立工具 `pikpak_supplement.py --merge-and-recheck` 会停种、合并文件并重校验，不属于热喂片路径。
- `systemd/cloud2qb.service.example` 是 **用户级**模板，假设项目位于 `%h/Cloud2qB`，配置位于 `%h/.config/cloud2qb/config.json`。按实际路径调整后，保存为 `~/.config/systemd/user/cloud2qb.service`。确认未在前台运行同一工作区后，再由部署者执行 `systemctl --user daemon-reload` 和 `systemctl --user enable --now cloud2qb.service`。

## 分流、省流与隐私

- WebDAV 解析和 CDN 载荷分开观察。`dav.mypikpak.com` 走稳定且合规的线路，`dl-*` 下载域名按实测选择低延迟大带宽出口。若直链绑定出口 IP，应保持一致。热补默认不读取系统 HTTP 代理，分流应配置在网络层；不要把 WebDAV Authorization 转发给 CDN。
- 先看外部 BT 的完成时间、`debt` 和新增上传，再决定是否增大并发。出现 429 时优先降低 `relay_flow.MAX_REQUESTS`，不要频繁刷新签名链接。默认共享下行计量上限为 4 TB，本机预算 256 GiB，远端预留 50 GiB；账本跨天累计，不代表网盘官方余额。
- `runtime/relay/` 下有状态、网盘流量账本、探测元数据、快照和 `RESCUE_ARCHIVE_REPORT.md`。其中 `private_peers/` 及内部状态可能包含**完整节点 IP**。启用 AI 时会将名称、节点统计、掩码地址和截图传给配置的服务。不要公开工作区、磁链、签名 URL、Token 或真实配置；发布前检查 `git status` 和暂存差异。

## 致谢与许可

感谢公益保种志愿者、Anna's Archive 社区，以及 qBittorrent、libtorrent、Pillow、Qt for Python / PySide6 等开源项目。Cloud2qB 为独立项目，与网盘、客户端及 AI 服务提供方无隶属关系。

代码采用 [MIT License](LICENSE)，不包含网盘内容、种子、运行记录或账户凭证。
