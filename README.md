# WebDavAggregation

将多个 WebDAV 存储聚合为一个，推荐配合 OpenList 使用。Rust 实现，无数据库依赖。

## 构建

```bash
cargo build --release
```

二进制：`target/release/webdav-agg`。也可从 [Releases](https://github.com/ApliNi/WebDavAggregation/releases) 下载。

## 使用

将 `config.example.yml` 复制为 `config.yml`，按需修改后同目录启动：

```bash
./target/release/webdav-agg config.yml
```

不传参数时默认读取当前目录 `config.yml`。配置严格解析，未知字段会导致启动失败。

下载跟随上游 301/302/307/308 临时链接（OpenList 默认行为），跨主机不转发认证信息；写操作与 PROPFIND 不跟随重定向，上游需直接返回 WebDAV 响应。重定向超过 5 跳时返回 502，不透传上游真实地址。上游连接超时 10s；读请求等待响应头上限 120s；写请求不设总时长上限，慢速但持续有进展的上传不会被固定 deadline 截断。

## 聚合机制

- **读取**：PROPFIND 扇出到所有上游，按“目录优先 → 修改时间新 → 存储 id 字典序小”规则合并；GET/HEAD 定位到 winner 所在存储后原样转发， Range/If-* 请求头与响应头透传。上游 PROPFIND 等发现请求遇到 4xx/5xx、网络或解析失败时透传对应状态（网络错误为 502），不折叠为空结果，避免同步工具误判为资源已删除。`fail_on_upstream_error` 默认 `true`：任一上游失败会使该次聚合读失败（fail-closed，数据更安全）；设为 `false` 时跳过失败上游，返回其余正常上游的数据，全部上游均失败时仍返回错误。写操作的发现/预检同样遵循该策略，失败上游在本次请求中被跳过。
- **写入**：按 `data.yml` 中统计的已用容量与配置 capacity 选择上游；请求体先完整落盘到 `data.yml` 同级 `spool`，再上传到所选上游同目录的隐藏临时文件，最后以 MOVE 原子提交。请求取消或上传失败会清理临时文件与 spool，启动时也会清扫残留的 `.part`。写入只在父目录允许的上游节点中选择，避免父目录缺失时固定返回 409；MKCOL 仅在能看到父目录的上游创建，聚合视图为各上游并集。
- **移动/复制**：`MOVE`/`COPY` 在源存在的每个上游节点执行，成功后清理其它上游同路径的旧副本，避免聚合视图被幽灵副本遮蔽，统计按各节点子树结算；`Overwrite: F` 且目标存在时返回 412。COPY/MOVE 到不存在的目标返回 201、覆盖返回 204。`Destination` 只接受本机 Host 的绝对 URI 或路径形式，跨主机绝对 URI 返回 502。
- **删除**：先递归发现各节点子树，默认任一路发现失败时整次操作失败（不猜删除）；`fail_on_upstream_error: false` 时跳过失败节点，仅对其余正常节点执行删除。全部可发现时扇出删除并汇总状态码，按各节点实际子树大小与文件数扣减统计。资源不存在时返回 404。
- **配额**：`used_bytes` / `file_count` 保存在 `data.yml`，统计变更以 3s 合并写盘，正常关闭时立即刷写。仅当全部上游均为物理容量模式时才报告 `quota-*` 可用空间，比例权重模式不伪造配额。

## 统计与扫描

`data.yml` 持久化每个存储的 `used_bytes`、`file_count` 与 `last_scan`，示例：

```yaml
version: 1
storages:
  node-a:
    used_bytes: 123456789
    file_count: 42
    last_scan: 2026-12-12T00:00:00Z
properties:
  "/some/path":
    "{http://example.com/ns}custom": value
    "{}nonamespace": value
```

`storages` 的 key 即上游 `id`，作为唯一索引与上游一一对应；一律以字符串保存和比较（`'1'` 与 `node-a` 同等对待），`id` 小者按字典序判定。

- 存储 id 首次出现时在后台执行全量扫描，单个上游扫描失败不影响服务启动；扫描按配置顺序串行进行，期间写入通过 delta 记账保证统计准确。
- `scan_interval`（默认 `13d`）控制到期重扫，默认取质数天以让到期时间分散、避免多个存储/实例集中全量扫描；后台每小时检查一次。设为 `0` 关闭周期重扫，但首次启动且无统计数据时仍会扫描一次。
- 需手动重扫某存储时，删除 `data.yml` 或把该存储 `last_scan` 改为旧时间，然后重启。
- 其余时间不扫描存储；请求只做路由与聚合，不维护逐文件索引。

## 配置

```yaml
# WebDAV 聚合服务监听地址
# 聚合存储服务挂载于 /dav 路径, 例如 http://127.0.0.1:5245/dav
listen: 127.0.0.1:5245

# 下游客户端认证, 整块注释 (不配置) 则不启用认证
auth:
  user: admin
  pass: 123456

# 上游请求网络代理
proxy: ''

# 聚合器同时处理的下游请求数上限 (默认 64; 0 表示不限)
# 超限的请求立即返回 503 Service Unavailable
max_requests: 64

# 上游连接失败或返回错误时是否直接向请求方报错 (默认 true)
# true: 任一上游失败则本次请求失败 (fail-closed)
# false: 跳过失败上游, 返回其余正常上游的数据; 全部上游均失败时仍返回错误
fail_on_upstream_error: true

# 存储多久未扫描则触发一次全量扫描 (默认 13d)
# 默认取质数天, 与按小时检查、按周/按月等运维节奏不易对齐, 到期更分散
# 后台检查每小时执行一次, 扫描串行进行, 不影响正在进行的传输
# 设为 0 关闭周期重扫, 但首次启动且无统计数据时仍会扫描一次
scan_interval: 13d

# 上游服务列表
upstream:

- id: node-a # 节点唯一 ID, 字符串 (如 node-a), 同配置内不可重复; 纯数字也接受并按字符串处理
  url: http://127.0.0.1:5243
  user: admin
  pass: 12345
  # capacity 支持以下两种模式, 同一配置内不可混用:
  # 1. 物理容量限额模式: 如 2T, 200G, 100M (超出限额时返回 507 Insufficient Storage)
  # 2. 比例权重模式: 如 1.00, 2.00 (无物理容量上限, 多节点根据统计用量与权重比例均衡写入)
  capacity: 2T
  # 单上游同时发起的请求数上限 (默认 8; 0 表示不限)
  concurrency: 8

- id: node-b
  url: http://127.0.0.1:5244
  user: admin
  pass: 12345
  capacity: 2T
  concurrency: 8

```

`id` 是节点的唯一索引，可为任意非空、不含空白的字符串（如 `node-a`），用于日志区分与 `data.yml` 中的统计归集；同配置内不可重复。纯数字同样接受，按十进制字符串处理，旧配置的 `id: 1` 无需改动即可继续使用。

`capacity` 支持两种模式，同一配置不可混用：
- 绝对容量：`2T`、`200G`、`100M`、`1024B`，支持二进制单位后缀；
- 比例权重：`1.00`、`2.00`，按当前已用量与权重比例均衡。

`auth` 需同时填写 `user` 与 `pass`；整块省略表示不启用认证。认证为 HTTP Basic（scheme 大小写不敏感），启用后所有请求（含 `OPTIONS /` 与 `OPTIONS *`）均要求认证。`proxy` 留空表示不使用代理，支持 http/https/socks5。

`max_requests`（默认 `64`）限制聚合器同时处理的下游请求数，超出时立即返回 `503 Service Unavailable`；设为 `0` 表示不限。每个上游的 `concurrency`（默认 `8`）限制该上游同时发起的请求数（含 PROPFIND、HEAD、GET、PUT 等所有上游请求），设为 `0` 表示不限。这两个值用于防止上游或聚合器被突发流量压垮。

`fail_on_upstream_error`（默认 `true`）决定上游连接失败或返回错误时的行为：`true` 时任一上游失败都会使本次请求失败并透传对应状态（网络错误为 502）；`false` 时跳过失败上游，继续返回其余正常上游的数据。即使设为 `false`，全部上游均失败时仍返回错误，不会伪造空结果。

## WebDAV 兼容性

支持 `OPTIONS`、`PROPFIND`、`PROPPATCH`、`GET`、`HEAD`、`PUT`、`DELETE`、`MKCOL`、`MOVE`、`COPY`、`LOCK`、`UNLOCK`。服务挂载于 `/dav`，其他路径返回 404（会记录 HTTP 访问日志）。启用认证时 `OPTIONS /` 与 `OPTIONS *` 也要求认证，通过后返回 200 及 DAV/Allow 能力头。

- **条件请求与 ETag**：GET/HEAD/PROPFIND 对同一资源给出一致的 ETag，上游未提供时生成稳定合成值；`If-Match` 按强比较、`If-None-Match` 按弱比较求值，并支持 WebDAV `If` 头。命中 `If-None-Match` 返回 304 并带 `ETag`/`Last-Modified`，`Last-Modified` 为 GMT。
- **PROPFIND/PROPPATCH**：`PROPFIND` 的 `Depth: infinity` 返回 403 并带 `DAV:propfind-finite-depth` 错误体，非法请求体返回 400；`PROPPATCH` 的自定义属性持久化到 `data.yml` 的 `properties` 并可由 `PROPFIND` 显示，修改 live/protected 属性返回 403。`MKCOL` 带非空请求体返回 415。
- **锁**：支持 shared/exclusive 锁作用域及 `lockdiscovery`/`supportedlock` 属性，删除目录时检查子资源锁；锁为内存态，重启后失效。

## 校验

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
