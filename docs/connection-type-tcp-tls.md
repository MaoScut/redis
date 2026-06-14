# Redis TCP/TLS connection type 链路调研

本文面向新增 connection type 的实现。重点整理现有 TCP 和 TLS 如何接入 Redis 的连接抽象、监听接入、client 绑定、读写事件、出站连接、IO 线程迁移和释放生命周期。

## 1. 核心对象

### `ConnectionType`

定义在 `src/connection.h`。这是每种连接类型必须实现的虚表，当前内置类型包括：

- TCP: `CONN_TYPE_SOCKET` / `"tcp"`，实现在 `src/socket.c`。
- Unix socket: `CONN_TYPE_UNIX` / `"unix"`，实现在 `src/unix.c`，大部分行为复用 TCP。
- TLS: `CONN_TYPE_TLS` / `"tls"`，实现在 `src/tls.c`。

关键方法分组：

- 类型生命周期: `init`, `cleanup`, `configure`。
- listener 和 accept: `listen`, `accept_handler`, `conn_create_accepted`, `accept`。
- outbound connect: `conn_create`, `connect`, `blocking_connect`。
- IO: `read`, `write`, `writev`, `set_read_handler`, `set_write_handler`。
- event loop 迁移: `unbind_event_loop`, `rebind_event_loop`。
- 特殊 pending data: `has_pending_data`, `process_pending_data`，当前主要给 TLS 使用。
- TLS/peer 信息: `get_peer_cert`, `get_peer_username`。

### `connection`

定义在 `src/connection.h`，是 Redis 上层保存的连接实例。重要字段：

- `type`: 指向 `ConnectionType`。
- `state`: `CONN_STATE_NONE / CONNECTING / ACCEPTING / CONNECTED / CLOSED / ERROR`。
- `fd`: 底层 fd。TLS 也是一个 TCP fd，只是多了 OpenSSL 状态。
- `flags`: `CONN_FLAG_CLOSE_SCHEDULED`, `CONN_FLAG_WRITE_BARRIER`。
- `refs`: handler 内保护引用计数，避免 handler 内 `connClose()` 直接释放正在执行的连接对象。
- `private_data`: 上层对象指针。正常 client 连接里是 `client *`。
- `conn_handler`: connect/accept 完成回调。
- `read_handler`, `write_handler`: 上层逻辑读写回调，典型值是 `readQueryFromClient` 和 `sendReplyToClient`。

`src/connhelpers.h` 里的 `callHandler()` 是连接类型调用上层 handler 的标准入口。它会增加 `refs`，执行 handler，之后如果看到 `CONN_FLAG_CLOSE_SCHEDULED` 且引用为 0，就再执行真正的 `connClose()`。

### `connListener`

定义在 `src/connection.h`，保存在 `server.listeners[CONN_TYPE_MAX]`：

- `fd[]`, `count`: 一组 listen fd。
- `bindaddr`, `bindaddr_count`, `port`: 监听配置。
- `ct`: 对应 connection type。
- `priv`: 类型自定义参数，Unix socket 用它传 permission。

## 2. 注册和启动链路

启动早期 `server.c:main()` 调用：

```text
initServerConfig()
ACLInit()
moduleInitModulesSystem()
connTypeInitialize()
...
loadServerConfig()
initServer()
initListeners()
InitServerLast()
```

`connTypeInitialize()` 在 `src/connection.c` 中注册内置类型：

```text
RedisRegisterConnectionTypeSocket()
RedisRegisterConnectionTypeUnix()
RedisRegisterConnectionTypeTLS()
```

TCP 和 Unix 是必需类型。TLS 在未启用 OpenSSL 构建时允许注册失败，`connectionTypeTls()` 会缓存 `NULL`。

`initListeners()` 在 `src/server.c` 中根据配置填充 listener：

- `server.port != 0` 时创建 TCP listener。
- `server.tls_port || server.tls_replication || server.tls_cluster` 时先调用 `connTypeConfigure(connectionTypeTls(), &server.tls_ctx_config, 1)` 初始化 TLS `SSL_CTX`。
- `server.tls_port != 0` 时创建 TLS listener。
- `server.unixsocket != NULL` 时创建 Unix listener。

之后遍历 `server.listeners`：

```text
connListen(listener)
createSocketAcceptHandler(listener, connAcceptHandler(listener->ct))
```

TCP 和 TLS 的 `listen` 都复用 `listenToPort()` 创建非阻塞 TCP listen fd。差异在各自的 `accept_handler` 和 accepted connection 实例。

## 3. 入站 TCP 链路

### 监听 accept

TCP listener 的 AE readable 事件调用 `connSocketAcceptHandler()`：

```text
anetTcpAccept()
connCreateAcceptedSocket(el, cfd, NULL)
acceptCommonHandler(conn, 0, cip)
```

`connCreateAcceptedSocket()` 创建普通 `connection`：

- `type = &CT_Socket`
- `fd = accepted fd`
- `state = CONN_STATE_ACCEPTING`
- `el = server.el`

### `acceptCommonHandler()`

入站 TCP/TLS/Unix 都走 `src/networking.c` 的 `acceptCommonHandler()`：

```text
检查 conn state 是否 ACCEPTING
检查 maxclients
createClient(conn)
connAccept(conn, clientAcceptHandler)
```

这里的顺序很重要：

1. maxclients admission 发生在 client 创建前，也发生在 TLS handshake 前。
2. `createClient(conn)` 会把 `client *` 绑定到 conn，并安装逻辑读 handler。
3. `connAccept()` 可以同步调用 `clientAcceptHandler()`，也可以返回后异步完成。
4. `connAccept()` 返回 `C_ERR` 时，调用方必须释放 `connGetPrivateData(conn)` 对应的 client。

### `createClient(conn)`

`createClient()` 位于 `src/networking.c`。传入非空 conn 时会做：

```text
connEnableTcpNoDelay(conn)
connKeepAlive(conn, server.tcpkeepalive)
connSetReadHandler(conn, readQueryFromClient)
connSetPrivateData(conn, c)
linkClient(c)
```

同时初始化 client 的 DB、认证状态、query buffer 状态、reply list、pubsub/watch/multi/replication 相关字段，并把 client 加入：

- `server.clients`
- `server.clients_index`
- `server.io_threads_clients_num[c->tid]`

TCP 的 `connSetReadHandler()` 直接创建底层 `AE_READABLE` 文件事件。

### TCP `connAccept()`

TCP 的 `connSocketAccept()` 很薄：

```text
要求 state == ACCEPTING
state = CONNECTED
callHandler(conn, clientAcceptHandler)
```

所以 TCP accepted 连接通常在同一调用栈内完成：

```text
connSocketAcceptHandler
  -> acceptCommonHandler
    -> createClient
    -> connAccept
      -> clientAcceptHandler
```

### `clientAcceptHandler()`

`clientAcceptHandler()` 是“transport accept 完成”的上层边界：

- 确认 `connGetState(conn) == CONN_STATE_CONNECTED`。
- protected mode 检查。
- 调用 `connGetPeerUsername()`，TLS 可从证书字段自动认证。
- `server.stat_numconnections++`。
- 触发 module client connected 事件。
- 如果启用 IO threads，调用 `assignClientToIOThread(c)`。

对 TCP 来说，到这里后连接就进入正常读写周期。

## 4. 入站 TLS 链路

TLS 在 listener 层也是 TCP accept，但 accepted connection 是 `tls_connection`。

### TLS context

`connTypeConfigure(connectionTypeTls(), &server.tls_ctx_config, ...)` 调用 `tlsConfigure()`：

- 校验 cert/key/CA 配置。
- 创建 server-side `redis_tls_ctx`。
- 如配置了 client cert/key，额外创建 client-side `redis_tls_client_ctx`。
- 设置 protocol、cipher、session cache、DH params、client auth 等 OpenSSL 参数。
- reconfigure 是原子替换，失败时保留旧 `SSL_CTX`。

### 监听 accept

TLS listener 的 AE readable 事件调用 `tlsAcceptHandler()`：

```text
anetTcpAccept()
connCreateAcceptedTLS(el, cfd, &server.tls_auth_clients)
acceptCommonHandler(conn, 0, cip)
```

`connCreateAcceptedTLS()` 会：

- 创建 `tls_connection`，其首字段是 `connection c`。
- `c.type = &CT_TLS`
- `c.fd = accepted fd`
- `c.state = CONN_STATE_ACCEPTING`
- `ssl = SSL_new(redis_tls_ctx)`
- 根据 `server.tls_auth_clients` 设置 `SSL_set_verify()`。
- `SSL_set_fd(ssl, fd)`
- `SSL_set_accept_state(ssl)`

### TLS `connAccept()`

`connTLSAccept()` 和 TCP 最大差异是 TLS handshake 可能无法一次完成：

```text
要求 state == ACCEPTING
c.conn_handler = clientAcceptHandler
ret = SSL_accept(ssl)
```

如果 `SSL_accept()` 成功：

```text
state = CONNECTED
callHandler(conn, c.conn_handler)
c.conn_handler = NULL
```

如果 OpenSSL 返回 `SSL_ERROR_WANT_READ` 或 `SSL_ERROR_WANT_WRITE`：

```text
registerSSLEvent(conn, WANT_READ/WANT_WRITE)
return C_OK
```

之后底层 fd 再次可读或可写时：

```text
tlsEventHandler()
  -> tlsHandleEvent()
    -> case CONN_STATE_ACCEPTING:
       SSL_accept()
       成功后 state = CONNECTED
       callHandler(conn, clientAcceptHandler)
```

所以 TLS 的 accepted client 在 `createClient()` 后已经存在并已 link 到 `server.clients`，但只有 TLS handshake 完成并进入 `clientAcceptHandler()` 后，才算真正完成 Redis 层连接接入。

## 5. 读写事件和 IO 语义

### 上层读路径

正常读事件最终调用：

```text
readQueryFromClient(connection *conn)
  -> client *c = connGetPrivateData(conn)
  -> connRead(c->conn, ...)
  -> processInputBuffer(c)
```

`connRead()` 的契约：

- 返回正数: 成功读到字节。
- 返回 0: 对端关闭，连接类型应进入 `CONN_STATE_CLOSED`。
- 返回 -1 且 `connGetState(conn) == CONNECTED`: 可重试，例如 EAGAIN、TLS WANT。
- 返回 -1 且 state 非 CONNECTED: 致命错误，client 会 async free。

TCP 的 `connSocketRead()` 是 `read(2)` 包装。TLS 的 `connTLSRead()` 是 `SSL_read()` 包装，并通过 `updateStateAfterSSLIO()` 把 OpenSSL WANT 状态映射成可重试。

### 上层写路径

回复构造时 Redis 先把 client 放入 `server.clients_pending_write`。在 `beforeSleep()` 中：

```text
handleClientsWithPendingWrites()
  -> writeToClient(c, handler_installed=0)
  -> connWrite() / connWritev()
```

如果一次没写完：

```text
installClientWriteHandler(c)
  -> connSetWriteHandlerWithBarrier(c->conn, sendReplyToClient, ae_barrier)
```

底层可写事件之后调用：

```text
sendReplyToClient(conn)
  -> writeToClient(c, handler_installed=1)
```

`connWrite()` / `connWritev()` 的契约和 read 类似：短写是正常情况，返回 -1 时上层根据连接 state 判断是可重试还是致命。

### TCP event handler

TCP 的 handler 是 `connSocketEventHandler()`：

- `CONNECTING + AE_WRITABLE`: 用 `anetGetError(fd)` 判断 non-blocking connect 是否成功，然后调用 `conn_handler`。
- `CONNECTED`: 根据 AE mask 调用逻辑 `read_handler` 和 `write_handler`。
- 默认先 read 后 write。
- 设置 `CONN_FLAG_WRITE_BARRIER` 时先 write 后 read，用于 AOF `appendfsync always` 场景。

TCP 的 `set_read_handler` / `set_write_handler` 和 AE 文件事件基本一一对应。

### TLS event handler

TLS 的 handler 是 `tlsEventHandler()` / `tlsHandleEvent()`。TLS 的复杂点是 OpenSSL 的一次逻辑读写可能需要等待相反方向的 fd 事件：

- `SSL_read()` 返回 `SSL_ERROR_WANT_WRITE`: 逻辑 read 需要等 fd writable。
- `SSL_write()` 返回 `SSL_ERROR_WANT_READ`: 逻辑 write 需要等 fd readable。

TLS 用两个内部 flag 记录这种反向依赖：

- `TLS_CONN_FLAG_READ_WANT_WRITE`
- `TLS_CONN_FLAG_WRITE_WANT_READ`

`updateSSLEvent()` 根据以下条件注册底层 AE 事件：

```text
need_read  = read_handler  || WRITE_WANT_READ
need_write = write_handler || READ_WANT_WRITE
```

进入 `CONN_STATE_CONNECTED` 后，`tlsHandleEvent()` 不只看 AE mask，也看 WANT flag 来决定调用哪个逻辑 handler：

```text
AE_READABLE  + read_handler       -> read_handler
AE_WRITABLE  + READ_WANT_WRITE    -> read_handler
AE_WRITABLE  + write_handler      -> write_handler
AE_READABLE  + WRITE_WANT_READ    -> write_handler
```

### TLS pending data

OpenSSL 可能已经从 fd 读入了明文数据，但这部分数据只在 SSL 内部 buffer 中，之后 fd 不一定再次触发 readable。TLS 为此维护 pending list：

- `tlsPendingAdd()` 把连接加入 `el->privdata[1]`。
- `tlsPendingRemove()` 从 pending list 移除。
- `tlsHasPendingData()` / `tlsProcessPendingData()` 暴露给 connection framework。

`beforeSleep()` 和 IO thread 的 `IOThreadBeforeSleep()` 都会调用：

```text
connTypeProcessPendingData(el)
dont_sleep = connTypeHasPendingData(el)
```

这保证 TLS 内部 pending 明文能继续驱动 `readQueryFromClient()`，并在仍有 pending data 时不进入睡眠。

## 6. client 生命周期

### 创建

入站连接：

```text
accept_handler
  -> connCreateAccepted*
  -> acceptCommonHandler
    -> createClient(conn)
    -> connAccept(conn, clientAcceptHandler)
```

出站 replication master 连接在同步完成后也会物化为 client：

```text
replicationCreateMasterClient(conn, dbid)
  -> createClient(conn)
  -> flags |= CLIENT_MASTER
```

还有一些内部或 fake client 会 `createClient(NULL)`，它们没有 conn，不进入网络生命周期。

### 正常活跃期

client 和 connection 的主要绑定关系：

- `client.conn` 指向 connection。
- `connection.private_data` 指向 client。
- read handler 通常是 `readQueryFromClient`。
- write handler 按需安装，通常是 `sendReplyToClient`。
- client 在 `server.clients` 和 `server.clients_index` 中可被管理命令、cron、timeout、free queue 找到。

### IO 线程迁移

连接类型需要支持 event loop unbind/rebind，因为 client 可能被迁移到 IO thread：

- `assignClientToIOThread(c)`:
  - `connUnbindEventLoop(c->conn)`
  - 清掉 client 的读写 enable flag。
  - 稍后 IO thread 调用 `connRebindEventLoop(c->conn, t->el)` 并重新安装 `readQueryFromClient`。

- `keepClientInMainThread(c)`:
  - 从 IO thread event loop unbind。
  - `connRebindEventLoop(c->conn, server.el)`。
  - 重新安装 read handler。

TCP 的 rebind 只要求当前无 event loop、无 read/write handler，然后替换 `conn->el`。

TLS 的 unbind/rebind 还必须处理 pending list：

- unbind 时删除旧 event loop 的 AE_READABLE/AE_WRITABLE，并从 pending list 移除。
- rebind 时如果 `SSL_pending()` 非 0，把连接加入新 event loop 的 pending list，再 `updateSSLEvent()`。

### 异步关闭

常见读写错误不会立即 free，而是：

```text
freeClientAsync(c)
  -> c->flags |= CLIENT_CLOSE_ASAP
  -> listAddNodeTail(server.clients_to_close, c)
```

随后 `beforeNextClient()` 或 `freeClientsInAsyncFreeQueue()` 调用 `freeClient(c)`。

### `freeClient()` / `unlinkClient()`

`freeClient()` 做 client 层资源释放和模块事件，再调用 `unlinkClient(c)` 关闭连接：

```text
unlinkClient(c)
  -> 从 server.clients / clients_index 移除
  -> 如果 child 正在运行，先 connShutdown(c->conn)
  -> connClose(c->conn)
  -> c->conn = NULL
  -> 从 pending write / unblocked 等列表移除
```

TCP close：

- 删除 AE_READABLE/AE_WRITABLE。
- `close(fd)`。
- 如果当前在 handler 内有 refs，则设置 `CONN_FLAG_CLOSE_SCHEDULED` 并延迟 free。
- 否则直接 `zfree(conn)`。

TLS close：

- 如果 state 是 CONNECTED，先 `SSL_shutdown()`。
- `SSL_free()`。
- 释放 `ssl_error`。
- 从 TLS pending list 移除。
- 复用 TCP close 关闭 fd 和释放内存。

## 7. 出站连接链路

### TCP non-blocking connect

调用方：

```text
connection *conn = connCreate(server.el, connectionTypeTcp())
connConnect(conn, host, port, source_addr, connect_handler)
```

TCP 实现：

```text
anetTcpNonBlockBestEffortBindConnect()
conn->fd = fd
conn->state = CONNECTING
conn->conn_handler = connect_handler
注册 AE_WRITABLE -> connSocketEventHandler
```

fd writable 后：

```text
anetGetError(fd)
state = CONNECTED 或 ERROR
callHandler(conn, conn_handler)
```

### TLS non-blocking connect

TLS 的 `connTLSConnect()` 先设置 SNI，然后复用 TCP connect：

```text
SSL_set_tlsext_host_name()
connectionTypeTcp()->connect(conn, addr, port, src_addr, connect_handler)
```

注意这里传进去的 `conn->type` 仍然是 TLS，所以 TCP connect 创建的 AE_WRITABLE 事件最终会回到 `tlsEventHandler()`。

`tlsHandleEvent(CONNECTING)`：

```text
检查 anetGetError(fd)
首次事件 SSL_set_fd(ssl, fd)
SSL_connect()
  WANT_READ/WANT_WRITE -> registerSSLEvent()，等待下一次事件
  成功 -> state = CONNECTED
  失败 -> state = ERROR
callHandler(conn, conn_handler)
```

因此 TLS outbound 的 connect handler 只会在 TCP connect 和 TLS handshake 都完成后被调用。

### blocking connect

TCP blocking connect：

```text
anetTcpNonBlockConnect()
aeWait(fd, AE_WRITABLE, timeout)
state = CONNECTED
```

TLS blocking connect：

```text
connectionTypeTcp()->blocking_connect()
SSL_set_fd()
临时设置 fd blocking 和 send/recv timeout
SSL_connect()
恢复 fd non-blocking 和 timeout
state = CONNECTED
```

## 8. replication / cluster 的连接类型选择

Replication 通过 `connTypeOfReplication()` 选择连接类型：

```text
server.tls_replication ? connectionTypeTls() : connectionTypeTcp()
```

主要路径：

- `connectWithMaster()`:
  - `server.repl_transfer_s = connCreate(server.el, connTypeOfReplication())`
  - `connConnect(..., syncWithMaster)`
  - connect handler 被调用时，TCP 已 connected，TLS 已完成 handshake。

- RDB channel replication:
  - `server.repl_rdb_transfer_s = connCreate(server.el, connTypeOfReplication())`
  - `connConnect(..., rdbChannelFullSyncWithMaster)`

- 同步完成后:
  - `replicationCreateMasterClient(conn, dbid)`
  - 该 conn 被绑定到 `server.master` client。

Cluster/MIGRATE 通过 `connTypeOfCluster()` 选择：

```text
server.tls_cluster ? connectionTypeTls() : connectionTypeTcp()
```

`migrateGetSocket()` 使用 blocking connection 并缓存：

```text
conn = connCreate(server.el, connTypeOfCluster())
connBlockingConnect(conn, host, port, timeout)
connEnableTcpNoDelay(conn)
cache in server.migrate_cached_sockets
```

Atomic slot migration (`cluster_asm.c`) 当前走 replication 类型，即 `connTypeOfReplication()`，并在 main channel/RDB channel 上分别 `connCreate()` 和 `connConnect()`。

## 9. TCP 和 TLS 的关键差异

| 维度 | TCP | TLS |
| --- | --- | --- |
| accepted connection | `connection` | `tls_connection`，首字段内嵌 `connection` |
| listen fd | TCP socket | TCP socket |
| accept 后状态 | `ACCEPTING` | `ACCEPTING` |
| `connAccept()` | 直接 `CONNECTED` 并同步回调 | 先 `SSL_accept()`，可能异步等 WANT_READ/WANT_WRITE |
| outbound connect | TCP connect 完成即回调 | TCP connect 后继续 `SSL_connect()`，TLS handshake 完成才回调 |
| read/write | `read/write/writev` | `SSL_read/SSL_write`，`writev` 可能合并 buffer |
| AE 事件映射 | 逻辑 read/write 基本等同 AE_READABLE/AE_WRITABLE | 逻辑 read/write 可能等待相反方向 AE 事件 |
| pending data | 无特殊处理 | `SSL_pending()` 进入 event loop pending list |
| close | 删除 AE 事件，close fd，free conn | `SSL_shutdown/free`，移除 pending，再复用 TCP close |
| peer username/cert | 无 | 可从 peer cert 提取 |

## 10. 新 connection type 接入检查点

新增类型至少要回答这些问题：

1. 注册
   - 是否需要新增 `CONN_TYPE_*` 字符串。
   - 是否需要在 `connTypeInitialize()` 中注册。
   - 是否需要 `configure()` 做全局上下文初始化。

2. listener
   - 是否需要独立 port/config/listener。
   - `listen(connListener *)` 是否能复用 `listenToPort()`。
   - `accept_handler` 是否能先拿到底层 fd，再创建 `connCreateAccepted*()`。

3. accepted 生命周期
   - `conn_create_accepted()` 必须设置 `fd`、`el`、`state = CONN_STATE_ACCEPTING`。
   - `accept()` 必须允许同步或异步完成。
   - 完成时必须设置 `state = CONNECTED` 并通过 `callHandler(conn, accept_handler)` 调用上层。
   - 失败时设置 `state = ERROR`，让 `acceptCommonHandler()` 能释放 client。

4. outbound 生命周期
   - `conn_create()` 应创建无 fd 的 `CONN_STATE_NONE` 连接。
   - `connect()` 需要保存 `conn_handler`，最终只在连接类型自己的握手全部完成后回调。
   - `blocking_connect()` 要保证返回 C_OK 时 state 是 `CONNECTED`。

5. IO 语义
   - 可重试错误必须保持 `CONN_STATE_CONNECTED`，让上层按 EAGAIN 处理。
   - 对端关闭设置 `CONN_STATE_CLOSED`。
   - 致命错误设置 `CONN_STATE_ERROR` 并提供 `get_last_error()`。
   - `set_read_handler(NULL)` / `set_write_handler(NULL)` 必须删除对应底层事件或逻辑订阅。

6. handler 安全
   - 调用上层 handler 必须用 `callHandler()`，或等价实现 refs 和 scheduled close 语义。
   - handler 内可能调用 `freeClient()` / `connClose()`。

7. event loop 迁移
   - 支持 `connUnbindEventLoop()` 和 `connRebindEventLoop()`。
   - 如果连接类型有内部 pending 数据，迁移时必须从旧 event loop 移除并在新 event loop 恢复。

8. pending data
   - 如果协议层可能缓存了“fd 不再 readable 但逻辑仍可读”的数据，需要实现 `has_pending_data()` 和 `process_pending_data()`。
   - 主线程和 IO 线程都会在 beforeSleep 调用这些 hook。

9. close/shutdown
   - `shutdown()` 用于 fork/child 等场景下尽快断开底层连接。
   - `close()` 必须删除事件、释放协议状态、关闭 fd、处理 handler 内延迟释放。

10. client 可观测信息
   - `addr()` / `is_local()` 会影响 protected mode、CLIENT LIST、日志。
   - 如有认证材料，可实现 `get_peer_username()` 或 `get_peer_cert()`。

## 11. 最小调用链备忘

入站 TCP：

```text
initListeners
  -> connListen(TCP)
  -> createSocketAcceptHandler(..., connSocketAcceptHandler)
connSocketAcceptHandler
  -> anetTcpAccept
  -> connCreateAcceptedSocket
  -> acceptCommonHandler
     -> createClient
     -> connAccept
        -> connSocketAccept
           -> clientAcceptHandler
```

入站 TLS：

```text
initListeners
  -> connTypeConfigure(TLS)
  -> connListen(TLS)
  -> createSocketAcceptHandler(..., tlsAcceptHandler)
tlsAcceptHandler
  -> anetTcpAccept
  -> connCreateAcceptedTLS
  -> acceptCommonHandler
     -> createClient
     -> connAccept
        -> connTLSAccept
           -> SSL_accept
              -> success: clientAcceptHandler
              -> WANT_*: tlsEventHandler later
```

正常读：

```text
AE_READABLE
  -> connection type ae_handler
  -> readQueryFromClient
  -> connRead
  -> processInputBuffer
```

正常写：

```text
addReply*
  -> prepareClientToWrite
  -> putClientInPendingWriteQueue
beforeSleep
  -> handleClientsWithPendingWrites
  -> writeToClient
  -> connWrite / connWritev
  -> if still pending: connSetWriteHandler(sendReplyToClient)
```

关闭：

```text
freeClientAsync
  -> clients_to_close
beforeSleep / beforeNextClient
  -> freeClient
  -> unlinkClient
  -> connShutdown if needed
  -> connClose
```
