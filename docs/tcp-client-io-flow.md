# Redis 普通 TCP client 建连、读、写完整链路

本文只以普通 TCP client 为例，说明从建立连接到读请求、执行命令、写回复、关闭连接的完整主线。这里不展开 TLS、replication、cluster、IO thread 的专用路径。

相关核心文件：

- `src/socket.c`: TCP connection type 的 fd、accept、read/write、AE 事件适配。
- `src/networking.c`: client 创建、输入缓冲、协议解析、回复缓冲、写回、关闭。
- `src/server.c`: listener 初始化、event loop beforeSleep。
- `src/ae.c`: 文件事件调度顺序。
- `src/server.h`: 关键常量和 `client` 结构。

## 1. 关键常量和缓冲

普通 TCP client 的几个默认尺度：

- `PROTO_IOBUF_LEN = 16KB`: 普通读路径中，本轮读入上限的初始值。它不是固定 read size；实际 `read()` 可能更少，也可能因为 SDS 预留空间更大而允许读更多。
- `PROTO_REPLY_CHUNK_BYTES = 16KB`: client 内置回复 buffer 初始大小，也是 reply list 新节点的最小大小。
- `NET_MAX_WRITES_PER_EVENT = 64KB`: 普通 client 单次 `writeToClient()` 循环中的公平性限制。
- `PROTO_INLINE_MAX_SIZE = 64KB`: inline 协议行、multibulk count string、bulk count string 的最大扫描保护。
- `PROTO_MBULK_BIG_ARG = 32KB`: 大 bulk 参数阈值，读和解析时会走减少拷贝的优化。

普通 client 主要字段：

- `conn`: TCP connection。
- `querybuf`: 输入缓冲，累计从 socket 读入但还没完全消费的数据。
- `qb_pos`: querybuf 当前解析位置。解析后通常会用 `sdsrange()` 裁掉已消费前缀并把 `qb_pos` 归零。
- `reqtype`: 当前请求类型，inline 或 RESP multibulk。
- `multibulklen`, `bulklen`: RESP 解析状态，支持半包继续解析。
- `pending_cmds`: 已解析出的命令队列。pipeline 或 lookahead 会让一个 querybuf 里多个命令先进入这里。
- `buf`, `bufpos`, `buf_usable_size`: client 自带回复 buffer，初始约 16KB。
- `reply`: 回复链表，放不进 `buf` 的回复会进入 `clientReplyBlock` 链表。
- `sentlen`: 当前正在写的 buffer/list node 已经发送了多少字节，用于 partial write 后续写。
- `flags`: 包含 `CLIENT_PENDING_WRITE`, `CLIENT_CLOSE_ASAP`, `CLIENT_CLOSE_AFTER_REPLY`, `CLIENT_BLOCKED` 等状态。

## 2. event loop 基本顺序

主循环是 `aeMain(server.el)`：

```text
aeMain
  -> aeProcessEvents(..., AE_CALL_BEFORE_SLEEP | AE_CALL_AFTER_SLEEP)
```

每轮进入 poll/epoll/kqueue 等等待前，会先跑 `beforeSleep()`。和普通 client IO 有关的部分：

```text
beforeSleep
  -> handleClientsWithPendingWrites()
  -> freeClientsInAsyncFreeQueue()
  -> ...
```

这意味着命令处理函数调用 `addReply*()` 后，Redis 通常不会立刻安装 writable 事件，而是先把 client 放进 `server.clients_pending_write`。在下一次进入事件等待前，`handleClientsWithPendingWrites()` 会先主动尝试写 socket；只有没写完才安装 writable handler。

AE 对同一个 fd 同时 readable/writable 的默认顺序是先 read 后 write。`AE_BARRIER` 或 connection 层 `CONN_FLAG_WRITE_BARRIER` 会反转顺序，用于 `appendfsync always` 等需要在回复前经过 `beforeSleep()` 的场景。

## 3. 建立 TCP 连接

### 3.1 listener 初始化

启动时 `initListeners()` 根据 `server.port` 创建 TCP listener：

```text
listener->bindaddr = server.bindaddr
listener->bindaddr_count = server.bindaddr_count
listener->port = server.port
listener->ct = connectionByType("tcp")
connListen(listener)
createSocketAcceptHandler(listener, connSocketAcceptHandler)
```

TCP 的 `connListen()` 最终是 `listenToPort()`：

- 按 bind address 创建 IPv4/IPv6 listen fd。
- 设置非阻塞。
- 设置 close-on-exec。
- 存入 `listener->fd[]`。

`createSocketAcceptHandler()` 给每个 listen fd 注册 `AE_READABLE`，handler 是 `connSocketAcceptHandler()`。

### 3.2 accept fd

listen fd 可读后：

```text
connSocketAcceptHandler
  -> anetTcpAccept()
  -> connCreateAcceptedSocket(el, cfd, NULL)
  -> acceptCommonHandler(conn, 0, cip)
```

`connCreateAcceptedSocket()` 创建一个 TCP connection：

- `type = &CT_Socket`
- `fd = cfd`
- `state = CONN_STATE_ACCEPTING`
- `el = server.el`
- `iovcnt = IOV_MAX`

`connSocketAcceptHandler()` 每次调用最多 accept `server.max_new_conns_per_cycle` 个连接，避免单轮事件循环被新连接耗尽。

### 3.3 admission 和 client 创建

`acceptCommonHandler()` 做入站连接的公共处理：

```text
检查 conn state 是否 ACCEPTING
检查 maxclients
createClient(conn)
connAccept(conn, clientAcceptHandler)
```

maxclients 检查发生在 client 创建前。超过上限时，TCP 会 best effort 写一条 `-ERR max number of clients reached`，然后 `connClose()`。

`createClient(conn)` 负责把 connection 变成 Redis client：

```text
connEnableTcpNoDelay(conn)
connKeepAlive(conn, server.tcpkeepalive)
connSetReadHandler(conn, readQueryFromClient)
connSetPrivateData(conn, c)
初始化 querybuf/reply/multi/watch/pubsub/统计字段
linkClient(c)
```

对 TCP 来说，`connSetReadHandler()` 直接给 client fd 注册 `AE_READABLE`，回调为 `connSocketEventHandler()`，逻辑 read handler 为 `readQueryFromClient()`。

`connAccept()` 对 TCP 是同步完成：

```text
connSocketAccept
  -> state = CONN_STATE_CONNECTED
  -> callHandler(conn, clientAcceptHandler)
```

`clientAcceptHandler()` 完成 Redis 层接入：

- protected mode 检查。
- `server.stat_numconnections++`。
- 触发 module client connected 事件。

此后，fd readable 时就会进入正常请求读取。

## 4. 读数据主线

### 4.1 readable 事件到 `readQueryFromClient`

普通 TCP fd 可读时：

```text
ae
  -> connSocketEventHandler(el, fd, conn, mask)
  -> callHandler(conn, conn->read_handler)
  -> readQueryFromClient(conn)
```

TCP connection 的 read handler 包装了引用计数，允许 handler 内部关闭 client/connection 而不破坏当前调用栈。

### 4.2 选择本次读长度

`readQueryFromClient()` 默认：

```text
readlen = PROTO_IOBUF_LEN   // 16KB
```

但如果当前正在解析一个 RESP 大 bulk 参数：

```text
reqtype == MULTIBULK
multibulklen != 0
bulklen != -1
bulklen >= PROTO_MBULK_BIG_ARG
```

则 `readlen` 会调整为这个 bulk 参数剩余字节数：

```text
remaining = (bulklen + 2) - (sdslen(querybuf) - qb_pos)
readlen = remaining
big_arg = 1
```

设计意图是：尽量让 querybuf 只包含这个大 bulk 参数，从而后面可以直接把整段 SDS 挂到 argv，减少一次大内存拷贝。

如果不是大 bulk 且 `querybuf == NULL`，普通 client 会尝试使用线程局部的 reusable query buffer：

- 没有人使用时，把 `thread_reusable_qb` 临时借给当前 client。
- 如果嵌套事件处理中 reusable buffer 已被占用，则创建 client 私有 querybuf。

普通 client 扩容 querybuf 时：

- 大 bulk 或当前 allocation 小于 16KB: 用 `sdsMakeRoomForNonGreedy()`，避免过度扩容。
- 其他情况: 用 `sdsMakeRoomFor()`，并把 `readlen` 调整为 `sdsavail(querybuf)`，尽量一次读更多，减少系统调用。

### 4.3 `connRead()` 结果处理

实际读取：

```text
nread = connRead(c->conn, c->querybuf + qblen, readlen)
```

TCP 的 `connRead()` 是 `read(2)` 包装：

- `nread > 0`: `sdsIncrLen()` 增加 querybuf 长度，更新输入统计和 `lastinteraction`。
- `nread == 0`: 对端关闭，设置 `CLIENT_READ_CONN_CLOSED`，`freeClientAsync(c)`。
- `nread == -1` 且 connection 仍是 `CONNECTED`: 通常是 EAGAIN/EINTR 类可重试情况，本轮不处理更多数据。
- `nread == -1` 且 connection 不再 connected: 设置 `CLIENT_READ_CONN_DISCONNECTED`，异步关闭 client。

读完后会检查 querybuf 限制：

```text
c->mstate.argv_len_sums + sdslen(c->querybuf) > server.client_max_querybuf_len
```

未认证 client 还有更严格保护：

```text
> 1MB && authRequired(c)
```

超限会记录 `CLIENT_READ_REACHED_MAX_QUERYBUF` 并异步关闭。

### 4.4 一次没读完时如何保留状态

Redis 不要求一次 read 拿到完整命令。半包靠这些字段保留：

- `querybuf`: 保留已读但未完整解析的数据。
- `qb_pos`: 保留解析到的位置。
- `reqtype`: 保留当前协议类型。
- `multibulklen`: 还剩多少 bulk 参数没读。
- `bulklen`: 当前 bulk 参数长度，`-1` 表示还没读到 `$len`。
- `pending_cmds` 尾部可能保存一个 `PENDING_CMD_FLAG_INCOMPLETE` 的半成品命令。

`processInputBuffer()` 如果发现数据不足，会返回到事件循环；下次 fd readable 后 `readQueryFromClient()` 继续追加到同一个 querybuf，再从这些状态继续解析。

## 5. 协议解析和命令执行

### 5.1 `processInputBuffer()`

`readQueryFromClient()` 成功读入数据后调用：

```text
processInputBuffer(c)
```

循环条件是：

```text
querybuf 还有未解析数据
或 pending_cmds 里还有 ready command
```

循环会在这些情况下停下：

- client blocked 或刚 unblocked。
- 已经有 `CLIENT_PENDING_COMMAND`。
- 设置了 `CLIENT_CLOSE_AFTER_REPLY` 或 `CLIENT_CLOSE_ASAP`。
- 数据不够组成完整命令。
- protocol error 或读错误。

### 5.2 lookahead 和 pending command

普通已认证 client 会按 `server.lookahead` 预解析多个 pipeline 命令；未认证连接固定 lookahead 为 1。

原因是 AUTH 会改变后续命令处理规则，未认证状态下过度解析后续命令可能产生错误行为。

解析出的命令进入 `c->pending_cmds`。每个 `pendingCommand` 保存：

- `argc/argv`
- argv 分配长度和长度总和
- 网络输入字节统计
- 预查到的命令指针、slot 等预处理信息
- read error
- 是否 incomplete

随后 `processInputBuffer()` 会把队首 ready command 填回传统 client 字段：

```text
c->argc = curcmd->argc
c->argv = curcmd->argv
c->cmd / lookedcmd 等
c->current_pending_cmd = curcmd
```

然后执行：

```text
processCommandAndResetClient(c)
  -> server.current_client = c
  -> processCommand(c)
  -> commandProcessed(c)
```

`commandProcessed()` 会调用 `prepareForNextCommand()`，释放/推进当前 pending command，重置 `argc/argv/reqtype/multibulklen/bulklen` 等状态，让 client 可以继续处理下一个命令。

### 5.3 inline 协议

inline 解析入口是 `processInlineBuffer()`：

- 查找 `\n`。
- 找不到完整行时，如果未处理部分超过 `PROTO_INLINE_MAX_SIZE`，设置协议错误；否则等待更多数据。
- 支持 `\r\n`，用 `sdssplitargs()` 拆参数。
- 创建 argv 对象。
- `qb_pos` 前进到下一条请求。

### 5.4 RESP multibulk 协议

RESP 解析入口是 `processMultibulkBuffer()`。

当 `multibulklen == 0` 时，先解析数组长度：

```text
*<count>\r\n
```

细节：

- 找不到完整 `\r\n` 就等待更多数据。
- count string 超过 `PROTO_INLINE_MAX_SIZE` 视为协议错误。
- 未认证连接如果 count 大于 10，会拒绝。
- `ll <= 0` 表示空命令，直接 ready。
- 初始化 argv 数组，初始大小最多取 `min(multibulklen, 1024)`，后续不够再扩容。

之后逐个解析 bulk：

```text
$<bulklen>\r\n
<payload>\r\n
```

细节：

- 找不到完整 bulk length 行就等待更多数据。
- 非 `$` 开头是协议错误。
- bulk length 小于 0、格式错误、或超过 `server.proto_max_bulk_len` 是协议错误。
- 未认证连接如果单个 bulk 超过 16KB，会拒绝。
- 当前 payload 不足 `bulklen + 2` 时等待更多数据，并把 `bulklen` 保留下来。

### 5.5 大 bulk 减拷贝优化

当普通 client 的 bulk 长度大于等于 32KB 时，有两层优化：

1. 解析到 `$len` 后，如果 querybuf 中未解析数据不超过当前 bulk 的长度，就先把已解析前缀裁掉，让 bulk 尽量从 querybuf 起点开始。

2. 如果 querybuf 最终“刚好只包含这个 bulk + CRLF”：

```text
qb_pos == 0
bulklen >= PROTO_MBULK_BIG_ARG
querybuf_len == bulklen + 2
```

则不再 `createStringObject(... copy ...)`，而是直接：

```text
createObject(OBJ_STRING, c->querybuf)
sdsIncrLen(c->querybuf, -2)  // 去掉 CRLF
c->querybuf = new empty sds
```

这就是读侧按 `remaining` 控制 readlen 的原因：它提升“大参数刚好独占 querybuf”的概率。

### 5.6 querybuf 裁剪

`processInputBuffer()` 结束后，普通 client 如果 `qb_pos != 0`：

```text
sdsrange(c->querybuf, c->qb_pos, -1)
c->qb_pos = 0
```

所以已解析和已执行的前缀会被裁掉，半包尾部会留在 querybuf 里等待下次 readable。

同时更新 client memory usage。server cron 还会根据 querybuf peak 对 querybuf 做收缩，避免大请求后长期占用高水位内存。

## 6. 回复是如何入队的

命令执行过程中会调用 `addReply*()`。所有高层 reply API 都先走：

```text
_prepareClientToWrite(c)
```

它会过滤不应该收回复的 client，比如：

- `CLIENT_CLOSE_ASAP`
- `CLIENT_REPLY_OFF`
- `CLIENT_REPLY_SKIP`
- fake client

普通 client 如果当前没有 pending reply，会调用：

```text
putClientInPendingWriteQueue(c)
```

这个函数只设置：

```text
c->flags |= CLIENT_PENDING_WRITE
listLinkNodeHead(server.clients_pending_write, &c->clients_pending_write_node)
```

它不会马上安装 writable 事件。设计意图是：当前 readable 文件事件处理完、事件循环下一次进入 poll/epoll/kqueue 等待之前，`beforeSleep()` 会先主动尝试写一次 socket。很多小回复可以在这里直接写完，不需要额外注册 writable 事件，减少一次事件系统开销。

### 6.1 client 内置 16KB reply buffer

`createClient()` 时分配：

```text
c->buf = zmalloc_usable(PROTO_REPLY_CHUNK_BYTES, &c->buf_usable_size)
```

`_addReplyToBufferOrList()` 先尝试写入 `c->buf`：

```text
_addReplyPayloadToBuffer(c, payload, len, PLAIN_REPLY)
```

条件和行为：

- 如果 `c->reply` 链表已经有节点，则不再往静态 buffer 追加，保持发送顺序简单。
- 如果静态 buffer 空间足够，直接 copy 到 `c->buf + c->bufpos`。
- 如果只能放下一部分，就放一部分，剩余部分进入 reply list。
- 更新 `buf_peak`，供 cron 调整 buffer 大小。

### 6.2 reply list

放不进静态 buffer 的部分进入 `c->reply`，节点类型是 `clientReplyBlock`：

- 每个新节点至少约 16KB。
- 如果 payload 更大，新节点按所需大小分配。
- `c->reply_bytes` 统计 reply list 占用，用于 output buffer limit。
- 追加时会尽量合并到 tail node，减少链表节点和 writev iovec 数量。
- 如果 output buffer limit 超过限制，`closeClientOnOutputBufferLimitReached(c, 1)` 会异步关闭 client。

有些响应长度一开始不知道，比如数组长度，会用 `addReplyDeferredLen()` 先插入 NULL 占位节点，等长度确定后 `setDeferredAggregateLen()` 回填。回填时也会尝试塞进前后节点，减少额外写。

### 6.3 bulk string copy avoidance

`addReplyBulk()` 对普通字符串对象可能走 copy avoidance：

- 不把大 bulk 内容拷贝到回复 buffer。
- 只在 buffer/list 中保存 `bulkStrRef`，包含对象指针、`$len\r\n` 前缀和 `\r\n`。
- 写出时展开为 prefix + object sds + crlf。
- 对象引用计数在写完后释放。

这让大字符串回复少一次内存拷贝，但也让 buffer 进入 encoded 模式。encoded buffer 不能随便 resize，因为 partial write 时要保存 `payloadHeader *last_header`。

## 7. 写数据主线

### 7.1 pending write 优先于 writable event

`beforeSleep()` 中：

```text
handleClientsWithPendingWrites()
```

遍历 `server.clients_pending_write`：

1. 清掉 `CLIENT_PENDING_WRITE`。
2. 从 pending list unlink。
3. 如果 client 已经 close/protected，跳过。
4. 调用 `writeToClient(c, 0)` 主动写 socket。
5. 如果还有 pending reply，才 `installClientWriteHandler(c)`。

所以普通小回复路径通常是：

```text
readQueryFromClient
  -> processCommand
    -> addReply*
      -> CLIENT_PENDING_WRITE
beforeSleep
  -> writeToClient
  -> 写完，不安装 writable handler
```

只有 socket 写不完时才走：

```text
installClientWriteHandler
  -> connSetWriteHandlerWithBarrier(c->conn, sendReplyToClient, ae_barrier)
```

之后 fd writable：

```text
connSocketEventHandler
  -> sendReplyToClient
  -> writeToClient(c, 1)
```

`handler_installed=1` 表示如果这次写完了，要删除 writable handler。

### 7.2 `writeToClient()` 的循环

普通 client 走 `_clientHasPendingRepliesNonSlave()`：

```text
while (_clientHasPendingRepliesNonSlave(c)) {
    ret = _writeToClientNonSlave(c, &nwritten)
    if (ret == C_ERR) break
    totwritten += nwritten
    if (totwritten > NET_MAX_WRITES_PER_EVENT &&
        memory 未超过 maxmemory &&
        普通 client)
        break
}
```

64KB 限制的设计意图：

- 避免一个大回复在单线程 Redis 中长期占用事件循环。
- 让其他 client 有机会被处理。
- 如果已经超过 maxmemory，则不受这个公平性限制，尽量多写以释放 output buffer 内存。

注意代码判断是 `totwritten > NET_MAX_WRITES_PER_EVENT`，所以不是精确最多 64KB，而是写完某一次 `connWrite/connWritev` 后如果累计超过 64KB，再退出循环。

### 7.3 `_writeToClientNonSlave()`

普通 client 写出顺序：

1. 如果 `c->reply` 非空，用 `_writevToClient()`。
2. 否则如果 `c->bufpos > 0`：
   - encoded buffer 用 `_writevToClient()`。
   - plain buffer 用 `connWrite(c->buf + sentlen, bufpos - sentlen)`。

为什么 reply list 优先用 writev：

- 静态 buffer 和多个 reply list node 可能都存有待发送数据。
- writev 可以把多个分散 buffer 一次 syscall 送给内核。
- `iovmax = min(IOV_MAX, c->conn->iovcnt)`，TCP connection 默认 `iovcnt = IOV_MAX`。

### 7.4 `_writevToClient()` 聚合规则

`_writevToClient()` 构建 `struct iovec[]`：

- 先加入 `c->buf` 中未发送部分。
- 再依次加入 `c->reply` 节点。
- 遇到 encoded buffer 时把 `payloadHeader` 展开成真实 iovec。
- 达到任一限制就停止：
  - iovec 数量达到 `iovmax`
  - iovec 总字节数达到 `NET_MAX_WRITES_PER_EVENT`

然后：

```text
nwritten = connWritev(c->conn, iov, iovcnt)
```

TCP 下就是 `writev(2)`。

### 7.5 partial write 状态推进

socket 写可能短写。Redis 用这些字段记录进度：

- plain `c->buf`: `c->sentlen` 记录当前 buffer 已写多少。
- reply list: `c->sentlen` 记录当前 list head 已写多少。
- encoded buffer: `c->last_header` 指向当前 payload header，`sentlen` 记录该 payload 内部偏移。

写成功后：

- 如果 `c->buf` 写完，`bufpos = 0`, `sentlen = 0`。
- 如果 reply list 某个节点写完，释放该节点并减少 `reply_bytes`。
- 如果 encoded `bulkStrRef` 写完，释放对象引用。
- 如果只写了一部分，保留 `sentlen` / `last_header`，下次 writable 从同一位置继续。

### 7.6 写错误和可重试

`connWrite()` 或 `connWritev()` 返回 `-1` 时：

- 如果 connection 仍是 `CONN_STATE_CONNECTED`，一般视作可重试，保留 pending reply，等待下次 writable。
- 如果 connection 已不是 connected，记录日志并 `freeClientAsync(c)`。

这依赖 TCP connection 的实现：`EAGAIN` 不会把 state 改成 error；非 EAGAIN/EINTR 的错误会把 connected connection 标为 `CONN_STATE_ERROR`。

### 7.7 写完后的动作

如果 `clientHasPendingReplies(c)` 为 false：

- `sentlen = 0`
- 如果当前是 writable handler 调用，`connSetWriteHandler(c->conn, NULL)` 删除 writable 事件。
- 如果设置了 `CLIENT_CLOSE_AFTER_REPLY`，`freeClientAsync(c)`。
- 更新 client memory usage。

如果还有 pending reply：

- `handleClientsWithPendingWrites()` 会安装 writable handler。
- writable handler 后续继续调用 `sendReplyToClient()`。

## 8. 关闭连接

### 8.1 异步关闭

读错误、协议错误、output buffer 超限、写致命错误等通常走：

```text
freeClientAsync(c)
  -> c->flags |= CLIENT_CLOSE_ASAP
  -> listAddNodeTail(server.clients_to_close, c)
```

这样避免在复杂调用栈中立即释放 client。

### 8.2 真正释放

释放发生在：

- `beforeNextClient(c)`: 当前 client 一轮处理结束时检查。
- `freeClientsInAsyncFreeQueue()`: `beforeSleep()` 中统一处理。

最终：

```text
freeClient(c)
  -> 释放 querybuf/reply/pubsub/watch/multi 等 client 资源
  -> unlinkClient(c)
     -> 从 server.clients / clients_index 移除
     -> connClose(c->conn)
     -> c->conn = NULL
```

TCP `connClose()`：

- 删除 fd 上的 `AE_READABLE | AE_WRITABLE`。
- `close(fd)`。
- 如果当前仍在 connection handler 内，通过 `CONN_FLAG_CLOSE_SCHEDULED` 延迟释放 connection。
- 否则直接 `zfree(conn)`。

## 9. 端到端调用链

建连：

```text
initListeners
  -> connListen(TCP)
  -> createSocketAcceptHandler(..., connSocketAcceptHandler)
connSocketAcceptHandler
  -> anetTcpAccept
  -> connCreateAcceptedSocket
  -> acceptCommonHandler
     -> createClient
        -> connSetReadHandler(readQueryFromClient)
        -> connSetPrivateData(client)
        -> linkClient
     -> connAccept
        -> clientAcceptHandler
```

读请求并执行：

```text
fd readable
  -> connSocketEventHandler
  -> readQueryFromClient
     -> 选择 readlen
     -> connRead
     -> 追加 querybuf
     -> processInputBuffer
        -> processInlineBuffer / processMultibulkBuffer
        -> addPendingCommand
        -> processCommandAndResetClient
           -> processCommand
           -> commandProcessed
        -> trim querybuf
```

写回复：

```text
command proc
  -> addReply*
     -> _prepareClientToWrite
        -> putClientInPendingWriteQueue
     -> _addReplyToBufferOrList
        -> c->buf 或 c->reply
beforeSleep
  -> handleClientsWithPendingWrites
     -> writeToClient(c, 0)
        -> _writeToClientNonSlave
           -> connWrite 或 connWritev
        -> 如果仍有 pending reply，installClientWriteHandler
fd writable
  -> sendReplyToClient
  -> writeToClient(c, 1)
```

关闭：

```text
read/write/protocol/output-buffer error
  -> freeClientAsync
  -> beforeNextClient 或 beforeSleep
  -> freeClient
  -> unlinkClient
  -> connClose
```

## 10. 设计点总结

- TCP connection type 很薄，真正的 client 读写策略主要在 `networking.c`。
- accept 后立刻创建 client 并安装 readable handler；TCP accept 是同步完成的。
- 默认一次读 16KB，但 querybuf 可能因为可用空间更大而一次读更多；大 bulk 会按剩余参数长度读，服务于减拷贝优化。
- 读半包不特殊阻塞，靠 querybuf、`qb_pos`、`multibulklen`、`bulklen` 和 incomplete pending command 保存状态。
- `processInputBuffer()` 可以在一次 readable 中解析和执行多个 pipeline 命令，但会受 blocked、close、lookahead、未认证状态等限制。
- querybuf 已消费前缀会被裁掉；大 bulk 场景会提前裁前缀，以便整块复用 SDS。
- reply 先进入 client 自带 buffer，放不下再进入 reply list。
- reply list 节点至少 16KB，尽量向 tail 合并；输出缓冲超限会异步关闭。
- 写回复不是在 `addReply*()` 时立刻写，而是先进入 pending write 队列，`beforeSleep()` 主动写一次，失败或没写完才安装 writable handler。
- `writeToClient()` 对普通 client 有循环，尽量一次写完 pending reply，但超过约 64KB 后让出事件循环，保证公平性。
- 写侧支持 partial write，靠 `sentlen` 和 encoded buffer 的 `last_header` 继续发送。
- EAGAIN 类错误保持 connection connected，等待后续事件；真正错误把 client 异步关闭。
- `CLIENT_CLOSE_AFTER_REPLY` 允许先发完错误或最后回复，再关闭连接。
