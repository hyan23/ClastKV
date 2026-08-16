# ClastKV

ClastKV 是一个使用 Go 编写、以 SQLite 为持久化层的日志型 KV 数据库。当前实现本地写入和客户端到服务端的 push 同步；仓库提供幂等的内存 Mock 服务端。

数据库只有两张持久化业务表：

- `metadata`：保存 schema 版本、客户端 ID 和全局 ID 计数器。
- `log`：保存修改、删除、conflict、prepare push、pushed 和 pulled 等全部事实。

Key 当前状态、事务边界、push 状态及事务依赖都从 `log` 推导，没有单独的状态表。索引由 SQLite 自动维护，不承载业务事实。

## 数据模型

- Key 和 Value 都是字符串。
- 创建数据库时必须指定不可变的 `client_id`。
- Key、节点、事务和 push ID 都由数据库生成，形式为 `{client_id, sequence}`。
- 创建 Key 会写入 `version = 0` 的修改节点。
- 修改和删除需要 Key ID 及预期版本；任一步失败会回滚整个事务。
- 一个事务可以按顺序多次操作同一个 Key。
- 节点显式记录父节点。发生冲突后，可以从最后一个可见的已接受节点创建新分支。
- 删除后可以使用新的 Key ID 重建同名 Key。

## Push

Push 使用持久化的两阶段流程：

1. 在短事务中追加 `prepare_push`，固定本次要发送的完整事务。
2. 释放 SQLite 事务后调用服务端；此时本地仍然可以读写。
3. 收到每条事务的 `accept` 或 `conflict` 后，在短事务中追加冲突节点和 `pushed`。

未完成的 prepare 会在下次 `Push` 时以同一 Push ID 和相同内容重试。服务端接受的事务不产生额外节点；冲突事务涉及的所有 Key 都会追加 conflict 节点。prepare 之后依赖冲突节点的本地事务会以事务为单位递归级联冲突，并且不会在下次发送。

Conflict 节点记录被否决的起止节点和版本。它是被否决分支的终点，但 Key 可以从最后一个已接受节点建立新分支。如果整条链被否决，Key 将不可见。

## Pull 与 Merge

`Pull` 只在后台下载服务端已经接受的事务，不写本地日志，也不会改变 `Get` 的结果。下载结果通过 `PullBatch` 交给 `Merge`：

```go
batch, err := db.Pull(ctx, server)
if err != nil {
	log.Fatal(err)
}
result, err := db.Merge(ctx, batch)
if err != nil {
	log.Fatal(err)
}
```

Merge 严格按照服务端事务顺序执行：

- 本地不存在同名 Key（包括同名 Key 整条链 conflict）时直接合入。
- 本地存在同名 Key，但当前逻辑叶子尚未被服务端确认时，停止在该事务等待 Push。
- 逻辑叶子已确认但 Key ID 不同时，远端事务属于旧生命周期，整体忽略。
- Key ID 相同时，根据事务前后的完整版本范围整体 Merge 或整体忽略。
- 同一远端事务不能出现部分节点存在、部分节点缺失，也不能让不同 Key 得到不同决定；这种情况返回 `ErrMergeInconsistent`。

远端事务的所有节点和一条 `pulled` 游标日志在同一个 SQLite 事务中提交。合入节点标记为 `origin=remote`，不会再次 Push。`PushAndMerge` 可以将 Push 裁决、`pushed`、远端节点和 `pulled` 一次提交。

## 使用

```go
package main

import (
	"context"
	"log"

	clastkv "github.com/hyan23/ClastKV"
)

func main() {
	db, err := clastkv.Open("data.db", "client-tokyo-1")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	created, err := db.Create(ctx, "greeting", "hello")
	if err != nil {
		log.Fatal(err)
	}

	updated, err := db.Set(ctx, created.KeyID, created.Version, "hello, world")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("key=%s node=%s version=%d value=%q",
		updated.KeyID, updated.NodeID, updated.Version, updated.Value)

	server := clastkv.NewMockServer()
	result, err := db.Push(ctx, server)
	if err != nil {
		// 再次调用 Push 会复用尚未完成的 prepare。
		log.Fatal(err)
	}
	log.Printf("push=%s results=%v", result.PushID, result.Results)
}
```

Mock 服务端默认接受所有事务。在首次处理某个 push 前，可以指定事务发生冲突：

```go
server.SetDecision(transactionID, clastkv.DecisionConflict)
```

## 剪裁

`Compact` 保留：

- 所有尚未 push 或正在 prepare 的节点；
- conflict 叶子及其到最近已接受节点的完整分支；
- 当前可见节点；
- 未完成的 prepare 标记和最新 pushed 标记。
- 最新 pulled 游标标记。

其余旧日志会通过 SQLite `DELETE` 删除，释放的页面可由 SQLite 复用。

## 验证

```sh
go test ./...
go test -race ./...
go vet ./...
```
