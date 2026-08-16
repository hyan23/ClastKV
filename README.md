# ClastKV

ClastKV 是一个使用 Go 编写、以 SQLite 为持久化层的本地 KV 数据库。每次创建、修改或删除都会追加版本日志；一批操作共享同一个事务 ID，并由 SQLite 原子提交。

## 当前语义

- Key 和 Value 都是字符串。
- 创建 Key 会生成数据库内不复用的 Key ID，并写入 `version = 0` 的修改节点。
- 修改和删除通过 Key ID 定位生命周期，并要求提供预期版本。
- 一个事务可以按顺序多次操作同一个 Key。
- 删除是该 Key ID 的终点；删除后可使用新 Key ID 重建同名 Key。
- 剪裁只保留活跃 Key 的最新修改节点，已删除 Key 的状态和历史会全部移除。
- 数据库启用 SQLite WAL、`synchronous=FULL`、外键约束和 5 秒锁等待。

## 使用

```go
package main

import (
	"context"
	"log"

	clastkv "github.com/hyan23/ClastKV"
)

func main() {
	db, err := clastkv.Open("data.db")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	created, err := db.Write(ctx, clastkv.Operation{
		Type:  clastkv.OperationCreate,
		Name:  "greeting",
		Value: "hello",
	})
	if err != nil {
		log.Fatal(err)
	}

	key := created.Entries[0]
	_, err = db.Write(ctx, clastkv.Operation{
		Type:            clastkv.OperationSet,
		KeyID:           key.KeyID,
		ExpectedVersion: key.Version,
		Value:           "hello, world",
	})
	if err != nil {
		log.Fatal(err)
	}

	current, err := db.Get(ctx, "greeting")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("key=%d version=%d transaction=%d value=%q",
		current.KeyID, current.Version, current.TransactionID, current.Value)
}
```

批量写入只需向 `Write` 传入多个有序的 `Operation`。其中任意一步失败时，整批操作都会回滚。

## 开发

```sh
go test ./...
```
