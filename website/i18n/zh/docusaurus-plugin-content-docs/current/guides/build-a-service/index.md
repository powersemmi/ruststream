---
title: 逐步构建一个服务
description: "十一章内容逐步扩展同一个 RustStream 服务（一家小商店），从第一个订阅者一直到联网的 Broker；第十二章为设备构建一个运行在 embassy 运行时上的小服务。"
---

# 逐步构建一个服务

十一章内容逐步扩展同一个 RustStream 服务（一家小商店），从第一个订阅者一直到联网的 Broker。
第十二章为设备构建一个运行在 embassy 运行时上的小服务，并在主机上测试它。

商店接收订单、收款、发货，并通知顾客。
每一步是一个订阅者，各步之间通过主题通信。
商店运行在内存 Broker 上，所以每一章都不需要安装任何东西。
每一章引入它需要的组件，并链接到[组件](../../components/index.md)中对应的页面。
每个代码块有两个标签页：“宏”使用属性和 derive，“手写”是手工写出的同一段代码。

```mermaid
flowchart TD
  http([HTTP 店面]) -->|outbox| placed[orders.placed]
  placed --> audit[audit]
  placed --> accept[accept]
  accept -->|回复| requested[payments.requested]
  accept -->|槽位| notices[notices]
  requested --> charge[charge]
  charge -->|回复| settled[payments.settled]
  charge -.->|五次尝试之后| dead[payments.dead]
  settled --> pack[pack]
  pack -->|回复| packed[shipping.packed]
  packed --> dispatch[dispatch]
  dispatch -->|槽位| notices
  notices --> send[send]
```

完成后的商店位于仓库的 [`examples/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/guide)，手写版本位于 [`examples/manual/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/manual/guide)。
CI 在每次改动时构建这两者，并运行它们的测试。
商店的每个部分是一个模块：`orders.rs`、`payments.rs`、`shipping.rs` 和 `notifications.rs`。
`state.rs` 存放订阅者共享的内容，`observability.rs` 是商店自己的一个中间件，`service.rs` 组装应用。
`main.rs` 是命令行入口，`http.rs` 让同一个商店运行在 HTTP 服务器旁边。

## 依赖

两种写法的代码都需要下面这些依赖。
消息上的 `JsonSchema` derive 需要 `schemars`。

```toml title="Cargo.toml"
[dependencies]
ruststream = { version = "0.8", features = ["macros", "memory", "json", "cbor", "asyncapi"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt", "sync", "time"] }
tracing = "0.1"
```
