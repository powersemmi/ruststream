---
title: 运行时
description: "服务只写一次，可以在 tokio、compio 或 embassy 上运行：处理器相同，由应用选择运行器。"
---

# 运行时

服务只写一次，处理器和挂载链都相同。它在[三种运行器](../components/runtimes/index.md)之一上运行：tokio 上的多线程运行器、每个核心一个运行时的 compio 运行器，或用于设备的 embassy 上的单任务运行器。
门面 crate 为每种运行器提供一个 feature：`tokio`、`compio` 和 `embassy`。它们可以叠加，`tokio` 可以与另外两个中的任何一个同时启用。

## 由应用选择运行器

`#[ruststream::app]` 构建 `RustStream`，即 tokio 运行器的应用。
`#[ruststream::app(runtime = compio, cores = n)]` 构建 compio 运行器的 `RustStream`，它在 `n` 个核心上运行；不写 `cores` 时使用全部可用核心。
`#[ruststream::app(runtime = embassy)]` 构建 `EmbeddedApp`，即 embassy 运行器的应用，也就是一个 embassy 任务。
其他任何运行时名称都是编译错误。
处理器本身不带运行时：`#[subscriber]` 在各个运行器下展开成相同的代码，运行器在挂载处自己声明对处理器的要求。

## 各运行器对处理器的要求

tokio 运行器在每个 `.await` 处可能把处理器移到另一个线程，所以处理器函数体的 future 必须是 `Send`。
在 `.await` 之间持有 `Rc` 的函数体会在挂载它的 `include` 处报错，错误信息会指出这个处理器。
compio 运行器会把一条投递交给另一个核心上的通道，所以要求相同：处理器状态和函数体的 future 都必须是 `Send`，在 `.await` 之间持有 `Rc` 的函数体会在 `include` 处报错。
broker 的连接留在核心 0 上，所有订阅都在那里接收。
embassy 运行器在同一个任务里轮询所有处理器，对 future 没有要求，所以同一个函数体可以在那里挂载。
确认之后运行的后续任务（`and_after` 和上下文钩子）遵循同样的规则：启用 `tokio` 或 `compio` 时它的 future 必须是 `Send`，只启用 embassy 时则没有这个要求，因此设备上的后续任务可以通过本地总线发布。

## 各运行器共用一套 trait

一个 broker 只实现一个 `Publisher`、一个 `Settle` 和一组能力 trait，所有运行器都使用它们。
这些 trait 的 future 和父 trait 在启用 `tokio` 或 `compio` 时要求 `Send`（以及 `Sync`），只启用 `embassy` 时没有这些要求，所以设备上的 broker 与服务器上的 broker 实现的是同样的 trait。
broker 的选项步骤以 `PublishSink<Options = ..>` 为界，在任一运行器上都生效。
在 `tokio` 或 `compio` 之外同时启用 `embassy` 的构建采用更严格的约束：持有 `Rc` 的 broker 类型在这样的构建中无法编译，系列自带的本地内存总线则用线程安全的指针共享状态。

## 各运行器提供的能力

tokio 运行器面向服务器，compio 运行器面向需要 `io_uring` 和每核一个运行时的 Linux 服务，embassy 运行器面向设备，[选择运行时](../components/runtimes/index.md)页面对三者作了比较。
某个运行器没有提供的条目，在它上面使用就是编译错误。

当延迟重试发现 embassy 的存储已满时，副本无处等待。
这与其他发布失败一样，有它自己的错误“没有空闲记录”：处理函数的 `.error` 续体会收到通知；没有它时，失败会写入日志，副本丢失。
无论哪种情况，这条投递都已确认，所以处理函数不会因为存储已满而再次运行。

## 没有堆的 embassy 运行器

embassy 运行器有两种构建形态，一次构建只含其中一种。
启用 `alloc` feature 时，它把头部、载荷、后续任务和失败信息放在堆上。
不启用时，同一个运行器把它们放在固定大小的存储里，启动时和处理每条消息时都不分配内存，所以没有堆的设备也能运行这个框架。
`tokio`、`json`、`cbor` 和 `msgpack` 会打开 `alloc`，依赖图中任何请求它的 crate 也会：feature 只会叠加，打开了 `alloc` 的依赖图整体都是带堆的形态。

两种形态下服务的写法相同：`#[subscriber]`、`#[ruststream::app(runtime = embassy)]`、`.then`、`.error`、`Out` 槽位和类型化头部。
不同的是那些大小原本由堆决定的部分，[无堆构建](../components/runtimes/embassy/without-a-heap.md)页面逐一列出。

形态由构建选定，所以处理器不会按它分支。
带堆形态的类型在固定形态中无法解析，超出的容量是点名该容量的编译错误。
组件页面[嵌入式运行时](../components/runtimes/embassy/index.md)展示了一个固定形态下的完整设备服务，[容量](../components/runtimes/embassy/capacities.md)页面列出它要指定的每项容量。

## 测试

`TestApp` 运行 [tokio 应用](../components/application/testing/index.md)，`testing::compio::TestApp` 运行 [compio 应用](../components/runtimes/compio/application/testing.md)，`testing::embedded::TestApp` 在主机上运行[嵌入式应用](../components/runtimes/embassy/application/testing.md)。
