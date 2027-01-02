---
title: 确认
description: "一条消息如何确认：处理器返回什么，失败策略如何决定，重试在哪里结束。"
---

import {Diagram} from '@site/src/components/Diagrams';

export const words = {
  "title": "从消息到确认：解码、处理器、结果、重试和死信",
  "text": "以文字阅读本图",
  "delivery": "一条消息",
  "decode": ["解码", "消息内容"],
  "handler": ["处理器", "运行"],
  "outcome": ["结果", "函数体的返回值"],
  "decodePolicy": ["解码失败：", "默认 drop"],
  "panicPolicy": ["发生 panic：", "默认 fail_fast，", "服务停止"],
  "ack": ["ack()", "已确认"],
  "drop": ["drop()", "已拒绝"],
  "retry": ["retry()", "立即"],
  "retryAfter": ["retry_after", "稍后"],
  "capCheck": "先检查尝试上限",
  "belowCap": ["未到上限：", "由 Broker 重投，", "或把副本发往", "重试地址"],
  "deadLetter": ["到达上限：", "副本发往死信"],
  "reject": ["到达上限，", "未声明死信：", "直接拒绝"],
  "after": ["确认之后：", "运行 and_after 和钩子"],
  "decoded": "已解码",
  "returns": "返回",
  "otherPolicies": "其他策略"
};

# 确认

一条消息如何确认：处理器返回什么，失败策略如何决定，重试在哪里结束。

<Diagram name="settlement" words={words} />

处理器的[结果](../components/subscribers/messages/handler-outcome.md)是一个值。`Ok` 表示确认，放在 `Err` 里返回的结果按它指定的方式处置这条消息。其他类型的错误会丢弃消息，而不是重试。

无法解码的内容和发生 panic 的处理器都交给[失败策略](../components/subscribers/failure-policy.md)。除 `fail_fast` 之外的策略，处置方式与同名的结果相同；`skip` 则确认这条消息。`fail_fast` 停止服务，不确认这条消息，能重新投递的 Broker 会在重启之后把它交回来。

立即重试 [`retry()`](../components/subscribers/messages/handler-outcome.md) 如果既没有声明[尝试上限](../components/subscribers/retry-cap/index.md)，也没有声明死信地址，就直接交还给 Broker 重新入队。声明了上限时，自己统计重投次数的 Broker 仍然重新入队，次数由 Broker 记录。Broker 不统计次数时，运行时把一份副本发布到订阅的[重试地址](../components/subscribers/retry-destination.md)，并拒绝原消息。目标接受消息头时，副本在消息头里带着尝试次数。

延迟重试 [`retry_after`](../components/subscribers/messages/retry-after.md) 在 Broker 支持延迟重投时使用它。否则，如果订阅的副本由运行时发布，运行时就在延迟之后发布副本。自己转移消息又不支持延迟的 Broker 会立即重新投递，日志中会有一条警告说明这一点。

声明了上限时，两种重试之前都会先检查上限。到达上限时，声明了死信地址的消息会复制到那里，没有声明的则被拒绝。自己转移耗尽次数的消息的 Broker 在启动时收到声明，由它自己执行。

其他情况下，大于一次的尝试上限需要[从某处得知这是第几次尝试](../components/subscribers/retry-cap/count-source.md)：要么来自 Broker 自己的计数器，要么来自副本上能送达订阅的消息头。缺少它，注册无法通过编译，或者服务无法启动。发往不写消息头的地方时，副本只带消息内容。

声明了死信地址却没有设上限，就只允许一次尝试：副本由运行时发布时，第一次 `retry()` 就把消息复制到那里。`retry_after` 同样立即送往那里；不过，如果 Broker 有自己的延迟重投，则先使用它。

Broker 拒绝确认时，运行时会记录日志，然后继续处理下一条。
