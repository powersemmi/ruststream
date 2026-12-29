---
title: Строим сервис шаг за шагом
description: "Одиннадцать глав строят один сервис, небольшой магазин, от первого подписчика до сетевого брокера; двенадцатая - сервис для устройства на рантайме embassy."
---

# Строим сервис шаг за шагом

Одиннадцать глав строят один сервис на RustStream, небольшой магазин: от первого подписчика до сетевого брокера.
Двенадцатая глава строит небольшой сервис для устройства на рантайме embassy и тестирует его на хосте.

Магазин принимает заказ, списывает оплату, отправляет заказ и уведомляет покупателя.
Каждый шаг - это подписчик, и шаги обмениваются сообщениями через темы.
Магазин работает на in-memory брокере, поэтому для любой главы ничего не нужно устанавливать.
Каждая глава подключает нужные ей компоненты и ссылается на их страницы в разделе [Компоненты](../../components/index.md).
У каждого блока кода две вкладки: «Макросы» с атрибутами и derive-макросами и «Вручную» с тем же кодом, написанным без них.

```mermaid
flowchart TD
  http([HTTP-витрина]) -->|outbox| placed[orders.placed]
  placed --> audit[audit]
  placed --> accept[accept]
  accept -->|ответ| requested[payments.requested]
  accept -->|слот| notices[notices]
  requested --> charge[charge]
  charge -->|ответ| settled[payments.settled]
  charge -.->|после пяти попыток| dead[payments.dead]
  settled --> pack[pack]
  pack -->|ответ| packed[shipping.packed]
  packed --> dispatch[dispatch]
  dispatch -->|слот| notices
  notices --> send[send]
```

Готовый магазин лежит в репозитории в [`examples/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/guide), а его ручная версия - в [`examples/manual/guide`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/manual/guide).
CI собирает обе версии и запускает их тесты при каждом изменении.
Каждая часть магазина - отдельный модуль: `orders.rs`, `payments.rs`, `shipping.rs` и `notifications.rs`.
`state.rs` содержит то, что подписчики используют совместно, `observability.rs` - собственный middleware магазина, а `service.rs` собирает приложение.
`main.rs` - точка входа командной строки, а `http.rs` запускает тот же магазин рядом с HTTP-сервером.

## Зависимости

Магазину нужны эти зависимости, в обеих формах кода.
Для derive-макроса `JsonSchema` у сообщений нужен `schemars`.

```toml title="Cargo.toml"
[dependencies]
ruststream = { version = "0.8", features = ["macros", "memory", "json", "cbor", "asyncapi"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt", "sync", "time"] }
tracing = "0.1"
```
