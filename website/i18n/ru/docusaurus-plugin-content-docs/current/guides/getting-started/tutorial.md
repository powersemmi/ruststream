---
description: "Сервис заказов шаг за шагом: тип сообщения, обработчик, ответ и роутер на in-memory брокере, а затем переход на настоящий брокер."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Учебник: собираем первый сервис

Этот учебник собирает сервис заказов с нуля и разбирает каждую его часть. Сервис работает на
in-memory брокере из ядра, поэтому ему не нужны ни сервер, ни адаптация библиотеки брокера.
Переход на настоящий брокер - правка в одну строку, её показывает шаг 7.

## 1. Создайте крейт

```bash
cargo new orders-service
cd orders-service
```

```toml title="Cargo.toml"
[package]
name = "orders-service"
version = "0.1.0"
edition = "2024"

[dependencies]
ruststream = { version = "0.8", features = ["macros", "memory", "json", "asyncapi", "logging"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tracing = "0.1"
```

## 2. Опишите сообщение и обработчик

Обработчик - это `async fn`. Первым параметром он получает полезную нагрузку, уже декодированную
из сообщения. Макрос `#[subscriber]` делает из функции определение подписчика с тем же именем.

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/orders.rs" reference="crates/ruststream/examples/tutorial/orders.rs#order"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/orders.rs" reference="crates/ruststream/examples/manual/tutorial/orders.rs#order"
```

</TabItem>
</Tabs>

Обработчик возвращает исход, [`HandlerOutcome`](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#subscribers):

- `ack` подтверждает сообщение;
- `nack` отбрасывает его или возвращает в очередь.

Вместо исхода можно вернуть `()` или `Result<(), E>`. Тогда `Ok` подтверждает сообщение. Исход
`HandlerOutcome`, возвращённый в `Err`, выполняется так, как в нём указано, а любая другая ошибка
отбрасывает сообщение.

`JsonSchema` добавляет схему полезной нагрузки в AsyncAPI-документ из шага 6, а doc-комментарий
типа становится описанием сообщения. Для этого derive-макроса `schemars` должен быть в зависимостях
сервиса.

## 3. Свяжите обработчик с приложением

Приложение - это функция с атрибутом `#[ruststream::app]`. В ней `with_broker` подключает брокер,
а `include` регистрирует на нём обработчик:

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="crates/ruststream/examples/tutorial/first_app.rs#app"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="crates/ruststream/examples/manual/tutorial/first_app.rs#app"
```

</TabItem>
</Tabs>

Запустите сервис:

```bash
cargo run -- run
```

Фича `logging` выводит журнал сервиса в терминал: сначала строки запуска, затем по строке на
каждый заказ, который обработчик записывает через `tracing::info!`.

:::tip[Кодек по умолчанию]

`include` декодирует сообщения кодеком по умолчанию. Это `json`, если фича включена, иначе
`cbor`, иначе `msgpack`. Другой кодек для всех обработчиков брокера задаётся один раз через
`with_broker_codec(broker, codec, |b| ...)`. Правила выбора кодека описаны в разделе
[Кодеки](https://docs.rs/ruststream/latest/ruststream/codec/index.html).

:::

## 4. Ответьте на сообщения

Переключить обработчик в reply-форму можно, указав аргумент `reply`. Значение, которое
возвращает обработчик в reply-форме, публикуется как ответ. Тип ответа выводит `Outgoing`. Тип без
этого derive не компилируется.

Адрес ответа задаётся одним из двух способов:

- В самом аргументе: `#[subscriber("orders", reply("confirmations"))]`. Тогда тип ответа выводит
  `Outgoing` без имени.
- На типе ответа: `#[outgoing(name = "confirmations")]`. Тогда хватает аргумента `reply` без
  значения.

Если адрес объявлен на типе, он важнее адреса в `reply("...")`. Пример ниже объявляет адрес на
типе:

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/orders.rs" reference="crates/ruststream/examples/tutorial/orders.rs#confirm"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/orders.rs" reference="crates/ruststream/examples/manual/tutorial/orders.rs#confirm"
```

</TabItem>
</Tabs>

Подключите `confirm` тем же `include`, что и `handle`:

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="crates/ruststream/examples/tutorial/reply_app.rs#reply"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="crates/ruststream/examples/manual/tutorial/reply_app.rs#reply"
```

</TabItem>
</Tabs>

Ответ публикуется политикой брокера по умолчанию и кодируется кодеком по умолчанию. Другие способы
публикации, в том числе изнутри обработчика, описаны в разделе
[Публикация и ответы](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#publishing).

## 5. Наведите порядок роутером

Когда обработчиков становится много, вынесите их в отдельный модуль и соберите в
[`Router`](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#routing). Роутер - это
набор обработчиков, который приложение подключает к брокеру одним вызовом.

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/routes.rs" reference="crates/ruststream/examples/tutorial/routes.rs#routes"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/routes.rs" reference="crates/ruststream/examples/manual/tutorial/routes.rs#routes"
```

</TabItem>
</Tabs>

`include` добавляет в роутер обычный обработчик. Для обработчика в reply-форме он возвращает
цепочку:

- `.out_reply(..)` задаёт политику публикации ответа;
- `.build()` завершает регистрацию.

Без `.out_reply(..)` метод `.build()` берёт политику брокера по умолчанию, ту же, что `include` в
шаге 4.

Приложение подключает роутер через `include_router`:

<Tabs groupId="api">
<TabItem value="macros" label="Макросы">

```rust title="src/main.rs" reference="crates/ruststream/examples/tutorial/main.rs#main"
```

</TabItem>
<TabItem value="manual" label="Вручную">

```rust title="src/main.rs" reference="crates/ruststream/examples/manual/tutorial/main.rs#main"
```

</TabItem>
</Tabs>

Остальные возможности роутера описаны в разделе
[Роутинг](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#routing).

## 6. Посмотрите AsyncAPI-документ

```bash
cargo run -- asyncapi gen
```

Команда печатает AsyncAPI-документ сервиса. Каждый подписчик добавляет в него канал и операцию
`receive`. `handle` и `confirm` слушают канал `orders`, но у каждого своя подписка и своя операция.
Ответ добавляет операцию `send` на канале `confirmations`.

Схемы полезных нагрузок лежат в `components.messages`. Флаги вывода (`-o`, `--yaml`) и устройство
документа описаны в [руководстве по AsyncAPI](https://docs.rs/ruststream/latest/ruststream/asyncapi/index.html).

## 7. Перейдите на настоящий брокер

Ничто из написанного выше не привязано к in-memory брокеру. Чтобы перейти на другой брокер,
добавьте в зависимости адаптацию его клиентской библиотеки и создайте брокер в `with_broker` вместо
`MemoryBroker::new()`, например `NatsBroker::new("nats://localhost:4222")`. Это одна строка.
Обработчики, роутер и кодеки остаются прежними. Список адаптаций и замену для каждой из них даёт
раздел
[Брокеры](../../brokers/index.md#switching-brokers).

:::info[Готовый сервис - это компилируемый пример]

Каждый фрагмент этой страницы взят из
[`examples/tutorial`](https://github.com/powersemmi/ruststream/tree/main/crates/ruststream/examples/tutorial),
который CI собирает при каждом изменении. `first_app.rs` и `reply_app.rs` - это сервис после
шагов 3 и 4, а `main.rs` - готовый. Запустить его можно командой
`cargo run --example tutorial --features macros,memory,json,asyncapi,logging -- run`.

:::

## Что дальше

- [Middleware](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#middleware) - сквозная логика вокруг обработчиков.
- [Жизненный цикл](https://docs.rs/ruststream/latest/ruststream/runtime/index.html#lifecycle) - разделяемое состояние и хуки старта и остановки.
- [Тестирование](https://docs.rs/ruststream/latest/ruststream/testing/index.html) - тесты только что написанных обработчиков прямо в процессе.
- [Метрики](https://docs.rs/ruststream/latest/ruststream/metrics/index.html) - счётчики и гистограммы Prometheus.
