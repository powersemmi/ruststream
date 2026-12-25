---
description: "Shared state is one value built at startup that every handler reads, as a State<T> parameter or through a dependency-injection container."
---

# State

Shared state is one value built at startup that every handler reads, as a [`State<T>`](api:ruststream::runtime::State) parameter or through a dependency-injection container.

[Static ports](./static-ports.md) keep the adapters in the state behind a type parameter of the handler.
