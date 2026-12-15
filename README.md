# YAML Navigator for Rust

The goal of this library is to have a `jq`-like approach to extracting data out of a `serde_yaml::Mapping`.
The syntax is more minimal and focused in extracting values, not producing any new ones.

A query is a list of steps. Some steps **move** the cursor (a field name, an index, `"*"`),
others only **ask a question** and leave the cursor where it is (`where!`, `has!`, `and!`, `or!`).
You compose them with the `query!` macro and run them with `navigate_iter`. A query can itself
be an element of a bigger query, so you can name a piece once and reuse it.

```rust
use yaml_navigator::{navigate_iter, query};

let yaml: serde_yaml::Value = serde_yaml::from_str(input).unwrap();

for (ctx, value) in navigate_iter(&yaml, &query!["metadata", "name"]) {
    println!("{} = {value:?}", ctx.path.as_jq());   // .metadata.name = String("web")
}
```

Every example below runs against this document:

```yaml
kind: Deployment
metadata:
  name: web
  labels:
    app: web
spec:
  replicas: 3
  template:
    metadata:
      labels:
        app: web
      annotations:
        checksum: abc123
    spec:
      containers:
        - name: web
          image: nginx:1.25
          ports:
            - 80
            - 443
        - name: sidecar
          image: envoy:1.29
```

## Steps that move the cursor

### Fields

Bare strings are field names.

```rust
query!["metadata", "name"]
// .metadata.name
```

### Indices, ranges and `*`

Numbers index into a sequence, ranges pick a slice of one, and `"*"` visits every entry.

```rust
query!["spec", "template", "spec", "containers", 0, "name"]
// .spec.template.spec.containers[0].name

query!["spec", "template", "spec", "containers", "*", "name"]
// .spec.template.spec.containers[0].name
// .spec.template.spec.containers[1].name

query!["spec", "template", "spec", "containers", 0, "ports", 0..2]
// .spec.template.spec.containers[0].ports[0]
// .spec.template.spec.containers[0].ports[1]
```

### Recursive descent

`"..."` matches the rest of the query at any depth.

```rust
query!["...", "labels"]
// .metadata.labels
// .spec.template.metadata.labels
```

### Branching

`branch!` follows several routes from the same node and carries on down each of them.

```rust
query!["spec", "template", "metadata", branch!["labels", "annotations"]]
// .spec.template.metadata.labels
// .spec.template.metadata.annotations
```

It works on sequences too, so you can fan out over specific indices:

```rust
query!["spec", "template", "spec", "containers", branch![query![0], query![1]], "name"]
```

## Steps that ask a question

These test the current node and, if it passes, leave the cursor exactly where it was — so
you carry on with whatever step you actually wanted next.

### `where!` — test a value with a closure

The closure takes any `serde::Deserialize` type; if the value will not deserialize into it,
the node simply does not match.

Given a field name, `where!` tests that field of the mapping you are on, and leaves you on
the mapping:

```rust
query!["metadata", r#where!("name" => |name: String| name == "web"), "labels"]
// .metadata.labels
```

Given no field name, it tests **the node you are standing on**:

```rust
query!["spec", "template", "spec", "containers", 0, "ports", "*",
       r#where!(|port: u32| port == 443)]
// .spec.template.spec.containers[0].ports[1] = Number(443)
```

Either way, `where!` only ever asks its question of a single node — it does not walk a
sequence for you. Put a `"*"` in front of it to ask the question of every entry, as the
`ports` example above does, and as this one does over the containers:

```rust
query!["spec", "template", "spec", "containers", "*",
       r#where!("name" => |name: String| name == "sidecar"),
       "image"]
// .spec.template.spec.containers[1].image = String("envoy:1.29")
```

### Asking about a whole node

Because the closure names its own type, a `where!` with no field can deserialize the entire
node rather than a scalar. Ask for a `Vec<Value>` and you get the sequence itself, which is
how you ask about its length (`Value` here is `serde_yaml::Value`):

```rust
query!["spec", "template", "spec", "containers", 0, "ports",
       r#where!(|ports: Vec<Value>| ports.len() == 2)]
// .spec.template.spec.containers[0].ports
```

That leaves you on the sequence. To ask the same question but stay on the container — "which
containers expose more than one port?" — name the field instead:

```rust
query!["spec", "template", "spec", "containers", "*",
       r#where!("ports" => |ports: Vec<Value>| ports.len() > 1),
       "name"]
// .spec.template.spec.containers[0].name = String("web")
```

A mapping works the same way: a `serde_yaml::Mapping` gets you the node whole, and any type
of your own that derives `Deserialize` gets you a typed view of it — with the usual rule that
a node which will not deserialize does not match.

```rust
query!["spec", "template", "spec", "containers", "*",
       r#where!(|container: Mapping| container.len() == 3),
       "name"]
// .spec.template.spec.containers[0].name = String("web")   (the sidecar has no ports)
```

`where!` is exported as `r#where!`, since `where` is a Rust keyword.

### `has!` — test that a subtree exists

`has!` takes a whole query and asks whether it matches anything below the current node.
The cursor does not move, so the next step continues from where you were. If you want the
sub-query to actually take you there rather than just ask, drop the `has!` and put the query
in directly — see [Composing queries](#composing-queries).

```rust
query!["spec", "template", "spec", "containers", "*", has!["ports"], "name"]
// .spec.template.spec.containers[0].name = String("web")   (the sidecar has no ports)
```

The argument is a query, so the question can be as deep as you like:

```rust
let on_nginx = query!["image", r#where!(|i: String| i.starts_with("nginx"))];

query!["spec", "template", "spec", "containers", "*", has![on_nginx], "name"]
```

### `and!` and `or!` — combine questions

Both take a list of queries rooted at the current node, and neither moves the cursor.

```rust
query!["spec", "template", "spec", "containers", "*",
       and![query!["ports"], query!["image"]],
       "name"]
// .spec.template.spec.containers[0].name

query!["spec", "template", "spec", "containers", "*",
       or![query!["ports"], query!["command"]],
       "name"]
// .spec.template.spec.containers[0].name
```

### `not!` — negative lookup

`not!` is the mirror of `has!`: it keeps the current node only if the sub-query matches
*nothing* below it. Like `has!`, it does not move the cursor. Here: every `metadata`
that has no `annotations`.

```rust
query!["...", "metadata", not!["annotations"], "labels"]
// .metadata.labels        (.spec.template.metadata has annotations, so it is skipped)
```

Because it is only a predicate, it also answers "this field is absent entirely", and the
sub-query can be as deep as you like:

```rust
query!["spec", "template", "spec", "containers", "*", not!["ports"], "name"]
// .spec.template.spec.containers[1].name = String("sidecar")

let on_nginx = query!["image", r#where!(|i: String| i.starts_with("nginx"))];

query!["spec", "template", "spec", "containers", "*", not![on_nginx], "name"]
// .spec.template.spec.containers[1].name = String("sidecar")
```

## Composing queries

A `Query` is itself a valid element of `query!`, so you can name a piece and reuse it.

```rust
let containers = query!["spec", "template", "spec", "containers"];

query![containers, "*", "name"]
// .spec.template.spec.containers[0].name
// .spec.template.spec.containers[1].name
```

Splicing is **flat**: there is no nesting and no scope, so

```rust
query!["a", query!["x", "y"], "b"]  ==  query!["a", "x", "y", "b"]
```

A function returning a `Query` works just as well, which is the tidiest way to build up a
vocabulary for a document shape you query a lot:

```rust
fn containers() -> Query {
    query!["spec", "template", "spec", "containers"]
}

query![containers(), 0, "name"]
// .spec.template.spec.containers[0].name
```

Splicing a query **moves the cursor** — that is the difference from `has!`, `not!`, `and!`
and `or!`, which take a query too but only ask whether it matches and leave you where you
were:

```rust
let on_nginx = || query!["image", r#where!(|i: String| i.starts_with("nginx"))];

// Spliced in: we walk into `.image` and carry on from there.
query!["spec", "template", "spec", "containers", "*", on_nginx()]
// .spec.template.spec.containers[0].image = String("nginx:1.25")

// Wrapped in `has!`: we are still on the container.
query!["spec", "template", "spec", "containers", "*", has![on_nginx()], "name"]
// .spec.template.spec.containers[0].name = String("web")
```

Splicing consumes the query, so to use the same one in two places either `clone()` it or,
as above, bind a closure that builds a fresh one.

## Changing values

`navigate_iter_mut` yields `&mut serde_yaml::Value` for each match. It is a
[`LendingIterator`](https://docs.rs/gat-lending-iterator), so drive it with `while let`
rather than a `for` loop.

```rust
use yaml_navigator::{navigate_iter_mut, query, LendingIterator};

let images = query!["...", "containers", "*", "image"];

let mut iter = navigate_iter_mut(&mut yaml, &images);
while let Some((_ctx, image)) = iter.next() {
    *image = serde_yaml::Value::from("scratch");
}
```

## Paths

Every match comes with a `Context` carrying the `Path` it was found at.
`Path::as_jq()` renders it in the `.foo[12].bar` style used throughout this README.

```rust
for (ctx, _value) in navigate_iter(&yaml, &query!["...", "labels"]) {
    println!("{}", ctx.path.as_jq());
}
```
