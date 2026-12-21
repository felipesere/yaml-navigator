//! Creating and deleting nodes through `ensure!` and `Hit`.
//!
//! The API these tests pin down:
//!
//! - `ensure![..]` marks the tail of a query whose fields may be created if missing.
//!   It must be the last step, and `"..."` never creates anything.
//! - `navigate_hits_mut` yields a `Hit` per match. Nothing is created until
//!   `set`/`or_set` is called on it, so a hit that is skipped leaves no trace.
//! - `navigate_iter` and `navigate_iter_mut` read `ensure![..]` as plain fields.
//! - `Hit::delete` removes mapping entries only. Deleting sequence elements
//!   (which shifts indices) is deliberately not covered yet.
use yaml_navigator::{
    branch, ensure, navigate_hits_mut, navigate_iter, navigate_iter_mut, query, r#where, Hit,
    LendingIterator, Query, Value,
};

#[cfg(feature = "serde")]
fn parse(input: &str) -> Value {
    serde_yaml::from_str(input).unwrap()
}

#[cfg(feature = "saphyr")]
fn parse(input: &str) -> Value {
    use saphyr::LoadableYamlNode;
    Value::load_from_str(input).unwrap().remove(0)
}

#[cfg(feature = "serde")]
fn string(raw: &str) -> Value {
    Value::from(raw)
}

#[cfg(feature = "saphyr")]
fn string(raw: &str) -> Value {
    Value::Value(saphyr::ScalarOwned::String(raw.to_string()))
}

const DOC: &str = r#"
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
    spec:
      containers:
        - name: web
          image: nginx:1.25
        - name: sidecar
          image: envoy:1.29
          resources:
            limits:
              memory: 1Gi
        - name: logger
          image: nginx:1.24-alpine
"#;

/// Runs `f` on every hit and returns the paths that were visited.
fn each_hit(yaml: &mut Value, query: &Query, mut f: impl FnMut(Hit<'_>)) -> Vec<String> {
    let mut paths = Vec::new();
    let mut it = navigate_hits_mut(yaml, query);
    while let Some(hit) = it.next() {
        paths.push(hit.path().as_jq());
        f(hit);
    }
    paths
}

fn memory_limit_of_every_container() -> Query {
    query![
        "spec",
        "template",
        "spec",
        "containers",
        "*",
        ensure!["resources", "limits", "memory"]
    ]
}

// --- creating ---------------------------------------------------------------

#[test]
fn set_creates_the_missing_path() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", ensure!["annotations", "checksum"]];

    let mut it = navigate_hits_mut(&mut yaml, &query);
    let mut paths = Vec::new();
    while let Some(mut hit) = it.next() {
        paths.push(hit.path().as_jq());

        assert!(hit.value_mut().is_none(), "nothing there yet");
        hit.set(string("def456"));
        assert_eq!(hit.value_mut().map(|v| v.clone()), Some(string("def456")));
    }

    assert_eq!(paths, vec![".metadata.annotations.checksum"]);
    assert_eq!(
        yaml,
        parse(&DOC.replace(
            "  labels:\n    app: web\nspec:",
            "  labels:\n    app: web\n  annotations:\n    checksum: def456\nspec:",
        ))
    );
}

#[test]
fn set_overwrites_an_existing_value() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", ensure!["name"]];

    let paths = each_hit(&mut yaml, &query, |mut hit| {
        assert_eq!(hit.value_mut().map(|v| v.clone()), Some(string("web")));
        hit.set(string("api"));
    });

    assert_eq!(paths, vec![".metadata.name"]);
    assert_eq!(
        yaml,
        parse(&DOC.replace("  name: web\n  labels", "  name: api\n  labels"))
    );
}

#[test]
fn or_set_only_fills_in_missing_values() {
    let mut yaml = parse(DOC);

    let paths = each_hit(&mut yaml, &memory_limit_of_every_container(), |mut hit| {
        hit.or_set(string("512Mi"));
    });

    assert_eq!(
        paths,
        vec![
            ".spec.template.spec.containers[0].resources.limits.memory",
            ".spec.template.spec.containers[1].resources.limits.memory",
            ".spec.template.spec.containers[2].resources.limits.memory",
        ]
    );
    assert_eq!(
        yaml,
        parse(
            r#"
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
    spec:
      containers:
        - name: web
          image: nginx:1.25
          resources:
            limits:
              memory: 512Mi
        - name: sidecar
          image: envoy:1.29
          resources:
            limits:
              memory: 1Gi
        - name: logger
          image: nginx:1.24-alpine
          resources:
            limits:
              memory: 512Mi
"#
        )
    );
}

#[test]
fn filters_before_ensure_decide_where_to_create() {
    let mut yaml = parse(DOC);
    let query = query![
        "spec",
        "template",
        "spec",
        "containers",
        "*",
        r#where!("image" => |i: String| i.starts_with("envoy")),
        ensure!["resources", "limits", "cpu"]
    ];

    let paths = each_hit(&mut yaml, &query, |mut hit| {
        hit.set(string("500m"));
    });

    // only the sidecar runs envoy; `limits` already exists there and gains a key
    assert_eq!(
        paths,
        vec![".spec.template.spec.containers[1].resources.limits.cpu"]
    );
    assert_eq!(
        yaml,
        parse(&DOC.replace(
            "              memory: 1Gi\n",
            "              memory: 1Gi\n              cpu: 500m\n",
        ))
    );
}

#[test]
fn a_hit_that_is_not_written_creates_nothing() {
    let mut yaml = parse(DOC);

    let paths = each_hit(&mut yaml, &memory_limit_of_every_container(), |_hit| {});

    assert_eq!(paths.len(), 3);
    assert_eq!(yaml, parse(DOC), "no empty mappings, no nulls");
}

#[test]
fn only_the_hits_that_are_written_are_created() {
    let mut yaml = parse(DOC);

    each_hit(&mut yaml, &memory_limit_of_every_container(), |mut hit| {
        if hit.path().as_jq().contains("[2]") {
            hit.set(string("256Mi"));
        }
    });

    assert_eq!(
        yaml,
        parse(&format!(
            "{DOC}          resources:\n            limits:\n              memory: 256Mi\n"
        ))
    );
}

#[test]
fn breaking_out_of_the_loop_keeps_the_writes_so_far() {
    let mut yaml = parse(DOC);
    let query = memory_limit_of_every_container();

    let mut it = navigate_hits_mut(&mut yaml, &query);
    while let Some(mut hit) = it.next() {
        hit.set(string("128Mi"));
        break;
    }

    assert_eq!(
        yaml,
        parse(&DOC.replace(
            "          image: nginx:1.25\n",
            "          image: nginx:1.25\n          resources:\n            limits:\n              memory: 128Mi\n",
        ))
    );
}

// --- where creation is (not) allowed ----------------------------------------

#[test]
fn the_part_before_ensure_must_already_exist() {
    let mut yaml = parse(DOC);
    let query = query!["status", ensure!["phase"]];

    let paths = each_hit(&mut yaml, &query, |mut hit| {
        hit.set(string("Running"));
    });

    assert!(paths.is_empty());
    assert_eq!(yaml, parse(DOC));
}

#[test]
fn a_scalar_in_the_way_is_not_overwritten() {
    let mut yaml = parse(DOC);
    let query = query!["spec", ensure!["replicas", "min"]];

    let paths = each_hit(&mut yaml, &query, |mut hit| {
        hit.set(string("1"));
    });

    assert!(paths.is_empty());
    assert_eq!(yaml, parse(DOC));
}

/// Still an open decision: this pins "null counts as missing".
#[test]
fn a_null_counts_as_missing() {
    let mut yaml = parse("metadata:\n  annotations:\n");
    let query = query!["metadata", ensure!["annotations", "checksum"]];

    each_hit(&mut yaml, &query, |mut hit| {
        assert!(hit.value_mut().is_none());
        hit.set(string("def456"));
    });

    assert_eq!(
        yaml,
        parse("metadata:\n  annotations:\n    checksum: def456\n")
    );
}

#[test]
fn recursion_never_creates() {
    let mut yaml = parse(DOC);
    let query = query!["...", ensure!["labels"]];

    let paths = each_hit(&mut yaml, &query, |_hit| {});

    // only the `labels` that exist, not a pending one under every node
    assert_eq!(
        paths,
        vec![".metadata.labels", ".spec.template.metadata.labels"]
    );
}

#[test]
#[should_panic]
fn ensure_must_be_the_last_step() {
    let _ = query!["metadata", ensure!["annotations"], "checksum"];
}

// --- the other iterators ----------------------------------------------------

#[test]
fn navigate_iter_reads_ensure_as_plain_fields() {
    let yaml = parse(DOC);

    let existing: Vec<_> = navigate_iter(&yaml, query!["metadata", ensure!["labels", "app"]])
        .map(|(ctx, v)| (ctx.path.as_jq(), v.clone()))
        .collect();
    assert_eq!(
        existing,
        vec![(".metadata.labels.app".to_string(), string("web"))]
    );

    let missing = navigate_iter(&yaml, query!["metadata", ensure!["annotations", "x"]]).count();
    assert_eq!(missing, 0);
}

#[test]
fn navigate_iter_mut_never_creates() {
    let mut yaml = parse(DOC);
    let query = memory_limit_of_every_container();

    let mut paths = Vec::new();
    let mut it = navigate_iter_mut(&mut yaml, &query);
    while let Some((ctx, memory)) = it.next() {
        paths.push(ctx.path.as_jq());
        *memory = string("2Gi");
    }

    assert_eq!(
        paths,
        vec![".spec.template.spec.containers[1].resources.limits.memory"]
    );
    assert_eq!(yaml, parse(&DOC.replace("memory: 1Gi", "memory: 2Gi")));
}

#[test]
fn hits_work_with_queries_without_ensure() {
    let mut yaml = parse(DOC);
    let images = query!["spec", "template", "spec", "containers", "*", "image"];

    let paths = each_hit(&mut yaml, &images, |mut hit| {
        assert!(hit.value_mut().is_some());
        hit.set(string("scratch"));
    });

    assert_eq!(paths.len(), 3);
    let after: Vec<_> = navigate_iter(&yaml, &images)
        .map(|(_, v)| v.clone())
        .collect();
    assert_eq!(after, vec![string("scratch"); 3]);
}

// --- deleting ---------------------------------------------------------------

#[test]
fn delete_removes_a_mapping_entry_and_returns_it() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", "name"];

    let mut removed = Vec::new();
    each_hit(&mut yaml, &query, |hit| removed.push(hit.delete()));

    assert_eq!(removed, vec![Some(string("web"))]);
    assert_eq!(yaml, parse(&DOC.replace("  name: web\n  labels", "  labels")));
}

#[test]
fn delete_keeps_the_order_of_the_remaining_keys() {
    let mut yaml = parse("a: 1\nb: 2\nc: 3\n");

    each_hit(&mut yaml, &query!["a"], |hit| {
        hit.delete();
    });

    // compare the keys: serde_yaml's mapping equality ignores order
    assert_eq!(keys(&yaml), vec!["b", "c"]);
}

fn keys(yaml: &Value) -> Vec<String> {
    let m = yaml.as_mapping().unwrap();
    m.keys().map(|k| k.as_str().unwrap().to_string()).collect()
}

#[test]
fn delete_leaves_an_emptied_parent_in_place() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", "labels", "app"];

    each_hit(&mut yaml, &query, |hit| {
        hit.delete();
    });

    assert_eq!(
        yaml,
        parse(&DOC.replacen("  labels:\n    app: web\n", "  labels: {}\n", 1))
    );
}

#[test]
fn delete_through_a_sequence_removes_keys_not_elements() {
    let mut yaml = parse(DOC);
    let query = query![
        "spec",
        "template",
        "spec",
        "containers",
        "*",
        "resources"
    ];

    each_hit(&mut yaml, &query, |hit| {
        hit.delete();
    });

    assert_eq!(
        yaml,
        parse(&DOC.replace(
            "          resources:\n            limits:\n              memory: 1Gi\n",
            "",
        ))
    );
}

#[test]
fn delete_several_keys_from_the_same_mapping() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", branch!["name", "labels"]];

    each_hit(&mut yaml, &query, |hit| {
        hit.delete();
    });

    assert_eq!(
        yaml,
        parse(&DOC.replace("metadata:\n  name: web\n  labels:\n    app: web\nspec:", "metadata: {}\nspec:"))
    );
}

#[test]
fn delete_on_a_missing_path_does_nothing() {
    let mut yaml = parse(DOC);
    let query = query!["metadata", ensure!["annotations", "checksum"]];

    let mut removed = Vec::new();
    each_hit(&mut yaml, &query, |hit| removed.push(hit.delete()));

    assert_eq!(removed, vec![None]);
    assert_eq!(yaml, parse(DOC));
}
