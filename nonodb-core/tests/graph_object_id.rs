//! Graph and Cypher outputs must expose caller-visible ObjectId `_id` values
//! (`{"$oid": ...}`), never the internal LMDB key prefix.

use nonodb_core::cypher::CypherOptions;
use nonodb_core::graph::{GraphDef, HybridOptions};
use nonodb_core::{CollectionProfile, Store, VectorMetric};
use serde_json::{json, Value};
use tempfile::TempDir;

fn oid(n: u64) -> Value {
    json!({"$oid": format!("64b64c0000000000{n:08x}")})
}

fn graph_store() -> (TempDir, Store, Value, Value, Value, Value, Value) {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    store
        .create_collection("nodes", CollectionProfile::Standard)
        .unwrap();
    store
        .create_collection("edges", CollectionProfile::Standard)
        .unwrap();
    let (a, b, c, e1, e2) = (oid(1), oid(2), oid(3), oid(0x11), oid(0x12));
    let nodes = store.collection("nodes").unwrap();
    let edges = store.collection("edges").unwrap();
    let def: GraphDef = serde_json::from_value(json!({
        "node_collection": "nodes",
        "edge_collection": "edges"
    }))
    .unwrap();
    nodes.set_graph(def).unwrap();
    for (id, name, vector) in [
        (&a, "Alice", json!([1.0, 0.0])),
        (&b, "Bob", json!([0.0, 1.0])),
        (&c, "Carol", json!([0.5, 0.5])),
    ] {
        nodes
            .insert_one(json!({
                "_id": id.clone(),
                "name": name,
                "_labels": ["Person"],
                "embedding": vector,
            }))
            .unwrap();
    }
    edges
        .insert_one(json!({
            "_id": e1.clone(),
            "from": a.clone(),
            "to": b.clone(),
            "label": "KNOWS",
            "weight": 1.0,
        }))
        .unwrap();
    edges
        .insert_one(json!({
            "_id": e2.clone(),
            "from": b.clone(),
            "to": c.clone(),
            "label": "KNOWS",
            "weight": 2.0,
        }))
        .unwrap();
    (dir, store, a, b, c, e1, e2)
}

fn assert_no_internal_key_text(text: &str) {
    assert!(
        !text.contains("10ffff") && !text.contains("oid:"),
        "internal key leaked into output: {text}"
    );
}

fn assert_no_internal_key(value: &Value) {
    assert_no_internal_key_text(&value.to_string());
}

#[test]
fn traverse_neighbors_and_shortest_path_return_object_id_values() {
    let (_dir, store, a, b, c, e1, e2) = graph_store();
    let nodes = store.collection("nodes").unwrap();

    let traversal = nodes
        .graph_traverse(
            serde_json::from_value(json!({
                "start": [a],
                "max_depth": 2,
                "include_edges": true,
            }))
            .unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&traversal);
    assert_eq!(traversal["roots"][0]["node"]["_id"], a);
    let first = &traversal["roots"][0]["children"][0];
    assert_eq!(first["node"]["_id"], b);
    assert_eq!(first["via"]["_id"], e1);
    let second = &first["children"][0];
    assert_eq!(second["node"]["_id"], c);
    assert_eq!(second["via"]["_id"], e2);

    let flat = nodes
        .graph_traverse(
            serde_json::from_value(json!({
                "start": [a],
                "max_depth": 2,
                "tree": false,
                "include_edges": false,
            }))
            .unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&flat);
    assert_eq!(flat["items"][0]["node"]["_id"], a);
    assert_eq!(flat["items"][1]["parent"], a);
    assert_eq!(flat["items"][1]["via"]["_id"], e1);

    let missing_oid = oid(0x99);
    let missing = nodes
        .graph_traverse(serde_json::from_value(json!({"start": [missing_oid]})).unwrap())
        .unwrap();
    assert_eq!(missing["missing"], json!([missing_oid]));

    let neighbors = nodes
        .graph_neighbors(
            serde_json::from_value(json!({"start": b, "include_edges": true})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&neighbors);
    assert_eq!(neighbors["node"], b);
    assert_eq!(neighbors["edges"][0]["node"]["_id"], c);
    assert_eq!(neighbors["edges"][0]["via"]["_id"], e2);

    let shortest = nodes
        .graph_shortest_path(
            serde_json::from_value(json!({"start": a, "target": c, "max_depth": 4})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&shortest);
    assert_eq!(shortest["found"], true);
    assert_eq!(shortest["hops"], 2);
    assert_eq!(shortest["path"][0]["node"]["_id"], a);
    assert_eq!(shortest["path"][1]["node"]["_id"], b);
    assert_eq!(shortest["path"][1]["via"]["_id"], e1);
    assert_eq!(shortest["path"][2]["node"]["_id"], c);
    assert_eq!(shortest["path"][2]["via"]["_id"], e2);

    let weighted = nodes
        .graph_shortest_path(
            serde_json::from_value(json!({
                "start": a,
                "target": c,
                "max_depth": 4,
                "weighted": true,
            }))
            .unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&weighted);
    assert_eq!(weighted["found"], true);
    assert_eq!(weighted["weight"], 3.0);
    assert_eq!(weighted["path"][2]["node"]["_id"], c);

    let self_path = nodes
        .graph_shortest_path(serde_json::from_value(json!({"start": a, "target": a})).unwrap())
        .unwrap();
    assert_eq!(self_path["path"][0]["node"]["_id"], a);

    let all = nodes
        .graph_all_shortest_paths(
            serde_json::from_value(json!({"start": a, "target": c, "max_depth": 4})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&all);
    assert_eq!(all["path_count"], 1);
    assert_eq!(all["paths"][0]["path"][2]["node"]["_id"], c);

    let matched = nodes
        .graph_match(
            serde_json::from_value(json!({
                "start": a,
                "pattern": [{
                    "direction": "out",
                    "labels": ["KNOWS"],
                    "min_hops": 1,
                    "max_hops": 2,
                }],
                "include_edges": true,
            }))
            .unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&matched);
    let paths = matched["paths"].as_array().unwrap();
    assert_eq!(paths.len(), 2, "{matched}");
    for path in paths {
        assert_eq!(path["nodes"][0]["_id"], a);
        for node in path["nodes"].as_array().unwrap() {
            assert!(node["_id"].is_object(), "{node}");
        }
        for edge in path["edges"].as_array().unwrap() {
            assert!(edge["_id"].is_object(), "{edge}");
        }
    }
}

#[test]
fn graph_algorithms_and_hybrid_return_object_id_values() {
    let (_dir, store, a, b, c, e1, e2) = graph_store();
    let nodes = store.collection("nodes").unwrap();

    let pagerank = nodes
        .graph_algorithm(serde_json::from_value(json!({"kind": "pagerank", "limit": 10})).unwrap())
        .unwrap();
    assert_no_internal_key(&pagerank);
    let ids: Vec<Value> = pagerank["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].clone())
        .collect();
    assert_eq!(ids.len(), 3);
    for id in [&a, &b, &c] {
        assert!(ids.contains(id), "missing {id} in {ids:?}");
    }

    let degree = nodes
        .graph_algorithm(
            serde_json::from_value(json!({"kind": "degree_centrality", "limit": 10})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&degree);
    assert!(degree["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["id"].is_object()));

    let components = nodes
        .graph_algorithm(
            serde_json::from_value(json!({"kind": "connected_components", "limit": 10})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&components);
    assert_eq!(components["count"], 1);
    let members = components["components"][0]["nodes"].as_array().unwrap();
    assert_eq!(members.len(), 3);
    assert!(members.iter().all(Value::is_object), "{members:?}");

    let labels = nodes
        .graph_algorithm(
            serde_json::from_value(json!({"kind": "label_propagation", "limit": 10})).unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&labels);
    assert!(labels["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["id"].is_object() && item["label"].is_object()));

    let kcore = nodes
        .graph_algorithm(serde_json::from_value(json!({"kind": "k_core", "limit": 10})).unwrap())
        .unwrap();
    assert_no_internal_key(&kcore);
    assert_eq!(kcore["items"].as_array().unwrap().len(), 3);
    assert!(kcore["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item["id"].is_object()));

    nodes
        .create_vector_index("embedding", 2, VectorMetric::Cosine)
        .unwrap();
    let hybrid = nodes
        .hybrid_search(
            serde_json::from_value::<HybridOptions>(json!({
                "field": "embedding",
                "vector": [1.0, 0.0],
                "k": 1,
                "max_depth": 2,
                "limit": 10,
            }))
            .unwrap(),
        )
        .unwrap();
    assert_no_internal_key(&hybrid);
    let items = hybrid["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    for item in items {
        assert!(item["id"].is_object(), "{item}");
        assert!(item["seed"].is_object(), "{item}");
        assert!(item["node"]["_id"].is_object(), "{item}");
    }
    assert!(items.iter().any(|item| item["seed"] == a));

    // Suppress unused warnings for edge ids in this test; they are covered by
    // the path assertions above.
    assert!(e1.is_object() && e2.is_object());
}

fn run_cypher(nodes: &nonodb_core::Collection<'_>, query: &str) -> Value {
    let options: CypherOptions = serde_json::from_value(json!({
        "query": query,
        "max_rows": 100,
        "max_operations": 100_000
    }))
    .unwrap();
    nodes
        .graph_cypher(options)
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

#[test]
fn cypher_preserves_object_id_values_and_resolves_start_end_nodes() {
    let (_dir, store, a, b, c, e1, e2) = graph_store();
    let nodes = store.collection("nodes").unwrap();

    let out = run_cypher(
        &nodes,
        "MATCH (n:Person) RETURN n._id AS id, id(n) AS node_id, n.name AS name ORDER BY name",
    );
    assert_no_internal_key(&out);
    assert_eq!(
        out["rows"],
        json!([
            {"id": a, "node_id": a, "name": "Alice"},
            {"id": b, "node_id": b, "name": "Bob"},
            {"id": c, "node_id": c, "name": "Carol"},
        ])
    );

    let out = run_cypher(
        &nodes,
        "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) \
         RETURN a._id AS a, b._id AS b, r._id AS rel, id(r) AS rel_id, \
                id(startNode(r)) AS start_id, id(endNode(r)) AS end_id, type(r) AS kind",
    );
    assert_no_internal_key(&out);
    assert_eq!(
        out["rows"],
        json!([{
            "a": a,
            "b": b,
            "rel": e1,
            "rel_id": e1,
            "start_id": a,
            "end_id": b,
            "kind": "KNOWS",
        }])
    );

    let out = run_cypher(
        &nodes,
        "MATCH p=(a:Person {name: 'Alice'})-[:KNOWS*1..2]->(b:Person) \
         RETURN b._id AS target, length(p) AS len, nodes(p) AS nodes, relationships(p) AS rels \
         ORDER BY len, target",
    );
    assert_no_internal_key(&out);
    assert_eq!(out["row_count"], 2);
    let rows = out["rows"].as_array().unwrap();
    for row in rows {
        assert!(row["target"].is_object(), "{row}");
        for node in row["nodes"].as_array().unwrap() {
            assert!(node["_id"].is_object(), "{node}");
        }
        for rel in row["rels"].as_array().unwrap() {
            assert!(rel["_id"].is_object(), "{rel}");
            assert!(rel["_start"].is_object(), "{rel}");
            assert!(rel["_end"].is_object(), "{rel}");
        }
    }
    let targets: Vec<Value> = rows.iter().map(|row| row["target"].clone()).collect();
    assert!(targets.contains(&b) && targets.contains(&c));

    let out = run_cypher(
        &nodes,
        "MATCH (a:Person {name: 'Alice'}), (c:Person {name: 'Carol'}) \
         MATCH p=shortestPath((a)-[:KNOWS*1..3]->(c)) RETURN length(p) AS len",
    );
    assert_eq!(out["row_count"], 1);
    assert_eq!(out["rows"][0]["len"], 1 + 1);

    let out = run_cypher(
        &nodes,
        "CALL gds.pagerank.stream() YIELD nodeId, score \
         RETURN nodeId, score ORDER BY nodeId",
    );
    assert_no_internal_key(&out);
    assert_eq!(out["row_count"], 3);
    let yielded: Vec<Value> = out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["nodeId"].clone())
        .collect();
    for id in [&a, &b, &c] {
        assert!(yielded.contains(id), "missing {id} in {yielded:?}");
    }

    let out = run_cypher(
        &nodes,
        "CALL gds.connectedcomponents.stream() YIELD nodeId, componentId \
         RETURN nodeId, componentId",
    );
    assert_no_internal_key(&out);
    assert_eq!(out["row_count"], 3);
    assert!(out["rows"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["nodeId"].is_object()));

    let _ = (e2, assert_no_internal_key(&e1));
}

#[test]
fn weighted_shortest_path_errors_use_visible_edge_ids() {
    let dir = TempDir::new().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let nodes = store
        .create_collection("nodes", CollectionProfile::Standard)
        .unwrap();
    let edges = store
        .create_collection("edges", CollectionProfile::Standard)
        .unwrap();
    let (a, b, c) = (oid(1), oid(2), oid(3));
    let missing_weight = oid(0x21);
    let invalid_weight = oid(0x22);
    let def: GraphDef = serde_json::from_value(json!({
        "node_collection": "nodes",
        "edge_collection": "edges"
    }))
    .unwrap();
    nodes.set_graph(def).unwrap();
    for id in [&a, &b, &c] {
        nodes
            .insert_one(json!({"_id": id.clone(), "name": id["$oid"]}))
            .unwrap();
    }
    edges
        .insert_one(json!({
            "_id": missing_weight.clone(),
            "from": a.clone(),
            "to": b.clone(),
            "label": "KNOWS",
        }))
        .unwrap();
    edges
        .insert_one(json!({
            "_id": invalid_weight.clone(),
            "from": b.clone(),
            "to": c.clone(),
            "label": "KNOWS",
            "weight": -1.0,
        }))
        .unwrap();

    let error = nodes
        .graph_shortest_path(
            serde_json::from_value(json!({
                "start": a,
                "target": b,
                "max_depth": 4,
                "weighted": true,
            }))
            .unwrap(),
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("has no numeric weight"), "{error}");
    assert!(
        error.contains(&missing_weight.to_string()),
        "error must name the caller-visible edge id: {error}"
    );
    assert_no_internal_key_text(&error);

    let error = nodes
        .graph_shortest_path(
            serde_json::from_value(json!({
                "start": b,
                "target": c,
                "max_depth": 4,
                "weighted": true,
            }))
            .unwrap(),
        )
        .unwrap_err()
        .to_string();
    assert!(error.contains("has invalid weight"), "{error}");
    assert!(
        error.contains(&invalid_weight.to_string()),
        "error must name the caller-visible edge id: {error}"
    );
    assert_no_internal_key_text(&error);
}
