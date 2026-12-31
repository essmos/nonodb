//! Compatibility subset for Atlas-style `$search`, `$searchMeta`, and
//! `$vectorSearch` aggregation stages.
//!
//! This is intentionally a small translation layer over the native search
//! primitives, not an Atlas Search implementation. Unsupported operators fail
//! loudly instead of silently changing semantics.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use crate::{Collection, Error, FindQuery, Result, SearchAllRequest, SearchMode};

const DEFAULT_LIMIT: usize = 10;
const MAX_LIMIT: usize = 1000;
const RRF_K: usize = 60;

pub(crate) fn search_stage_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
    limit: usize,
) -> Result<Vec<Value>> {
    let want = limit.clamp(1, MAX_LIMIT);
    let mut docs = eval_search(collection, rtxn, spec, &Value::Null, want)?;
    docs.sort_by(|a, b| {
        score_of(b)
            .total_cmp(&score_of(a))
            .then_with(|| id_of(a).cmp(&id_of(b)))
    });
    docs.truncate(want);
    Ok(docs)
}

/// Facet definition accepted by `$searchMeta`.
#[derive(Clone, Debug)]
pub(crate) struct MetaFacet {
    pub name: String,
    pub path: String,
    pub kind: MetaFacetKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetaFacetKind {
    String,
    Number,
}

/// Exact match inventory for one collection's `$searchMeta` request.
#[derive(Clone, Debug, Default)]
pub(crate) struct SearchMetaScan {
    /// Number of matching documents. Exact for the whole index, not a
    /// `limit(1000)` lower bound.
    pub total: usize,
    /// `facet name -> (canonical bucket key -> (bucket value, count))`.
    pub facets: BTreeMap<String, BTreeMap<String, (Value, u64)>>,
}

impl SearchMetaScan {
    pub(crate) fn merge(&mut self, other: SearchMetaScan) {
        self.total = self.total.saturating_add(other.total);
        for (name, buckets) in other.facets {
            let target = self.facets.entry(name).or_default();
            for (key, (value, count)) in buckets {
                target
                    .entry(key)
                    .and_modify(|(_, current)| *current += count)
                    .or_insert((value, count));
            }
        }
    }

    pub(crate) fn facets_json(&self) -> Value {
        let mut out = Map::new();
        for (name, buckets) in &self.facets {
            let mut rows: Vec<(&Value, u64)> = buckets.values().map(|(v, c)| (v, *c)).collect();
            rows.sort_by(|a, b| {
                b.1.cmp(&a.1)
                    .then_with(|| canonical_key(a.0).cmp(&canonical_key(b.0)))
            });
            out.insert(
                name.clone(),
                json!({
                    "buckets": rows
                        .into_iter()
                        .map(|(value, count)| json!({"_id": value, "count": count}))
                        .collect::<Vec<_>>()
                }),
            );
        }
        Value::Object(out)
    }

    pub(crate) fn to_value(&self) -> Value {
        json!({
            "count": {"total": self.total},
            "meta": {"count": {"total": self.total}, "capped": false},
            "facets": self.facets_json(),
        })
    }
}

/// Parses the optional `facets` object of `$searchMeta`.
///
/// Supported: `{"<name>": {"type": "string"|"number", "path": "<field>"}}`.
/// Anything else is rejected instead of silently returning no buckets.
pub(crate) fn parse_meta_facets(spec: &Map<String, Value>) -> Result<Vec<MetaFacet>> {
    let Some(facets) = spec.get("facets") else {
        return Ok(Vec::new());
    };
    let facets = facets
        .as_object()
        .ok_or_else(|| Error::Query("$searchMeta facets must be an object".into()))?;
    let mut out = Vec::with_capacity(facets.len());
    for (name, definition) in facets {
        let definition = definition
            .as_object()
            .ok_or_else(|| Error::Query(format!("$searchMeta facet `{name}` must be an object")))?;
        let path = definition
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Query(format!("$searchMeta facet `{name}` requires `path`")))?;
        let kind = match definition.get("type").and_then(Value::as_str) {
            Some("string") => MetaFacetKind::String,
            Some("number") => MetaFacetKind::Number,
            Some(other) => {
                return Err(Error::Query(format!(
                    "$searchMeta facet `{name}` type `{other}` is not supported (string, number)"
                )))
            }
            None => {
                return Err(Error::Query(format!(
                    "$searchMeta facet `{name}` requires `type`"
                )))
            }
        };
        out.push(MetaFacet {
            name: name.clone(),
            path: path.to_string(),
            kind,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// Exact `$searchMeta` scan for one collection.
///
/// The match ids come from the index itself (or a streaming filter scan when
/// the operator is not a text operator), so the count is exact beyond the
/// 1000-row page cap and facets cover every matching document. The scan is
/// bounded by [`crate::MAX_SEARCH_MATCH_SCAN`]; above that the collection API
/// returns a typed error instead of a partial count.
pub(crate) fn search_meta_scan_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
) -> Result<SearchMetaScan> {
    let spec = spec
        .as_object()
        .ok_or_else(|| Error::Query("$searchMeta requires an object".into()))?;
    let search = spec
        .get("search")
        .or_else(|| spec.get("$search"))
        .ok_or_else(|| Error::Query("$searchMeta requires a `search` object".into()))?;
    let facets = parse_meta_facets(spec)?;
    let ids = meta_match_ids_in(collection, rtxn, search, &Value::Null)?;
    let mut buckets: BTreeMap<String, BTreeMap<String, (Value, u64)>> = BTreeMap::new();
    if !facets.is_empty() {
        for id in &ids {
            let Some(doc) = collection.document_in(rtxn, id)? else {
                continue;
            };
            for facet in &facets {
                let Some(bucket) = facet_bucket_value(&doc, &facet.path, facet.kind) else {
                    continue;
                };
                let key = canonical_key(&bucket);
                buckets
                    .entry(facet.name.clone())
                    .or_default()
                    .entry(key)
                    .and_modify(|(_, count)| *count += 1)
                    .or_insert((bucket, 1));
            }
        }
    }
    Ok(SearchMetaScan {
        total: ids.len(),
        facets: buckets,
    })
}

/// Document path used by a facet, restricted to the supported scalar types.
fn facet_bucket_value(doc: &Value, path: &str, kind: MetaFacetKind) -> Option<Value> {
    let value = crate::index::field_value(doc, path)?;
    match kind {
        MetaFacetKind::String => value.as_str().map(|text| json!(text)),
        MetaFacetKind::Number => crate::numeric::as_f64(value).map(|number| json!(number)),
    }
}

fn canonical_key(value: &Value) -> String {
    value.to_string()
}

/// Every matching `_id`, exactly, for one `$search` operator tree.
fn meta_match_ids_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
    filter: &Value,
) -> Result<Vec<String>> {
    let object = spec
        .as_object()
        .ok_or_else(|| Error::Query("$search requires an object".into()))?;
    let mut operators: Vec<(&String, &Value)> = object
        .iter()
        .filter(|(name, _)| name.as_str() != "index")
        .collect();
    if operators.is_empty() {
        return Err(Error::Query("$search has no operator".into()));
    }
    if operators.len() > 1 {
        return Err(Error::Query(
            "$search supports one top-level operator; use compound".into(),
        ));
    }
    let (name, arg) = operators.pop().expect("one operator");
    match name.as_str() {
        "text" | "phrase" => {
            let plan = text_query_plan(arg, name == "phrase")?;
            let mut ids: BTreeSet<String> = BTreeSet::new();
            match plan {
                TextQueryPlan::Lexical { query, fields } => {
                    for field in fields {
                        ids.extend(collection.search_match_ids_in(rtxn, &field, &query, filter)?);
                    }
                }
                TextQueryPlan::Fuzzy {
                    query,
                    fields,
                    max_distance,
                } => {
                    for field in fields {
                        let hits = collection.fuzzy_query_ids_in(
                            rtxn,
                            &field,
                            &query,
                            max_distance,
                            filter,
                        )?;
                        ids.extend(hits);
                    }
                }
            }
            Ok(ids.into_iter().collect())
        }
        "equals" | "range" => {
            let combined = field_filter_plan(arg, filter, name == "range")?;
            collection.filter_match_ids_in(rtxn, &combined)
        }
        "compound" => meta_compound_ids_in(collection, rtxn, arg, filter),
        other => Err(Error::Query(format!(
            "unsupported $search operator `{other}`"
        ))),
    }
}

fn meta_compound_ids_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    arg: &Value,
    filter: &Value,
) -> Result<Vec<String>> {
    let object = arg
        .as_object()
        .ok_or_else(|| Error::Query("$search compound requires an object".into()))?;
    for key in object.keys() {
        if !matches!(key.as_str(), "must" | "should" | "mustNot" | "filter") {
            return Err(Error::Query(format!(
                "unsupported $search compound clause `{key}`"
            )));
        }
    }
    let must = clauses(object.get("must"))?;
    let should = clauses(object.get("should"))?;
    let must_not = clauses(object.get("mustNot"))?;
    let filters = clauses(object.get("filter"))?;
    if must.is_empty() && should.is_empty() && filters.is_empty() {
        return Err(Error::Query(
            "$search compound requires must, should, or filter".into(),
        ));
    }
    let mut selected: Option<BTreeSet<String>> = None;
    if !must.is_empty() {
        let mut intersection: Option<BTreeSet<String>> = None;
        for clause in &must {
            let ids: BTreeSet<String> = meta_match_ids_in(collection, rtxn, clause, filter)?
                .into_iter()
                .collect();
            intersection = Some(match intersection {
                Some(current) => current.intersection(&ids).cloned().collect(),
                None => ids,
            });
        }
        selected = intersection;
    }
    if !should.is_empty() {
        let mut union = selected.take().unwrap_or_default();
        for clause in &should {
            union.extend(meta_match_ids_in(collection, rtxn, clause, filter)?);
        }
        selected = Some(union);
    }
    if !filters.is_empty() {
        for clause in &filters {
            let ids: BTreeSet<String> = meta_match_ids_in(collection, rtxn, clause, filter)?
                .into_iter()
                .collect();
            selected = Some(match selected {
                Some(current) => current.intersection(&ids).cloned().collect(),
                None => ids,
            });
        }
    }
    let mut selected = selected.unwrap_or_default();
    for clause in &must_not {
        for id in meta_match_ids_in(collection, rtxn, clause, filter)? {
            selected.remove(&id);
        }
    }
    Ok(selected.into_iter().collect())
}

pub(crate) fn search_meta_stage_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
) -> Result<Value> {
    Ok(search_meta_scan_in(collection, rtxn, spec)?.to_value())
}

pub(crate) fn vector_search_stage_in(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
) -> Result<Vec<Value>> {
    let spec = spec
        .as_object()
        .ok_or_else(|| Error::Query("$vectorSearch requires an object".into()))?;
    let path = spec
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Query("$vectorSearch requires `path`".into()))?;
    let vector = spec
        .get("queryVector")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::Query("$vectorSearch requires `queryVector`".into()))?
        .iter()
        .map(|value| {
            crate::numeric::as_f64(value)
                .map(|number| number as f32)
                .ok_or_else(|| Error::Query("$vectorSearch queryVector must be numeric".into()))
        })
        .collect::<Result<Vec<_>>>()?;
    let limit = spec
        .get("limit")
        .and_then(as_usize)
        .unwrap_or(DEFAULT_LIMIT)
        .min(MAX_LIMIT);
    let num_candidates = spec
        .get("numCandidates")
        .and_then(as_usize)
        .unwrap_or(limit);
    if num_candidates < limit {
        return Err(Error::Query(
            "$vectorSearch numCandidates must be >= limit".into(),
        ));
    }
    let filter = spec.get("filter").cloned().unwrap_or(Value::Null);
    let mut docs = collection.vector_search_in(rtxn, path, &vector, &filter, 0, Some(limit))?;
    for doc in &mut docs {
        let distance = doc.get("_distance").and_then(Value::as_f64).unwrap_or(0.0);
        let score = 1.0 / (1.0 + distance.abs());
        if let Some(object) = doc.as_object_mut() {
            object.insert("vectorSearchScore".to_string(), json!(score));
        }
    }
    Ok(docs)
}

fn eval_search(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    spec: &Value,
    filter: &Value,
    limit: usize,
) -> Result<Vec<Value>> {
    let object = spec
        .as_object()
        .ok_or_else(|| Error::Query("$search requires an object".into()))?;
    let mut operators: Vec<(&String, &Value)> = object
        .iter()
        .filter(|(name, _)| name.as_str() != "index")
        .collect();
    if operators.is_empty() {
        return Err(Error::Query("$search has no operator".into()));
    }
    if operators.len() > 1 {
        return Err(Error::Query(
            "$search supports one top-level operator; use compound".into(),
        ));
    }
    let (name, arg) = operators.pop().expect("one operator");
    match name.as_str() {
        "text" => text_search(collection, rtxn, arg, filter, limit, false),
        "phrase" => text_search(collection, rtxn, arg, filter, limit, true),
        "equals" => field_filter(collection, rtxn, arg, filter, limit, false),
        "range" => field_filter(collection, rtxn, arg, filter, limit, true),
        "compound" => compound_search(collection, rtxn, arg, filter, limit),
        other => Err(Error::Query(format!(
            "unsupported $search operator `{other}`"
        ))),
    }
}

/// Parsed `$search text`/`$search phrase` operator, shared by the document
/// path and the exact count/facet scan.
enum TextQueryPlan {
    Lexical {
        query: String,
        fields: Vec<String>,
    },
    Fuzzy {
        query: String,
        fields: Vec<String>,
        max_distance: usize,
    },
}

fn text_query_plan(arg: &Value, phrase: bool) -> Result<TextQueryPlan> {
    let object = arg
        .as_object()
        .ok_or_else(|| Error::Query("$search text requires an object".into()))?;
    let query = object
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Query("$search text requires `query`".into()))?;
    let fields = parse_paths(object.get("path"))?;
    let fuzzy = object.get("fuzzy");
    if phrase && fuzzy.is_some() {
        return Err(Error::Query(
            "$search phrase does not support fuzzy options".into(),
        ));
    }
    let query = if phrase {
        format!("\"{}\"", query.replace('"', "\\\""))
    } else {
        query.to_string()
    };
    if let Some(fuzzy) = fuzzy {
        let fuzzy = fuzzy
            .as_object()
            .ok_or_else(|| Error::Query("$search text.fuzzy requires an object".into()))?;
        if fuzzy
            .get("prefixLength")
            .and_then(as_usize)
            .is_some_and(|value| value > 0)
        {
            return Err(Error::Query(
                "$search text.fuzzy.prefixLength is not supported".into(),
            ));
        }
        let edits = fuzzy.get("maxEdits").and_then(as_usize).unwrap_or(2);
        return Ok(TextQueryPlan::Fuzzy {
            query,
            fields,
            max_distance: edits.min(10),
        });
    }
    Ok(TextQueryPlan::Lexical { query, fields })
}

fn text_search(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    arg: &Value,
    filter: &Value,
    limit: usize,
    phrase: bool,
) -> Result<Vec<Value>> {
    let (mode, query, fields, max_distance) = match text_query_plan(arg, phrase)? {
        TextQueryPlan::Lexical { query, fields } => (SearchMode::Lexical, query, fields, None),
        TextQueryPlan::Fuzzy {
            query,
            fields,
            max_distance,
        } => (SearchMode::Fuzzy, query, fields, Some(max_distance)),
    };
    let out = collection.search_all_in(
        rtxn,
        &SearchAllRequest {
            coll: collection.name().to_string(),
            mode,
            query: Some(query),
            fields,
            vector: None,
            vector_field: None,
            filter: filter.clone(),
            skip: 0,
            limit: Some(limit),
            max_distance,
            rrf_k: Some(RRF_K),
        },
    )?;
    Ok(out.results)
}

/// Parsed `$search equals`/`$search range` predicate as a plain filter.
fn field_filter_plan(arg: &Value, filter: &Value, range: bool) -> Result<Value> {
    let object = arg
        .as_object()
        .ok_or_else(|| Error::Query("$search filter requires an object".into()))?;
    let path = object
        .get("path")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Query("$search filter requires `path`".into()))?;
    let condition = if range {
        let mut condition = Map::new();
        for (key, value) in object {
            if matches!(key.as_str(), "path" | "score") {
                continue;
            }
            if !matches!(key.as_str(), "gt" | "gte" | "lt" | "lte") {
                return Err(Error::Query(format!(
                    "unsupported $search range comparison `{key}`"
                )));
            }
            condition.insert(format!("${key}"), value.clone());
        }
        if condition.is_empty() {
            return Err(Error::Query("$search range requires gt/gte/lt/lte".into()));
        }
        Value::Object(condition)
    } else {
        let value = object
            .get("value")
            .ok_or_else(|| Error::Query("$search equals requires `value`".into()))?;
        value.clone()
    };
    let mut field_filter = Map::new();
    field_filter.insert(path.to_string(), condition);
    combine_filters(filter, &Value::Object(field_filter))
}

fn field_filter(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    arg: &Value,
    filter: &Value,
    limit: usize,
    range: bool,
) -> Result<Vec<Value>> {
    let combined = field_filter_plan(arg, filter, range)?;
    let mut docs = collection.find_in(
        rtxn,
        &FindQuery {
            filter: combined,
            limit: Some(limit.min(MAX_LIMIT)),
            ..Default::default()
        },
    )?;
    for doc in &mut docs {
        if let Some(object) = doc.as_object_mut() {
            object.insert("_score".to_string(), json!(1.0));
        }
    }
    Ok(docs)
}

fn compound_search(
    collection: &Collection<'_>,
    rtxn: &crate::heed::RoTxn<'_>,
    arg: &Value,
    filter: &Value,
    limit: usize,
) -> Result<Vec<Value>> {
    let object = arg
        .as_object()
        .ok_or_else(|| Error::Query("$search compound requires an object".into()))?;
    for key in object.keys() {
        if !matches!(key.as_str(), "must" | "should" | "mustNot" | "filter") {
            return Err(Error::Query(format!(
                "unsupported $search compound clause `{key}`"
            )));
        }
    }
    let must = clauses(object.get("must"))?;
    let should = clauses(object.get("should"))?;
    let must_not = clauses(object.get("mustNot"))?;
    let filters = clauses(object.get("filter"))?;

    if must.is_empty() && should.is_empty() && filters.is_empty() {
        return Err(Error::Query(
            "$search compound requires must, should, or filter".into(),
        ));
    }

    let mut scores: BTreeMap<String, (Value, f64)> = BTreeMap::new();
    if !must.is_empty() {
        let mut intersection: Option<BTreeSet<String>> = None;
        for clause in &must {
            let docs = eval_search(collection, rtxn, clause, filter, limit)?;
            let ids: BTreeSet<String> = docs.iter().map(id_of).collect();
            intersection = Some(match intersection {
                Some(current) => current.intersection(&ids).cloned().collect(),
                None => ids,
            });
            for (rank, doc) in docs.into_iter().enumerate() {
                let id = id_of(&doc);
                let entry = scores.entry(id).or_insert((doc, 0.0));
                entry.1 += 1.0 / (RRF_K as f64 + rank as f64 + 1.0);
            }
        }
        let allowed = intersection.unwrap_or_default();
        scores.retain(|id, _| allowed.contains(id));
    }

    if !should.is_empty() {
        for clause in &should {
            let docs = eval_search(collection, rtxn, clause, filter, limit)?;
            for (rank, doc) in docs.into_iter().enumerate() {
                let id = id_of(&doc);
                let entry = scores.entry(id).or_insert((doc, 0.0));
                entry.1 += 1.0 / (RRF_K as f64 + rank as f64 + 1.0);
            }
        }
    }

    if !filters.is_empty() {
        let mut allowed: Option<BTreeSet<String>> = None;
        for clause in &filters {
            let docs = eval_search(collection, rtxn, clause, filter, limit)?;
            let ids: BTreeSet<String> = docs.iter().map(id_of).collect();
            allowed = Some(match allowed {
                Some(current) => current.intersection(&ids).cloned().collect(),
                None => ids,
            });
            for doc in docs {
                let id = id_of(&doc);
                scores.entry(id).or_insert((doc, 0.0));
            }
        }
        let allowed = allowed.unwrap_or_default();
        scores.retain(|id, _| allowed.contains(id));
    }

    if !must_not.is_empty() {
        let mut excluded = BTreeSet::new();
        for clause in &must_not {
            let docs = eval_search(collection, rtxn, clause, filter, limit)?;
            excluded.extend(docs.iter().map(id_of));
        }
        scores.retain(|id, _| !excluded.contains(id));
    }

    let mut out: Vec<Value> = scores
        .into_iter()
        .map(|(_id, (mut doc, score))| {
            if let Some(object) = doc.as_object_mut() {
                object.insert("_score".to_string(), json!(score));
            }
            doc
        })
        .collect();
    out.sort_by(|a, b| {
        score_of(b)
            .total_cmp(&score_of(a))
            .then_with(|| id_of(a).cmp(&id_of(b)))
    });
    out.truncate(limit);
    Ok(out)
}

fn clauses(value: Option<&Value>) -> Result<Vec<&Value>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    match value {
        Value::Object(_) => Ok(vec![value]),
        Value::Array(items) => Ok(items.iter().collect()),
        _ => Err(Error::Query(
            "$search compound clauses must be objects or arrays".into(),
        )),
    }
}

fn parse_paths(value: Option<&Value>) -> Result<Vec<String>> {
    let Some(value) = value else {
        return Err(Error::Query("$search text requires `path`".into()));
    };
    match value {
        Value::String(path) => Ok(vec![path.clone()]),
        Value::Array(paths) => paths
            .iter()
            .map(|path| {
                path.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| Error::Query("$search path entries must be strings".into()))
            })
            .collect(),
        _ => Err(Error::Query(
            "$search path must be a string or array of strings".into(),
        )),
    }
}

fn combine_filters(left: &Value, right: &Value) -> Result<Value> {
    let left_empty = left.is_null() || left.as_object().is_some_and(Map::is_empty);
    let right_empty = right.is_null() || right.as_object().is_some_and(Map::is_empty);
    Ok(if left_empty {
        right.clone()
    } else if right_empty {
        left.clone()
    } else {
        json!({"$and": [left, right]})
    })
}

fn as_usize(value: &Value) -> Option<usize> {
    let number = crate::numeric::as_f64(value)?;
    if number.is_finite() && number >= 0.0 {
        Some(number as usize)
    } else {
        None
    }
}

fn id_of(doc: &Value) -> String {
    let Some(id) = doc.get("_id") else {
        return String::new();
    };
    crate::id::key_from_value(id).unwrap_or_else(|| id.to_string())
}

fn score_of(doc: &Value) -> f64 {
    doc.get("_score").and_then(Value::as_f64).unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    fn setup() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    #[test]
    fn compound_text_and_filter() {
        let (_dir, store) = setup();
        let c = store.collection("products").unwrap();
        c.insert_one(json!({"_id": "a", "title": "coffee beans", "status": "active"}))
            .unwrap();
        c.insert_one(json!({"_id": "b", "title": "coffee grinder", "status": "hidden"}))
            .unwrap();
        c.create_text_index("title").unwrap();
        let rtxn = c.read_txn().unwrap();
        let docs = search_stage_in(
            &c,
            &rtxn,
            &json!({"compound": {
                "must": {"text": {"query": "coffee", "path": "title"}},
                "filter": {"equals": {"path": "status", "value": "active"}}
            }}),
            10,
        )
        .unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["_id"], "a");
        rtxn.commit().unwrap();
    }

    #[test]
    fn aggregation_search_and_meta_stages() {
        let (_dir, store) = setup();
        let c = store.collection("products").unwrap();
        c.insert_one(json!({"_id": "a", "title": "coffee beans", "status": "active"}))
            .unwrap();
        c.insert_one(json!({"_id": "b", "title": "coffee grinder", "status": "active"}))
            .unwrap();
        c.insert_one(json!({"_id": "c", "title": "tea", "status": "active"}))
            .unwrap();
        c.create_text_index("title").unwrap();

        let docs = c
            .aggregate(&[
                json!({"$search": {"text": {"query": "coffee", "path": "title"}}}),
                json!({"$limit": 1}),
                json!({"$project": {"_id": 1, "_score": 1}}),
            ])
            .unwrap();
        assert_eq!(docs.len(), 1);
        assert!(docs[0]["_score"].as_f64().unwrap() > 0.0);

        let meta = c
            .aggregate(&[json!({"$searchMeta": {
                "search": {"text": {"query": "coffee", "path": "title"}}
            }})])
            .unwrap();
        assert_eq!(meta[0]["count"]["total"], 2);
    }

    #[test]
    fn aggregation_vector_search_stage() {
        let (_dir, store) = setup();
        let c = store.collection("vectors").unwrap();
        c.insert_one(json!({"_id": "a", "v": [1.0, 0.0]})).unwrap();
        c.insert_one(json!({"_id": "b", "v": [0.0, 1.0]})).unwrap();
        c.create_vector_index("v", 2, crate::VectorMetric::Cosine)
            .unwrap();
        let docs = c
            .aggregate(&[json!({"$vectorSearch": {
                "path": "v",
                "queryVector": [1.0, 0.0],
                "limit": 1,
                "numCandidates": 10
            }})])
            .unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["_id"], "a");
        assert!(docs[0]["vectorSearchScore"].as_f64().unwrap() > 0.0);
    }

    #[test]
    fn fuzzy_max_edits_zero_is_exact() {
        let (_dir, store) = setup();
        let c = store.collection("products").unwrap();
        c.insert_one(json!({"_id": "a", "title": "coffee beans"}))
            .unwrap();
        c.create_fuzzy_index("title").unwrap();
        let rtxn = c.read_txn().unwrap();
        let docs = search_stage_in(
            &c,
            &rtxn,
            &json!({"text": {
                "query": "cofee",
                "path": "title",
                "fuzzy": {"maxEdits": 0}
            }}),
            10,
        )
        .unwrap();
        assert!(docs.is_empty(), "{docs:?}");
        rtxn.commit().unwrap();
    }

    #[test]
    fn compound_keeps_mixed_string_and_object_id_documents_distinct() {
        let (_dir, store) = setup();
        let c = store.collection("products").unwrap();
        let oid_a = json!({"$oid": "64b64c000000000000000001"});
        let oid_b = json!({"$oid": "64b64c000000000000000002"});
        for (id, title, status) in [
            (oid_a.clone(), "coffee beans", "active"),
            (oid_b.clone(), "coffee grinder", "active"),
            (json!("str-1"), "coffee maker", "active"),
            (json!("str-2"), "coffee filter", "hidden"),
        ] {
            c.insert_one(json!({"_id": id, "title": title, "status": status}))
                .unwrap();
        }
        c.create_text_index("title").unwrap();
        let rtxn = c.read_txn().unwrap();
        let docs = search_stage_in(
            &c,
            &rtxn,
            &json!({"compound": {
                "must": {"text": {"query": "coffee", "path": "title"}},
                "filter": {"equals": {"path": "status", "value": "active"}}
            }}),
            10,
        )
        .unwrap();
        rtxn.commit().unwrap();
        assert_eq!(docs.len(), 3, "{docs:?}");
        let mut returned: Vec<Value> = docs.iter().map(|doc| doc["_id"].clone()).collect();
        returned.sort_by_key(|a| a.to_string());
        let mut expected = vec![oid_a, oid_b, json!("str-1")];
        expected.sort_by_key(|a| a.to_string());
        assert_eq!(returned, expected);
        assert!(docs.iter().all(|doc| doc["_score"].as_f64().is_some()));
    }

    #[test]
    fn unsupported_operator_is_rejected() {
        let (_dir, store) = setup();
        let c = store.collection("products").unwrap();
        let rtxn = c.read_txn().unwrap();
        let err = search_stage_in(&c, &rtxn, &json!({"autocomplete": {}}), 10).unwrap_err();
        assert!(err.to_string().contains("unsupported $search operator"));
        rtxn.commit().unwrap();
    }

    #[test]
    fn vector_stage_returns_score() {
        let (_dir, store) = setup();
        let c = store.collection("vectors").unwrap();
        c.insert_one(json!({"_id": "a", "v": [1.0, 0.0]})).unwrap();
        c.insert_one(json!({"_id": "b", "v": [0.0, 1.0]})).unwrap();
        c.create_vector_index("v", 2, crate::VectorMetric::Cosine)
            .unwrap();
        let rtxn = c.read_txn().unwrap();
        let docs = vector_search_stage_in(
            &c,
            &rtxn,
            &json!({"path": "v", "queryVector": [1.0, 0.0], "limit": 1}),
        )
        .unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["_id"], "a");
        assert!(docs[0]["vectorSearchScore"].as_f64().unwrap() > 0.0);
        rtxn.commit().unwrap();
    }
}
