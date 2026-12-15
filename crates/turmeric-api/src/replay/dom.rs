use super::ReplayInspectParams;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Tree {
    root: Option<i64>,
    nodes: BTreeMap<i64, Node>,
    pub partial: bool,
    work: usize,
}
struct Node {
    parent: Option<i64>,
    children: Vec<i64>,
    tag: String,
    text: String,
    attrs: BTreeMap<String, String>,
}
fn clean(v: &str) -> String {
    if v.to_ascii_lowercase().contains("data:") {
        return String::new();
    }
    crate::workspace_http::scrub_pii(&v.chars().take(256).collect::<String>()).0
}
fn escape(v: &str) -> String {
    v.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
fn attrs(n: &mut Node, v: &Value) {
    for (k, v) in v.as_object().into_iter().flatten() {
        if k == "value" {
            n.attrs.insert(
                "data-masked-length".into(),
                v.as_str().unwrap_or_default().chars().count().to_string(),
            );
            continue;
        }
        if !(matches!(
            k.as_str(),
            "id" | "class"
                | "role"
                | "disabled"
                | "hidden"
                | "data-testid"
                | "data-state"
                | "data-slot"
                | "href"
                | "type"
                | "name"
                | "placeholder"
        ) || k.starts_with("aria-")
            && k.len() < 48
            && k.bytes().all(|c| c.is_ascii_alphabetic() || c == b'-'))
        {
            continue;
        }
        if v.is_null() {
            n.attrs.remove(k);
        } else if let Some(s) = v.as_str() {
            let val = if k == "href" {
                s.split(['?', '#']).next().unwrap_or_default()
            } else {
                s
            };
            n.attrs.insert(k.clone(), clean(val));
        }
    }
}
impl Tree {
    pub fn reset(&mut self, root: &Value) {
        self.nodes.clear();
        self.partial = false;
        self.root = self.insert(root, None, 0);
    }
    fn insert(&mut self, v: &Value, parent: Option<i64>, depth: usize) -> Option<i64> {
        if depth > 80 || self.nodes.len() >= 50000 || self.work >= 100000 {
            self.partial = true;
            return None;
        }
        self.work += 1;
        let id = v["id"].as_i64()?;
        let tag = v["tagName"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if matches!(
            tag.as_str(),
            "script" | "style" | "link" | "noscript" | "svg" | "path"
        ) || tag.len() > 64
            || !tag.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
        {
            return None;
        }
        let mut n = Node {
            parent,
            tag,
            text: if v["type"] == 3 {
                clean(v["textContent"].as_str().unwrap_or_default())
            } else {
                String::new()
            },
            attrs: BTreeMap::new(),
            children: vec![],
        };
        attrs(&mut n, &v["attributes"]);
        for child in v["childNodes"].as_array().into_iter().flatten() {
            if let Some(c) = self.insert(child, Some(id), depth + 1) {
                n.children.push(c);
            }
        }
        self.nodes.insert(id, n);
        Some(id)
    }
    pub fn apply(&mut self, ts: i64, data: &Value, push: &mut impl FnMut(Value)) {
        for kind in ["removes", "adds", "attributes", "texts"] {
            for op in data[kind].as_array().into_iter().flatten() {
                if self.work >= 100000 {
                    self.partial = true;
                    return;
                }
                self.work += 1;
                let Some(id) = op["id"].as_i64().or(op["node"]["id"].as_i64()) else {
                    continue;
                };
                let parent = op["parentId"].as_i64();
                match kind {
                    "adds" => {
                        if self.insert(&op["node"], parent, 0).is_none() {
                            continue;
                        }
                        if let Some(p) = parent.and_then(|p| self.nodes.get_mut(&p)) {
                            let pos = op["nextId"]
                                .as_i64()
                                .and_then(|next| p.children.iter().position(|&c| c == next))
                                .unwrap_or(p.children.len());
                            p.children.insert(pos, id)
                        } else {
                            self.partial = true
                        }
                        let mut snippet = String::new();
                        self.write(id, 4, 384, &mut snippet);
                        push(json!({"ts":ts,"kind":"dom_add","node_id":id,"html":snippet}))
                    }
                    "removes" => {
                        if let Some(p) = parent.and_then(|p| self.nodes.get_mut(&p)) {
                            p.children.retain(|&c| c != id)
                        }
                        let mut pending = vec![id];
                        while let Some(child) = pending.pop() {
                            if let Some(n) = self.nodes.remove(&child) {
                                pending.extend(n.children)
                            }
                        }
                        push(json!({"ts":ts,"kind":"dom_remove","node_id":id}))
                    }
                    _ => {
                        if let Some(n) = self.nodes.get_mut(&id) {
                            if kind == "texts" {
                                n.text = clean(op["value"].as_str().unwrap_or_default())
                            } else {
                                let old = n.attrs.clone();
                                attrs(n, &op["attributes"]);
                                if old != n.attrs {
                                    push(
                                        json!({"ts":ts,"kind":"dom_state","node_id":id,"before":old,"after":n.attrs}),
                                    )
                                }
                            }
                        } else {
                            self.partial = true;
                            if kind == "attributes" {
                                let mut n = Node {
                                    tag: String::new(),
                                    text: String::new(),
                                    parent: None,
                                    children: vec![],
                                    attrs: BTreeMap::new(),
                                };
                                attrs(&mut n, &op["attributes"]);
                                push(
                                    json!({"ts":ts,"kind":"dom_state","node_id":id,"after":n.attrs}),
                                )
                            }
                        }
                    }
                }
            }
        }
    }
    fn write(&self, id: i64, depth: usize, limit: usize, out: &mut String) {
        let Some(n) = self.nodes.get(&id) else { return };
        if out.len() >= limit {
            return;
        }
        if !n.tag.is_empty() {
            out.push_str(&format!("<{} data-node-id=\"{id}\"", n.tag));
            for (k, v) in &n.attrs {
                out.push_str(&format!(" {k}=\"{}\"", escape(v)))
            }
            out.push('>')
        }
        out.push_str(&escape(&n.text));
        if depth > 0 {
            for &child in &n.children {
                if out.len() >= limit {
                    break;
                }
                self.write(child, depth - 1, limit, out)
            }
        }
        if !n.tag.is_empty() {
            out.push_str(&format!("</{}>", n.tag))
        }
        out.truncate(out.floor_char_boundary(limit));
    }
    pub fn html(&self, p: &ReplayInspectParams, limit: usize) -> Value {
        if self.root.is_none() {
            return Value::Null;
        }
        let mut id = if let Some(id) = p.node_id {
            Some(id)
        } else if p.selector.is_some() || p.search_text.is_some() {
            self.nodes
                .iter()
                .find(|(_, n)| {
                    p.search_text.as_ref().is_none_or(|t| n.text.contains(t))
                        && p.selector
                            .as_ref()
                            .is_none_or(|s| matches_selector(n, s.trim()))
                })
                .map(|(&id, _)| id)
        } else {
            self.root
        };
        for _ in 0..p.ancestor_levels.min(10) {
            id = id.and_then(|i| self.nodes.get(&i)?.parent).or(id)
        }
        let Some(id) = id.filter(|i| self.nodes.contains_key(i)) else {
            return Value::Null;
        };
        let mut html = String::new();
        self.write(id, p.max_depth.min(64), limit, &mut html);
        Value::String(html)
    }
}
fn matches_selector(n: &Node, selector: &str) -> bool {
    if selector.is_empty() {
        return true;
    }
    if let Some(inner) = selector.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        return if let Some((k, raw)) = inner.split_once('=') {
            let expected = raw.trim().trim_matches('"').trim_matches('\'');
            n.attrs.get(k.trim()).is_some_and(|v| v == expected)
        } else {
            n.attrs.contains_key(inner.trim())
        };
    }
    if let Some(id) = selector.strip_prefix('#') {
        return n.attrs.get("id").is_some_and(|v| v == id);
    }
    if let Some(cls) = selector.strip_prefix('.') {
        return n
            .attrs
            .get("class")
            .is_some_and(|v| v.split_whitespace().any(|c| c == cls));
    }
    if let Some((tag, id)) = selector.split_once('#') {
        return n.tag == tag && n.attrs.get("id").is_some_and(|v| v == id);
    }
    if let Some((tag, cls)) = selector.split_once('.') {
        return n.tag == tag
            && n.attrs
                .get("class")
                .is_some_and(|v| v.split_whitespace().any(|c| c == cls));
    }
    n.tag == selector
}

#[test]
fn mutations_are_ordered_and_masked() {
    let mut tree = Tree::default();
    tree.reset(&json!({"id":1,"tagName":"div","childNodes":[{"id":2,"type":3,"textContent":"before"},{"id":3,"tagName":"script"}]}));
    tree.apply(5,&json!({"adds":[{"parentId":1,"nextId":2,"node":{"id":4,"tagName":"input","attributes":{"value":"secret"}}}],"attributes":[{"id":4,"attributes":{"disabled":""}}],"texts":[{"id":2,"value":"after"}]}),&mut |_|{});
    let mut out = String::new();
    tree.write(1, 5, 500, &mut out);
    assert!(
        out.contains("disabled")
            && out.contains(">after")
            && !out.contains("secret")
            && !out.contains("script")
    );
    tree.apply(7, &json!({"removes":[{"parentId":1,"id":4}]}), &mut |_| {});
    assert!(!tree.nodes.contains_key(&4));
    let scope = ReplayInspectParams {
        search_text: Some("after".into()),
        ancestor_levels: 1,
        max_depth: 3,
        ..Default::default()
    };
    let html = tree.html(&scope, 512);
    assert!(html.as_str().unwrap().starts_with("<div"));
    assert!(!html.as_str().unwrap().contains("input"));
    assert_eq!(Tree::default().html(&scope, 512), Value::Null);
}
