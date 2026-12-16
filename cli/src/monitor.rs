use crate::client::{Api, Result};
use serde_json::json;
use std::collections::HashSet;

impl Api {
    pub fn snapshot(&self, selected: &[String]) -> Result {
        let stats = self.get(&["stats"])?;
        let mut items = Vec::new();
        let mut scope = json!("selected");
        if selected.is_empty() {
            let mut seen = HashSet::new();
            let mut after = None;
            loop {
                let page = self.queue_page(after.as_deref())?;
                scope = page["scope"].clone();
                let bad = || json!({"code":"invalid_response","error":"Invalid queue page or repeated cursor"});
                items.extend_from_slice(page["items"].as_array().ok_or_else(bad)?);
                if page["next"].is_null() {
                    break;
                }
                let token = page["next"].as_str().ok_or_else(bad)?.to_owned();
                if !seen.insert(token.clone()) {
                    return Err(bad());
                }
                after = Some(token);
            }
        } else {
            for pair in selected.chunks_exact(2) {
                let mut row = self.get(&["topics", &pair[0], "work", &pair[1], "stats"])?;
                if !row.is_object() {
                    return Err(json!({"code":"invalid_response","error":"Invalid queue stats"}));
                }
                row["topic"] = json!(pair[0]);
                row["group"] = json!(pair[1]);
                items.push(row);
            }
        }
        Ok(json!({"stats":stats,"scope":scope,"items":items}))
    }
}
