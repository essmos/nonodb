//! Embedded Markdown documentation and keyword search.
//!
//! Only `docs/**/*.md` and `README.md` are packaged. `CHANGELOG.md` and
//! `articles/` stay out of the binary so release history does not grow it on
//! every release.

use std::sync::OnceLock;

use rust_embed::RustEmbed;

#[derive(RustEmbed)]
#[folder = "../docs/"]
#[include = "**/*.md"]
struct DocsAssets;

const README: &str = include_str!("../../README.md");
const README_PATH: &str = "README.md";

#[derive(Clone, Debug)]
pub struct Section {
    pub path: String,
    pub heading: String,
    pub body: String,
}

#[derive(Clone, Debug)]
pub struct Match {
    pub path: String,
    pub heading: String,
    pub snippet: String,
}

fn sections() -> &'static [Section] {
    static SECTIONS: OnceLock<Vec<Section>> = OnceLock::new();
    SECTIONS.get_or_init(|| {
        let mut all = Vec::new();
        for name in DocsAssets::iter() {
            if !name.ends_with(".md") {
                continue;
            }
            let Some(file) = DocsAssets::get(&name) else {
                continue;
            };
            let text = String::from_utf8_lossy(&file.data);
            all.extend(split_sections(&format!("docs/{name}"), &text));
        }
        all.extend(split_sections(README_PATH, README));
        all
    })
}

fn split_sections(path: &str, text: &str) -> Vec<Section> {
    let mut sections = Vec::new();
    let mut heading = path.to_string();
    let mut body = String::new();
    let mut in_fence = false;
    let mut saw_heading = false;

    let flush = |sections: &mut Vec<Section>, heading: &str, body: &str| {
        if body.trim().is_empty() && heading == path {
            return;
        }
        sections.push(Section {
            path: path.to_string(),
            heading: heading.to_string(),
            body: body.trim().to_string(),
        });
    };

    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            in_fence = !in_fence;
            body.push_str(line);
            body.push('\n');
            continue;
        }
        if !in_fence && trimmed.starts_with('#') {
            let candidate = trimmed.trim_start_matches('#').trim();
            if !candidate.is_empty() {
                flush(&mut sections, &heading, &body);
                heading = candidate.to_string();
                body.clear();
                saw_heading = true;
                continue;
            }
        }
        body.push_str(line);
        body.push('\n');
    }
    flush(&mut sections, &heading, &body);
    let _ = saw_heading;
    sections
}

fn terms(term: &str) -> Vec<String> {
    term.to_ascii_lowercase()
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

fn snippet(body: &str, terms: &[String]) -> String {
    let lower = body.to_ascii_lowercase();
    let pos = terms
        .iter()
        .filter_map(|term| lower.find(term))
        .min()
        .unwrap_or(0);
    let start = body[..pos].rfind('\n').map_or(pos, |i| i + 1);
    let end = body[start..].find('\n').map_or(body.len(), |i| start + i);
    let line = body[start..end].trim();
    if line.is_empty() {
        body.lines().next().unwrap_or("").trim().to_string()
    } else if line.chars().count() > 220 {
        let truncated: String = line.chars().take(220).collect();
        format!("{truncated}…")
    } else {
        line.to_string()
    }
}

pub fn search(term: &str, limit: usize) -> Vec<Match> {
    let terms = terms(term);
    if terms.is_empty() {
        return Vec::new();
    }
    let mut found: Vec<(usize, Match)> = Vec::new();
    for section in sections() {
        let heading_lower = section.heading.to_ascii_lowercase();
        let body_lower = section.body.to_ascii_lowercase();
        if !terms
            .iter()
            .all(|term| heading_lower.contains(term) || body_lower.contains(term))
        {
            continue;
        }
        let heading_hits = terms
            .iter()
            .filter(|term| heading_lower.contains(*term))
            .count();
        let body_hits = terms
            .iter()
            .filter(|term| body_lower.contains(*term))
            .count();
        let score = heading_hits * 10 + body_hits;
        found.push((
            score,
            Match {
                path: section.path.clone(),
                heading: section.heading.clone(),
                snippet: snippet(&section.body, &terms),
            },
        ));
    }
    found.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.path.cmp(&b.1.path)));
    found
        .into_iter()
        .take(limit)
        .map(|(_, item)| item)
        .collect()
}

pub fn index() -> Vec<(String, String)> {
    let mut seen = Vec::<String>::new();
    let mut out = Vec::new();
    for section in sections() {
        if seen.contains(&section.path) {
            continue;
        }
        seen.push(section.path.clone());
        out.push((section.path.clone(), section.heading.clone()));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

pub fn print_search(term: &str, limit: usize) -> usize {
    let matches = search(term, limit);
    for hit in &matches {
        println!("{} → {}", hit.path, hit.heading);
        if !hit.snippet.is_empty() {
            println!("  {}", hit.snippet);
        }
    }
    matches.len()
}

pub fn run(args: &[String]) -> Result<(), String> {
    let topic = args.join(" ").trim().to_string();
    if topic.is_empty() {
        println!("Embedded documentation (shipped with this binary):\n");
        for (path, title) in index() {
            println!("  {path:<42} {title}");
        }
        println!("\nSearch: nonodb-cli docs <term>");
        println!("Try:    nonodb-cli docs ttl");
        return Ok(());
    }
    let matches = search(&topic, 20);
    if matches.is_empty() {
        println!("No embedded documentation matches `{topic}`.");
        println!("Try a shorter term or list topics with `nonodb-cli docs`.");
        return Ok(());
    }
    for hit in matches {
        println!("{} → {}\n  {}\n", hit.path, hit.heading, hit.snippet);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn docs_and_readme_are_embedded_without_changelog_or_articles() {
        let assets: Vec<_> = DocsAssets::iter().map(|name| name.to_string()).collect();
        assert!(assets.len() > 40, "{}", assets.len());
        assert!(assets.iter().any(|name| name == "api.md"));
        assert!(assets.iter().any(|name| name.starts_with("use-cases/")));
        assert!(!assets.iter().any(|name| name.contains("CHANGELOG")));
        assert!(sections().iter().any(|section| section.path == README_PATH));
    }

    #[test]
    fn search_finds_documented_limits_and_ttl() {
        let aggregate = search("resource_exhausted", 10);
        assert!(
            aggregate.iter().any(|hit| hit.path == "docs/api.md"),
            "{aggregate:?}"
        );
        let ttl = search("ttl", 10);
        assert!(ttl.iter().any(|hit| hit.path == "docs/api.md"), "{ttl:?}");
        assert!(
            ttl.iter().any(|hit| hit.path == "docs/operations.md"),
            "{ttl:?}"
        );
    }

    #[test]
    fn headings_split_sections_and_code_fences_do_not_create_fake_ones() {
        let split = split_sections(
            "docs/x.md",
            "# Top\n\nbody\n\n```\n# not a heading\n```\n\n## Next\n\nmore\n",
        );
        assert_eq!(split.len(), 2, "{split:?}");
        assert_eq!(split[0].heading, "Top");
        assert_eq!(split[1].heading, "Next");
        assert!(split[0].body.contains("# not a heading"));
    }
}
