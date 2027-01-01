//! Per-command help and keyword search for the CLI.
//!
//! The text is embedded so `--help` works without a daemon, network access, or
//! a checkout of the repository.

const DOCS_URL: &str = "https://nonodb.com/docs/";
const REPO_URL: &str = "https://github.com/essmos/nonodb";

struct Command {
    name: &'static str,
    aliases: &'static [&'static str],
    usage: &'static str,
    summary: &'static str,
    options: &'static str,
    example: &'static str,
}

const COMMANDS: &[Command] = &[
    Command {
        name: "gui",
        aliases: &[],
        usage: "gui [--port N] [--no-open]",
        summary: "Open the local GUI in a browser.",
        options: "  --port N     listen port\n  --no-open    do not open a browser",
        example: "nonodb-cli gui --port 7879",
    },
    Command {
        name: "ping",
        aliases: &[],
        usage: "ping",
        summary: "Check that the daemon is reachable.",
        options: "",
        example: "nonodb-cli ping",
    },
    Command {
        name: "ready",
        aliases: &[],
        usage: "ready",
        summary: "Check read/write readiness.",
        options: "",
        example: "nonodb-cli ready",
    },
    Command {
        name: "server",
        aliases: &["bind", "binds"],
        usage: "server",
        summary: "Show the actual TCP/UDS listen addresses.",
        options: "",
        example: "nonodb-cli server",
    },
    Command {
        name: "capabilities",
        aliases: &[],
        usage: "capabilities",
        summary: "Print the versioned machine-readable feature and limit description.",
        options: "",
        example: "nonodb-cli capabilities",
    },
    Command {
        name: "docs",
        aliases: &[],
        usage: "docs [term]",
        summary: "Search the Markdown documentation embedded in this binary.",
        options: "  no term      list embedded documents
  <term>       search headings and body text
  multiple words are combined with AND",
        example: "nonodb-cli docs ttl",
    },
    Command {
        name: "exec",
        aliases: &[],
        usage: "exec '<json>'",
        summary: "Send an arbitrary /v1/exec request.",
        options: "  --db <name>  select a database",
        example: "nonodb-cli exec '{\"op\":\"count\",\"coll\":\"c\"}'",
    },
    Command {
        name: "databases",
        aliases: &[],
        usage: "databases [list|create <name>|drop <name>]",
        summary: "List, create, or drop databases in one daemon.",
        options: "",
        example: "nonodb-cli databases create analytics",
    },
    Command {
        name: "collections",
        aliases: &[],
        usage: "collections",
        summary: "List collections in the selected database.",
        options: "  --db <name>  select a database",
        example: "nonodb-cli collections --db analytics",
    },
    Command {
        name: "create-collection",
        aliases: &["create_collection"],
        usage: "create-collection <name> [options]",
        summary: "Create a collection (columnar storage is automatic; vault and time-series are feature profiles).",
        options: "  --profile vault|timeseries           feature profile (default: no profile, columnar storage)\n  --encryption-policy <file>           field policy for --profile vault\n  --time-field <field>                  required for --profile timeseries\n  --meta-field <field>                  optional grouping field for timeseries\n  --granularity seconds|minutes|hours  bucket granularity (default: seconds)\n  --compression fast|balanced|max      time-series compression (default: balanced)\n  --expire-after <seconds>              drop documents older than N seconds\n  --ttl <seconds>                       alias for --expire-after\n  --bucket-max-docs N --bucket-max-bytes N  tune columnar buckets",
        example: "nonodb-cli create-collection bars_1m --profile timeseries --time-field t --meta-field sym",
    },
    Command {
        name: "migrate-collection",
        aliases: &["migrate_collection"],
        usage: "migrate-collection <data-dir> <source> [target] [options]",
        summary: "Offline copy of a legacy standard collection into a new one-shard sharded columnar collection.",
        options: "  --verify        print count/checksum/history/index/TTL verification\n  --drop-source   drop the standard source after a verified copy\n  --dry-run       report what would be copied, write nothing\n  --json          machine-readable report\n  target defaults to <source>_columnar and must not exist; stop the daemon first",
        example: "nonodb-cli migrate-collection /var/lib/nonodb orders --verify",
    },
    Command {
        name: "get-collection-timeseries",
        aliases: &["get_collection_timeseries"],
        usage: "get-collection-timeseries <collection>",
        summary: "Read time-series settings, TTL, and bucket statistics.",
        options: "",
        example: "nonodb-cli get-collection-timeseries bars_1m",
    },
    Command {
        name: "set-collection-timeseries",
        aliases: &["set_collection_timeseries"],
        usage: "set-collection-timeseries <collection> [options]",
        summary: "Update time-series settings on an existing collection.",
        options: "  --time-field <field>\n  --meta-field <field>\n  --granularity seconds|minutes|hours\n  --compression fast|balanced|max\n  --expire-after <seconds>|none",
        example: "nonodb-cli set-collection-timeseries bars_1m --expire-after 86400",
    },
    Command {
        name: "quota",
        aliases: &[],
        usage: "quota [show|set|reset] [options]",
        summary: "Show or change per-database storage limits.",
        options: "  set --data <size> --index <size> --history <size> --sidecar <size>\n  reset                         remove all limits\n  sizes accept bytes, KiB/MiB/GiB/TiB, or unlimited",
        example: "nonodb-cli quota set --data 10GiB --index 2GiB",
    },
    Command {
        name: "count",
        aliases: &[],
        usage: "count <collection> [filter-json]",
        summary: "Count documents matching a filter.",
        options: "  --db <name>  select a database",
        example: "nonodb-cli count events '{\"kind\":\"login\"}'",
    },
    Command {
        name: "find",
        aliases: &[],
        usage: "find <collection> [filter-json] [options]",
        summary: "Read documents from a collection.",
        options: "  --sort <field>:asc|desc\n  --limit N\n  --skip N\n  --db <name>",
        example: "nonodb-cli find events '{}' --sort ts:desc --limit 20",
    },
    Command {
        name: "indexes",
        aliases: &[],
        usage: "indexes <collection>",
        summary: "List indexes on a collection.",
        options: "  --db <name>",
        example: "nonodb-cli indexes bars_1m",
    },
    Command {
        name: "reindex",
        aliases: &[],
        usage: "reindex [options]",
        summary: "Rebuild search or vector indexes.",
        options: "  --coll <name>  limit to one collection\n  --db <name>\n  --json         machine-readable output",
        example: "nonodb-cli reindex --coll articles",
    },
    Command {
        name: "map",
        aliases: &[],
        usage: "map",
        summary: "Show LMDB map size and used bytes.",
        options: "  --db <name>",
        example: "nonodb-cli map",
    },
    Command {
        name: "sync",
        aliases: &[],
        usage: "sync",
        summary: "Force an fsync for the selected database.",
        options: "  --db <name>",
        example: "nonodb-cli sync",
    },
    Command {
        name: "resize",
        aliases: &[],
        usage: "resize <size>",
        summary: "Grow the LMDB map online, for example 4GiB.",
        options: "  --db <name>",
        example: "nonodb-cli resize 4GiB",
    },
    Command {
        name: "search-all",
        aliases: &[],
        usage: "search-all <collection> [options]",
        summary: "Run lexical, fuzzy, vector, or hybrid search.",
        options: "  --mode lexical|fuzzy|vector|hybrid\n  --query <text>\n  --fields a,b\n  --vector <json-array>\n  --vector-field <field>\n  --filter <json>\n  --skip N --limit N --max-distance N --rrf-k N",
        example: "nonodb-cli search-all articles --mode hybrid --query rust --vector '[0.1,0.2]'",
    },
    Command {
        name: "webhooks",
        aliases: &[],
        usage: "webhooks list|create|update|delete|deliveries|retry ...",
        summary: "Manage asynchronous webhook subscriptions.",
        options: "  run `nonodb-cli webhooks` for subcommand details",
        example: "nonodb-cli webhooks list",
    },
    Command {
        name: "streams",
        aliases: &["stream"],
        usage: "streams list|create|groups|stats|reset|dead|retry|drop|prune ...",
        summary: "Manage streams, consumer groups, leases, and retention.",
        options: "  run `nonodb-cli streams` for subcommand details",
        example: "nonodb-cli streams groups events",
    },
    Command {
        name: "events",
        aliases: &[],
        usage: "events <collection> [--after <id>] [--limit N]",
        summary: "Read collection change events.",
        options: "  --after <id>  resume after an event id\n  --limit N\n  --db <name>",
        example: "nonodb-cli events articles --limit 10",
    },
    Command {
        name: "subscriptions",
        aliases: &[],
        usage: "subscriptions",
        summary: "List active watch subscriptions.",
        options: "",
        example: "nonodb-cli subscriptions",
    },
    Command {
        name: "subscribe",
        aliases: &[],
        usage: "subscribe <collection> [options]",
        summary: "Long-poll for changes from a collection or stream.",
        options: "  --after <id>\n  --wait-ms N       max wait (default 1000, server cap 30000)\n  --limit N\n  --types insert,update,delete",
        example: "nonodb-cli subscribe events --after 0 --wait-ms 5000",
    },
    Command {
        name: "subscription-ping",
        aliases: &[],
        usage: "subscription-ping <id>",
        summary: "Refresh an active subscription lease.",
        options: "",
        example: "nonodb-cli subscription-ping sub-123",
    },
    Command {
        name: "unsubscribe",
        aliases: &[],
        usage: "unsubscribe <id>",
        summary: "End an active subscription.",
        options: "",
        example: "nonodb-cli unsubscribe sub-123",
    },
    Command {
        name: "history",
        aliases: &[],
        usage: "history <collection> <id>",
        summary: "Show stored document revisions.",
        options: "  --db <name>",
        example: "nonodb-cli history articles 64f0...",
    },
    Command {
        name: "sql",
        aliases: &[],
        usage: "sql '<query>'",
        summary: "Run a SQL query against the selected database.",
        options: "  --db <name>",
        example: "nonodb-cli sql 'SELECT count(*) FROM articles'",
    },
    Command {
        name: "shell",
        aliases: &[],
        usage: "shell",
        summary: "Start an interactive SQL shell.",
        options: "  --db <name>",
        example: "nonodb-cli shell",
    },
    Command {
        name: "auth",
        aliases: &[],
        usage: "auth init|principal|token|cert|check ...",
        summary: "Manage auth.json principals, tokens, and certificates.",
        options: "  run `nonodb-cli auth` for subcommand details",
        example: "nonodb-cli auth check",
    },
    Command {
        name: "branch",
        aliases: &[],
        usage: "branch <target-db> --data <root> [options]",
        summary: "Create an independent clone of a stopped database.",
        options: "  --from-snapshot <file>\n  --force\n  --verify\n  --no-sidecars\n  --json",
        example: "nonodb-cli branch analytics_copy --data /var/lib/nonodb",
    },
    Command {
        name: "backup",
        aliases: &[],
        usage: "backup <data-dir> <out-dir> [options]",
        summary: "Back up one database with a manifest and checksums.",
        options: "  --db <name>\n  --without-search-sidecars",
        example: "nonodb-cli backup /var/lib/nonodb /backups/today",
    },
    Command {
        name: "backup-keygen",
        aliases: &[],
        usage: "backup-keygen <identity-file>",
        summary: "Generate an age key pair for encrypted backups.",
        options: "",
        example: "nonodb-cli backup-keygen /root/backup.key",
    },
    Command {
        name: "backup-all",
        aliases: &[],
        usage: "backup-all <data-root> <out-dir> [options]",
        summary: "Back up every database in an instance.",
        options: "  --without-search-sidecars",
        example: "nonodb-cli backup-all /var/lib/nonodb /backups/all",
    },
    Command {
        name: "verify",
        aliases: &[],
        usage: "verify <data-dir> [--json]",
        summary: "Deep-check a database and its indexes.",
        options: "  --json  machine-readable report",
        example: "nonodb-cli verify /var/lib/nonodb --json",
    },
    Command {
        name: "verify-backup",
        aliases: &[],
        usage: "verify-backup <backup-dir> [--json]",
        summary: "Check a backup manifest, SHA-256, and contents.",
        options: "  --json",
        example: "nonodb-cli verify-backup /backups/today",
    },
    Command {
        name: "inspect",
        aliases: &[],
        usage: "inspect <data-dir> [collection]",
        summary: "Show database or collection statistics.",
        options: "  --db <name>",
        example: "nonodb-cli inspect /var/lib/nonodb articles",
    },
    Command {
        name: "restore",
        aliases: &[],
        usage: "restore <backup-dir> <data-dir> [options]",
        summary: "Restore a backup; stop the daemon first.",
        options: "  --force\n  --verify\n  --to <time>\n  --wal <dir>",
        example: "nonodb-cli restore /backups/today /var/lib/nonodb --verify",
    },
    Command {
        name: "restore-all",
        aliases: &[],
        usage: "restore-all <backup-dir> <data-root> [options]",
        summary: "Restore every database from an instance backup.",
        options: "  --force\n  --verify",
        example: "nonodb-cli restore-all /backups/all /var/lib/nonodb --verify",
    },
    Command {
        name: "replication",
        aliases: &[],
        usage: "replication status|changes|source|pause|resume|...",
        summary: "Inspect and control replication.",
        options: "  run `nonodb-cli replication` for subcommand details",
        example: "nonodb-cli replication status",
    },
    Command {
        name: "instances",
        aliases: &[],
        usage: "instances [--json] [prune]",
        summary: "List local daemon instances known to the registry.",
        options: "  --json\n  prune  remove stale entries",
        example: "nonodb-cli instances --json",
    },
    Command {
        name: "compact",
        aliases: &[],
        usage: "compact <data-dir> [--db <name>] [--force]",
        summary: "Compact a stopped database, or every database under a data root, offline.",
        options: "  --db <name>  compact only this database under <data-dir>\n  --force      accepted for compatibility; compaction is idempotent",
        example: "nonodb-cli compact /var/lib/nonodb",
    },
];

fn canonical(name: &str) -> String {
    name.trim().replace('_', "-").to_ascii_lowercase()
}

fn find(name: &str) -> Option<&'static Command> {
    let name = canonical(name);
    COMMANDS
        .iter()
        .find(|cmd| cmd.name == name || cmd.aliases.iter().any(|alias| *alias == name))
}

pub fn print_command(name: &str) -> Result<(), String> {
    let Some(cmd) = find(name) else {
        return Err(format!(
            "unknown command: {name}; run `nonodb-cli help` or `nonodb-cli help --search <term>`"
        ));
    };
    println!("{}\n  {}", cmd.usage, cmd.summary);
    if !cmd.options.is_empty() {
        println!("\nOptions:\n{}", cmd.options);
    }
    println!("\nExample:\n  {}", cmd.example);
    let local = crate::docs::search(cmd.name, 3);
    if !local.is_empty() {
        println!("\nLocal docs:");
        for hit in local {
            println!("  {} → {}", hit.path, hit.heading);
        }
    }
    println!("\nDocs: {DOCS_URL}");
    Ok(())
}

pub fn print_search(term: &str) -> Result<(), String> {
    let term = term.trim().to_ascii_lowercase();
    if term.is_empty() {
        return Err("usage: nonodb-cli help --search <term>".into());
    }
    let mut matches = 0;
    for cmd in COMMANDS {
        let haystack = format!(
            "{} {} {} {} {}",
            cmd.name,
            cmd.aliases.join(" "),
            cmd.summary,
            cmd.options,
            cmd.example
        )
        .to_ascii_lowercase();
        if haystack.contains(&term) {
            println!("{:<26} {}", cmd.name, cmd.summary);
            matches += 1;
        }
    }
    if matches > 0 {
        println!("\nRun `nonodb-cli help <command>` for options and an example.");
    }
    let docs = crate::docs::print_search(&term, 8);
    if matches == 0 && docs == 0 {
        println!("No command help or embedded documentation matches `{term}`.");
        println!("Docs index: {DOCS_URL}\nRepository: {REPO_URL}");
    } else if docs > 0 {
        println!("\nShow embedded docs: nonodb-cli docs <term>");
    }
    Ok(())
}

pub fn usage() {
    println!("nonodb-cli <command> [options]\n");
    println!("Commands:");
    for cmd in COMMANDS {
        println!("  {:<26} {}", cmd.name, cmd.summary);
    }
    println!(
        "\nRun `nonodb-cli help <command>` or `nonodb-cli <command> --help` for options and an example."
    );
    println!("Search: nonodb-cli help --search <term>");
    println!("Docs: {DOCS_URL}");
    println!("Repository: {REPO_URL}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_collection_help_lists_the_full_option_set() {
        let cmd = find("create_collection").expect("alias resolves");
        assert_eq!(cmd.name, "create-collection");
        for option in [
            "--profile",
            "--time-field",
            "--meta-field",
            "--granularity",
            "--compression",
            "--expire-after",
            "--ttl",
        ] {
            assert!(cmd.options.contains(option), "missing {option}");
        }
    }

    #[test]
    fn search_matches_options_and_topics() {
        assert!(find("ttl").is_none());
        assert!(COMMANDS
            .iter()
            .any(|cmd| cmd.options.contains("--expire-after")));
    }

    #[test]
    fn every_command_has_a_unique_name_and_example() {
        for (index, cmd) in COMMANDS.iter().enumerate() {
            assert!(!cmd.summary.is_empty(), "{}", cmd.name);
            assert!(!cmd.example.is_empty(), "{}", cmd.name);
            assert!(
                COMMANDS[index + 1..]
                    .iter()
                    .all(|other| other.name != cmd.name),
                "duplicate {}",
                cmd.name
            );
            assert!(cmd.example.starts_with("nonodb-cli "), "{}", cmd.name);
        }
    }
}
