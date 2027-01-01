//! The `zeta` command: operate a Zeta cluster through any of its nodes
//! (R-REPL-4b, R-HA-5).

use std::collections::BTreeSet;
use std::process::ExitCode;
use zeta_client::{Client, Homes, KeyspaceUse, Node, RegionRisk, Shard, ShardReport};

const USAGE: &str = "\
usage: zeta [--server ADDR]... COMMAND

Commands:
  nodes                         list the cluster's nodes
  nodes remove SLOT...          remove nodes from the cluster for good
  nodes admit SLOT...           let removed nodes back in, with empty data
  replication                   on how many nodes each group is kept
  replication N                 keep each group on N nodes from now on
  groups                        in how many groups the keyspaces are
  groups N                      keep them in N groups from now on, best as many
                                as there are nodes. New groups begin empty: see
                                `shards report` for what to move there. What is
                                in groups after the Nth goes to the others
  home                          in which regions the groups are led
  home REGION...                lead them there, the best first: in the first
                                that is up; name two if there are three or more
  home --clear                  lead them anywhere, spread over all nodes
  home --group G ...            the same for one group, which has the cluster's
                                home again with --clear
  shards                        which group has each keyspace
  shards report                 what they are used for, which are used together
                                in transactions, and which moves would help
  shards move KEYSPACE GROUP    move a keyspace to another group
  zone evacuate ZONE --surviving
  zone evacuate ZONE --to NEW-ZONE
                                remove every node of a lost zone; the
                                surviving nodes, or new nodes started in
                                NEW-ZONE, hold its replicas
  region evacuate REGION        remove every node of a region lost for good

Options:
  --server ADDR   a node's client address (host:port); repeat for several.
                  Default: $ZETA_SERVER, else 127.0.0.1:7400.";

enum Command {
    List,
    Remove(Vec<u64>),
    Admit(Vec<u64>),
    Evacuate(String),
    EvacuateRegion(String),
    Replication,
    Replicate(u32),
    Groups,
    SetGroups(u32),
    Homes,
    SetHome(Option<u32>, Vec<String>),
    Shards,
    ShardReport,
    MoveShard(String, u32),
}

fn parse(args: &[String]) -> Result<(Vec<String>, Command), String> {
    let mut servers = Vec::new();
    let mut rest = Vec::new();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--server" => servers.push(it.next().ok_or("--server needs an address")?.clone()),
            "-h" | "--help" => return Err(String::new()),
            _ => rest.push(a.as_str()),
        }
    }
    if servers.is_empty() {
        servers.push(std::env::var("ZETA_SERVER").unwrap_or_else(|_| "127.0.0.1:7400".into()));
    }
    let slots = |s: &[&str]| -> Result<Vec<u64>, String> {
        if s.is_empty() {
            return Err("name at least one node by its slot".into());
        }
        s.iter()
            .map(|x| x.parse().map_err(|_| format!("not a slot: {x}")))
            .collect()
    };
    let number = |n: &str| n.parse().map_err(|_| format!("not a number: {n}"));
    let home = |group: Option<u32>, regions: &[&str]| match regions {
        ["--clear"] => Ok(Command::SetHome(group, Vec::new())),
        all if all.is_empty() || all.iter().any(|r| r.starts_with('-')) => {
            Err("name the regions of the home, the best first, or --clear".to_string())
        }
        all => Ok(Command::SetHome(
            group,
            all.iter().map(|r| r.to_string()).collect(),
        )),
    };
    let cmd = match rest.as_slice() {
        ["home"] => Command::Homes,
        ["home", "--group", g, regions @ ..] => home(Some(number(g)?), regions)?,
        ["home", regions @ ..] => home(None, regions)?,
        ["nodes"] | ["nodes", "list"] => Command::List,
        ["nodes", "remove", s @ ..] => Command::Remove(slots(s)?),
        ["nodes", "admit", s @ ..] => Command::Admit(slots(s)?),
        ["zone", "evacuate", zone, "--surviving"] | ["zone", "evacuate", zone, "--to", _] => {
            Command::Evacuate((*zone).into())
        }
        ["shards"] | ["shards", "list"] => Command::Shards,
        ["shards", "report"] => Command::ShardReport,
        ["shards", "move", keyspace, group] => {
            let group = group.parse().map_err(|_| format!("not a group: {group}"))?;
            Command::MoveShard((*keyspace).into(), group)
        }
        ["replication"] => Command::Replication,
        ["replication", n] => Command::Replicate(number(n)?),
        ["groups"] => Command::Groups,
        ["groups", n] => Command::SetGroups(number(n)?),
        ["region", "evacuate", region] => Command::EvacuateRegion((*region).into()),
        ["zone", "evacuate", ..] => {
            return Err("zone evacuate needs --surviving or --to NEW-ZONE".into());
        }
        _ => return Err(String::new()),
    };
    Ok((servers, cmd))
}

fn print(nodes: &[Node]) {
    println!(
        "{:>4}  {:<28}  {:<16}  {:<16}  {:>8}  STATE",
        "SLOT", "ADDRESS", "REGION", "ZONE", "REPLICAS"
    );
    for n in nodes {
        let state = match (n.removed, n.member, n.live) {
            (true, true, true) => "leaving",
            (true, true, false) => "leaving, down",
            (true, false, _) => "removed",
            (false, true, true) => "member",
            (false, true, false) => "member, down",
            (false, false, _) => "joining",
        };
        let or = |s: &str| {
            if s.is_empty() {
                "-".to_string()
            } else {
                s.to_string()
            }
        };
        println!(
            "{:>4}  {:<28}  {:<16}  {:<16}  {:>8}  {state}",
            n.slot,
            or(&n.addr),
            or(&n.region),
            or(&n.zone),
            n.replicas
        );
    }
}

fn print_homes(homes: &Homes) {
    if homes.cluster.is_empty() && homes.groups.is_empty() {
        println!("none: leaders are spread over all nodes");
        return;
    }
    let print = |of: &str, regions: &[String]| match regions {
        [] => println!("{of:<10}  anywhere"),
        r => println!("{of:<10}  {}", r.join(", ")),
    };
    print("cluster", &homes.cluster);
    for (group, regions) in &homes.groups {
        print(&format!("group {group}"), regions);
    }
}

/// What is not as it should be, in a cluster over several regions.
fn warnings(nodes: &[Node], homes: &Homes, risks: &[RegionRisk]) -> Vec<String> {
    let stay = || nodes.iter().filter(|n| !n.removed);
    let named = stay().filter(|n| !n.region.is_empty());
    let regions: BTreeSet<&str> = named.map(|n| n.region.as_str()).collect();
    if regions.len() < 2 {
        return Vec::new();
    }
    let list = |all: &mut dyn Iterator<Item = u64>| -> String {
        let all: Vec<String> = all.map(|n| n.to_string()).collect();
        all.join(", ")
    };
    let mut out = Vec::new();
    let silent = list(&mut stay().filter(|n| n.region.is_empty()).map(|n| n.slot));
    if !silent.is_empty() {
        out.push(format!(
            "Nodes that did not say their region: {silent}. Until they do, they get no \
             replicas, or if they have some, replicas do not go by region. Set ZETA_REGION."
        ));
    }
    if homes.cluster.is_empty() {
        out.push(
            "The cluster has no home, so groups are led in any region, and requests cross \
             regions. Name the regions to lead them in, the best first: zeta home REGION..."
                .into(),
        );
    }
    for r in risks {
        let groups = list(&mut r.groups.iter().map(|g| u64::from(*g)));
        out.push(format!(
            "Losing region {} would stop groups {groups}.",
            r.region
        ));
    }
    out
}

fn print_shards(shards: &[Shard]) {
    println!("{:>5}  KEYSPACE", "GROUP");
    for s in shards {
        let to = s.moving_to.map(|g| format!("  (on its way to {g})"));
        println!("{:>5}  {}{}", s.group, s.keyspace, to.unwrap_or_default());
    }
}

/// Where requests come from, and what would lead a keyspace nearer to them.
fn from(uses: &[KeyspaceUse]) -> String {
    use std::fmt::Write;
    if uses.is_empty() {
        return String::new();
    }
    let or = |s: &str| if s.is_empty() { "-" } else { s }.to_string();
    let widest = |of: fn(&KeyspaceUse) -> &str, title: &str| {
        let all = uses.iter().map(|u| of(u).chars().count());
        all.chain([title.len()]).max().unwrap_or(0)
    };
    let (k, l) = (
        widest(|u| &u.keyspace, "KEYSPACE"),
        widest(|u| &u.led_in, "LED IN"),
    );
    let mut s = format!(
        "\nWhere requests come from:\n\n{:<k$}  {:<l$}  FROM\n",
        "KEYSPACE", "LED IN"
    );
    let mut advice = String::new();
    // Writing to a string does not fail.
    for u in uses {
        let all: f64 = u.regions.iter().map(|(_, n)| n).sum();
        let part = |(region, n): &(String, f64)| format!("{region} {:.0} %", n / all * 100.0);
        let parts: Vec<_> = u.regions.iter().map(part).collect();
        let (name, led_in) = (&u.keyspace, or(&u.led_in));
        let _ = writeln!(s, "{name:<k$}  {led_in:<l$}  {}", parts.join(", "));
        let there = u.regions.iter().find(|(r, _)| *r == u.led_in);
        let there = there.map_or(0.0, |(_, n)| *n);
        let Some((region, _)) = u.regions.first().filter(|(_, n)| *n > there) else {
            continue;
        };
        if u.led_in.is_empty() {
            continue;
        }
        let _ = write!(advice, "\n{name} is used mostly in {region}. ");
        let _ = match u.nearer {
            _ if u.moving => writeln!(advice, "It is on its way to another group."),
            Some(g) if g == u.group => {
                writeln!(
                    advice,
                    "Its group {g} has its home there, but is led elsewhere now."
                )
            }
            Some(g) => writeln!(
                advice,
                "Group {g} has its home there:\n  zeta shards move {name} {g}"
            ),
            None => writeln!(
                advice,
                "No group has its home there. To give one a home, and then move it there:\n  \
                 zeta home --group N {region} SECOND-REGION"
            ),
        };
    }
    s + &advice
}

/// Rates are estimates from a sample, so without digits after the point.
fn report(r: &ShardReport) -> String {
    use std::fmt::Write;
    let percent = |part: f64| format!("{:.0} %", part * 100.0);
    let over = match r.over.as_secs().div_ceil(60) {
        0 | 1 => "minute".to_string(),
        n => format!("{n} minutes"),
    };
    let mut s = format!(
        "Per second, over the last {over}:\n\n\
         GROUP     READS    WRITES  CROSSING  PART OF WORK\n"
    );
    // Writing to a string does not fail.
    for g in &r.groups {
        let (reads, writes, crossing) = (g.reads, g.writes, g.crossing);
        let work = percent(g.work);
        let _ = writeln!(
            s,
            "{:>5} {reads:>9.0} {writes:>9.0} {crossing:>9.0} {work:>13}",
            g.group
        );
    }
    if !r.together.is_empty() {
        s += "\nUsed together in transactions:\n";
    }
    for t in &r.together {
        let groups: Vec<_> = t.groups.iter().map(u32::to_string).collect();
        let at = match &groups[..] {
            [g] => format!("in group {g}"),
            _ => format!("cross groups {}", groups.join(", ")),
        };
        let names = t.keyspaces.join(", ");
        let _ = writeln!(s, "{:>9.0}  {names}: {at}", t.transactions);
    }
    if r.other >= 1.0 {
        let _ = writeln!(
            s,
            "\nLeft out: {:.0} requests on too many combinations of keyspaces",
            r.other
        );
    }
    s += &from(&r.from);
    s += match r.moves.is_empty() {
        true => "\nNo single move would help much.\n",
        false => "\nMoves that would help, each on its own:\n",
    };
    for m in &r.moves {
        let _ = writeln!(
            s,
            "  zeta shards move {} {}\n    work for all groups 100 % -> {}, crossing {:.0} -> {:.0}, \
             busiest group {} -> {}",
            m.keyspace,
            m.to,
            percent(m.work_after),
            m.crossing,
            m.crossing_after,
            percent(m.busiest),
            percent(m.busiest_after),
        );
    }
    if !r.silent.is_empty() {
        let nodes: Vec<_> = r.silent.iter().map(u64::to_string).collect();
        let _ = writeln!(s, "\nWithout what these nodes ran: {}", nodes.join(", "));
    }
    s
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (servers, cmd) = match parse(&args) {
        Ok(p) => p,
        Err(e) => {
            if !e.is_empty() {
                eprintln!("zeta: {e}\n");
            }
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    let c = match Client::connect(&servers).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!(
                "zeta: cannot reach the cluster at {}: {e}",
                servers.join(", ")
            );
            return ExitCode::FAILURE;
        }
    };
    let c = c.admin();
    let r = match cmd {
        Command::List => {
            async {
                let nodes = c.nodes().await?;
                print(&nodes);
                for w in warnings(&nodes, &c.homes().await?, &c.region_risks().await?) {
                    eprintln!("\n{w}");
                }
                Ok(())
            }
            .await
        }
        Command::Homes => c.homes().await.map(|h| print_homes(&h)),
        Command::SetHome(group, regions) => {
            let regions: Vec<&str> = regions.iter().map(String::as_str).collect();
            match group {
                Some(g) => c.set_group_home(g, &regions).await,
                None => c.set_home(&regions).await,
            }
        }
        Command::Remove(s) => c.remove_nodes(&s).await.map(|n| print(&n)),
        Command::Admit(s) => c.admit_nodes(&s).await.map(|n| print(&n)),
        Command::Evacuate(z) => c.evacuate_zone(&z).await.map(|n| print(&n)),
        Command::EvacuateRegion(r) => c.evacuate_region(&r).await.map(|n| print(&n)),
        Command::Replication => c.replication_factor().await.map(|n| println!("{n}")),
        Command::Replicate(n) => c.set_replication_factor(n).await,
        Command::Groups => c.groups().await.map(|n| println!("{n}")),
        Command::SetGroups(n) => c.set_groups(n).await,
        Command::ShardReport => c.shard_report().await.map(|r| print!("{}", report(&r))),
        Command::Shards => c.shards().await.map(|s| print_shards(&s)),
        Command::MoveShard(k, g) => c.move_shard(&k, g).await,
    };
    match r {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("zeta: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn parses_the_commands() {
        let (servers, cmd) = parse(&args("--server a:1 --server b:2 nodes remove 4 5")).unwrap();
        assert_eq!(servers, ["a:1", "b:2"]);
        assert!(matches!(cmd, Command::Remove(s) if s == [4, 5]));
        assert!(matches!(parse(&args("nodes")).unwrap().1, Command::List));
        assert!(matches!(parse(&args("nodes admit 3")).unwrap().1, Command::Admit(s) if s == [3]));
        assert!(matches!(
            parse(&args("zone evacuate b --to d")).unwrap().1,
            Command::Evacuate(z) if z == "b"
        ));
        assert!(matches!(
            parse(&args("replication 5")).unwrap().1,
            Command::Replicate(5)
        ));
        assert!(matches!(
            parse(&args("replication")).unwrap().1,
            Command::Replication
        ));
        assert!(matches!(
            parse(&args("shards move orders 2")).unwrap().1,
            Command::MoveShard(k, 2) if k == "orders"
        ));
        assert!(matches!(parse(&args("shards")).unwrap().1, Command::Shards));
        assert!(matches!(
            parse(&args("shards report")).unwrap().1,
            Command::ShardReport
        ));
        assert!(parse(&args("shards move orders")).is_err());
        assert!(parse(&args("shards move orders x")).is_err());
        assert!(parse(&args("replication x")).is_err());
        assert!(matches!(parse(&args("groups")).unwrap().1, Command::Groups));
        assert!(matches!(
            parse(&args("groups 6")).unwrap().1,
            Command::SetGroups(6)
        ));
        assert!(parse(&args("groups x")).is_err());
        let home = |s: &str| match parse(&args(s)).map(|c| c.1) {
            Ok(Command::SetHome(group, regions)) => Some((group, regions.join(" "))),
            _ => None,
        };
        assert!(matches!(parse(&args("home")).unwrap().1, Command::Homes));
        assert_eq!(home("home a b"), Some((None, "a b".into())));
        assert_eq!(home("home --group 2 b a"), Some((Some(2), "b a".into())));
        assert_eq!(home("home --clear"), Some((None, String::new())));
        assert_eq!(
            home("home --group 2 --clear"),
            Some((Some(2), String::new()))
        );
        for bad in [
            "home --group 2",
            "home --group",
            "home --group x a",
            "home a --clear",
        ] {
            assert_eq!(home(bad), None, "{bad}");
        }
        assert!(parse(&args("zone evacuate b")).is_err());
        assert!(matches!(
            parse(&args("region evacuate r")).unwrap().1,
            Command::EvacuateRegion(r) if r == "r"
        ));
        assert!(parse(&args("region evacuate")).is_err());
        assert!(parse(&args("nodes remove")).is_err());
        assert!(parse(&args("nodes remove x")).is_err());
        assert!(parse(&args("frobnicate")).is_err());
    }

    // spec: R-OBS-7
    #[test]
    fn says_where_requests_come_from() {
        assert_eq!(from(&[]), "");
        let of = |name: &str, regions: &[(&str, f64)]| {
            let mut u = KeyspaceUse::default();
            (u.keyspace, u.group, u.led_in) = (name.into(), 1, "eu".into());
            u.regions = regions.iter().map(|(r, n)| (r.to_string(), *n)).collect();
            u
        };
        let away = &[("us", 91.0), ("eu", 9.0)][..];
        let mut uses = ["orders", "stock", "bids", "carts"].map(|k| of(k, away));
        (uses[0].nearer, uses[1].nearer) = (Some(2), Some(1));
        uses[3].moving = true;
        let mut lost = of("lost", away);
        lost.led_in = String::new();
        let uses = [&uses[..], &[of("accounts", &[("eu", 5.0)]), lost]].concat();
        let want = "
Where requests come from:

KEYSPACE  LED IN  FROM
orders    eu      us 91 %, eu 9 %
stock     eu      us 91 %, eu 9 %
bids      eu      us 91 %, eu 9 %
carts     eu      us 91 %, eu 9 %
accounts  eu      eu 100 %
lost      -       us 91 %, eu 9 %

orders is used mostly in us. Group 2 has its home there:
  zeta shards move orders 2

stock is used mostly in us. Its group 1 has its home there, but is led elsewhere now.

bids is used mostly in us. No group has its home there. To give one a home, and then move it there:
  zeta home --group N us SECOND-REGION

carts is used mostly in us. It is on its way to another group.
";
        assert_eq!(from(&uses), want);
    }
}
