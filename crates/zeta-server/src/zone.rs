//! Where a node runs (R-K8S-3): its zone and region. Each is the environment
//! variable `ZETA_ZONE` or `ZETA_REGION` if set, else, in Kubernetes, the
//! `topology.kubernetes.io/` label `zone` or `region` of the node the pod runs
//! on, read from the API server with the pod's service account. The chart
//! passes the node's name as `NODE_NAME` and grants the one permission this
//! needs: reading nodes.
//!
//! One that cannot be found is not fatal: the node runs without it.

use std::time::Duration;

use zeta_core::db::MAX_ZONE_BYTES;

const ZONE: &str = "topology.kubernetes.io/zone";
const REGION: &str = "topology.kubernetes.io/region";
const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// What a node knows of where it runs.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Location {
    pub zone: Option<String>,
    pub region: Option<String>,
}

/// Where this node runs, and why it does not know its zone or its region if
/// that is worth a warning.
pub fn detect() -> (Location, Vec<String>) {
    let told = Location {
        zone: std::env::var("ZETA_ZONE").ok(),
        region: std::env::var("ZETA_REGION").ok(),
    };
    decide(told, labels)
}

/// What the environment `told`, or else the labels say, which are read only if
/// something is missing; `None` outside Kubernetes.
fn decide(
    told: Location,
    labels: impl FnOnce() -> Result<Option<Location>, String>,
) -> (Location, Vec<String>) {
    let mut warnings = Vec::new();
    let mut usable = |what, name: Option<String>| {
        let name = name.filter(|n| !n.is_empty())?;
        if name.len() > MAX_ZONE_BYTES {
            warnings.push(format!("{what} name is over {MAX_ZONE_BYTES} bytes"));
            return None;
        }
        Some(name)
    };
    let mut place = Location {
        zone: usable("the zone's", told.zone),
        region: usable("the region's", told.region),
    };
    if place.zone.is_some() && place.region.is_some() {
        return (place, warnings);
    }
    match labels() {
        Ok(Some(l)) => {
            place.zone = place.zone.or(l.zone);
            // Without a region, it counts as in the only one: no warning.
            place.region = place.region.or(l.region);
            if place.zone.is_none() {
                warnings.push(format!("the zone is unknown: the node has no {ZONE} label"));
            }
        }
        Ok(None) => {}
        Err(e) => {
            let unknown = match (&place.zone, &place.region) {
                (None, None) => "the zone and the region are",
                (None, _) => "the zone is",
                _ => "the region is",
            };
            warnings.push(format!("{unknown} unknown: {e}"));
        }
    }
    (place, warnings)
}

/// What the labels of the Kubernetes node say; `None` outside Kubernetes.
fn labels() -> Result<Option<Location>, String> {
    let (Ok(host), Ok(node)) = (
        std::env::var("KUBERNETES_SERVICE_HOST"),
        std::env::var("NODE_NAME"),
    ) else {
        // Not in Kubernetes, or a chart that does not pass the node.
        return Ok(None);
    };
    let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".into());
    let token = std::fs::read_to_string(format!("{ACCOUNT}/token"))
        .map_err(|e| format!("cannot read the service account token: {e}"))?;
    let ca = std::fs::read(format!("{ACCOUNT}/ca.crt"))
        .map_err(|e| format!("cannot read the cluster's CA certificate: {e}"))?;
    let certs: Vec<_> = ureq::tls::parse_pem(&ca)
        .filter_map(|item| match item {
            Ok(ureq::tls::PemItem::Certificate(c)) => Some(c),
            _ => None,
        })
        .collect();
    let tls = ureq::tls::TlsConfig::builder()
        .root_certs(ureq::tls::RootCerts::new_with_certs(&certs))
        .build();
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .tls_config(tls)
        .timeout_global(Some(Duration::from_secs(5)))
        .build()
        .into();
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host
    };
    let url = format!("https://{host}:{port}/api/v1/nodes/{node}");
    let body = agent
        .get(&url)
        .header("Authorization", &format!("Bearer {}", token.trim()))
        .call()
        .map_err(|e| format!("cannot read node {node}: {e}"))?
        .body_mut()
        .read_to_string()
        .map_err(|e| format!("cannot read node {node}: {e}"))?;
    from_node(&body).map(Some)
}

/// The labels of a Kubernetes node object, as JSON.
fn from_node(json: &str) -> Result<Location, String> {
    let v: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("not a node object: {e}"))?;
    let label = |name| {
        let l = v["metadata"]["labels"][name].as_str();
        l.filter(|l| !l.is_empty()).map(str::to_string)
    };
    Ok(Location {
        zone: label(ZONE),
        region: label(REGION),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-K8S-3
    #[test]
    fn reads_the_labels_of_a_node() {
        let node = r#"{"kind":"Node","metadata":{"name":"n1","labels":
            {"kubernetes.io/hostname":"n1","topology.kubernetes.io/zone":"eu-west-1b",
            "topology.kubernetes.io/region":"eu-west-1"}}}"#;
        let both = Location {
            zone: Some("eu-west-1b".into()),
            region: Some("eu-west-1".into()),
        };
        assert_eq!(from_node(node), Ok(both));
        let none = from_node(r#"{"metadata":{"labels":{}}}"#);
        assert_eq!(none, Ok(Location::default()));
        assert!(from_node("not json").is_err());
    }
    /// What the environment says goes before the labels, one by one; and a
    /// warning names what is unknown.
    // spec: R-K8S-3
    #[test]
    fn the_environment_goes_before_the_labels() {
        let at = |zone: &str, region: &str| {
            let name = |s: &str| (!s.is_empty()).then(|| s.to_string());
            Location {
                zone: name(zone),
                region: name(region),
            }
        };
        let label = |zone, region| Ok(Some(at(zone, region)));
        let failed = || Err("no answer".to_string());
        let long = "z".repeat(MAX_ZONE_BYTES + 1);
        for (told, labels, want, warning) in [
            (at("a", ""), label("b", "r"), at("a", "r"), ""),
            (at("", "s"), label("b", "r"), at("b", "s"), ""),
            (at("", ""), label("b", ""), at("b", ""), ""),
            (
                at("", ""),
                label("", "r"),
                at("", "r"),
                "the zone is unknown",
            ),
            (at("", ""), Ok(None), at("", ""), ""),
            (at("a", ""), failed(), at("a", ""), "the region is unknown"),
            (at("", "s"), failed(), at("", "s"), "the zone is unknown"),
            (
                at("", ""),
                failed(),
                at("", ""),
                "the zone and the region are",
            ),
            (
                at("a", &long),
                label("b", "r"),
                at("a", "r"),
                "the region's name",
            ),
        ] {
            let case = format!("{told:?}, {labels:?}");
            let (place, warnings) = decide(told, || labels);
            assert_eq!(place, want, "{case}");
            assert_eq!(warnings.len(), usize::from(!warning.is_empty()), "{case}");
            assert!(warnings.iter().all(|w| w.starts_with(warning)), "{case}");
        }
        let empty = Location {
            zone: Some(String::new()),
            region: Some("s".into()),
        };
        assert_eq!(decide(empty, || label("b", "r")).0, at("b", "s"));
        let unread = || panic!("both are known");
        assert_eq!(decide(at("a", "s"), unread), (at("a", "s"), vec![]));
    }
}
