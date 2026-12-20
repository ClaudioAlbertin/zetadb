//! A node's zone (R-K8S-3): the `ZETA_ZONE` environment variable if set,
//! else, in Kubernetes, the `topology.kubernetes.io/zone` label of the
//! node the pod runs on, read from the API server with the pod's service
//! account. The chart passes the node's name as `NODE_NAME` and grants the
//! one permission this needs: reading nodes.
//!
//! A zone that cannot be found is not fatal: the node runs without one.

use std::time::Duration;

const LABEL: &str = "topology.kubernetes.io/zone";
const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// This node's zone, or why it has none.
pub fn detect() -> Result<Option<String>, String> {
    if let Ok(z) = std::env::var("ZETA_ZONE")
        && !z.is_empty()
    {
        return Ok(Some(z));
    }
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

/// The zone label of a Kubernetes node object, as JSON.
fn from_node(json: &str) -> Result<String, String> {
    let v: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("not a node object: {e}"))?;
    v["metadata"]["labels"][LABEL]
        .as_str()
        .filter(|z| !z.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("the node has no {LABEL} label"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // spec: R-K8S-3
    #[test]
    fn reads_the_zone_label_of_a_node() {
        let node = r#"{"kind":"Node","metadata":{"name":"n1","labels":
            {"kubernetes.io/hostname":"n1","topology.kubernetes.io/zone":"eu-west-1b"}}}"#;
        assert_eq!(from_node(node), Ok("eu-west-1b".into()));
        assert!(from_node(r#"{"metadata":{"labels":{}}}"#).is_err());
        assert!(from_node("not json").is_err());
    }
}
