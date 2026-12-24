//! Which cloud a host runs in, from the provider's instance metadata: name,
//! region, zone and machine type. Nothing else is read, in particular no
//! credentials, and no project or account id.

use std::time::Duration;

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const METADATA: &str = "http://169.254.169.254";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Cloud {
    /// `gcp`, `aws`, `azure`, or `none`.
    pub provider: String,
    pub region: String,
    pub zone: String,
    pub machine: String,
    /// `metadata`, or `declared` on the host's command line.
    pub source: String,
}

impl Cloud {
    /// `PROVIDER:REGION:MACHINE`, for hosts outside a cloud.
    pub fn declared(s: &str) -> Self {
        let mut p = s.splitn(3, ':').map(String::from);
        Self {
            provider: p.next().unwrap_or_default(),
            region: p.next().unwrap_or_default(),
            zone: String::new(),
            machine: p.next().unwrap_or_default(),
            source: "declared".into(),
        }
    }
}

fn found(provider: &str, region: &str, zone: &str, machine: &str) -> Cloud {
    Cloud {
        provider: provider.into(),
        region: region.into(),
        zone: zone.into(),
        machine: machine.into(),
        source: "metadata".into(),
    }
}

/// `projects/123/zones/us-central1-a` without the project.
fn last(path: &str) -> &str {
    path.trim().rsplit('/').next().unwrap_or("")
}

async fn text(r: reqwest::RequestBuilder) -> anyhow::Result<String> {
    Ok(r.send().await?.error_for_status()?.text().await?)
}

async fn gcp(http: &reqwest::Client, base: &str) -> anyhow::Result<Cloud> {
    let get = |what: &str| {
        http.get(format!("{base}/computeMetadata/v1/instance/{what}"))
            .header("Metadata-Flavor", "Google")
    };
    let zone = text(get("zone")).await?;
    let machine = text(get("machine-type")).await?;
    let zone = last(&zone);
    let region = zone.rsplit_once('-').context("not a zone")?.0;
    Ok(found("gcp", region, zone, last(&machine)))
}

async fn aws(http: &reqwest::Client, base: &str) -> anyhow::Result<Cloud> {
    let token = text(
        http.put(format!("{base}/latest/api/token"))
            .header("X-aws-ec2-metadata-token-ttl-seconds", "60"),
    )
    .await?;
    let get = |what: &str| {
        text(
            http.get(format!("{base}/latest/meta-data/{what}"))
                .header("X-aws-ec2-metadata-token", &token),
        )
    };
    Ok(found(
        "aws",
        &get("placement/region").await?,
        &get("placement/availability-zone").await?,
        &get("instance-type").await?,
    ))
}

async fn azure(http: &reqwest::Client, base: &str) -> anyhow::Result<Cloud> {
    let v: Value = serde_json::from_str(
        &text(
            http.get(format!(
                "{base}/metadata/instance/compute?api-version=2021-02-01"
            ))
            .header("Metadata", "true"),
        )
        .await?,
    )?;
    let f = |k: &str| v[k].as_str().unwrap_or("");
    ensure!(!f("location").is_empty(), "no location");
    Ok(found("azure", f("location"), f("zone"), f("vmSize")))
}

/// Ask each provider's metadata service; at most one of them answers.
pub async fn detect(base: &str) -> Cloud {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .no_proxy()
        .build()
        .unwrap_or_default();
    let (g, a, z) = tokio::join!(gcp(&http, base), aws(&http, base), azure(&http, base));
    g.or(a).or(z).unwrap_or_else(|_| Cloud {
        provider: "none".into(),
        source: "metadata".into(),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::{get, put};

    async fn serve(app: Router) -> String {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, app).await });
        base
    }

    /// Answers only if the header is there, as the real services do.
    async fn guarded(
        h: HeaderMap,
        k: &str,
        v: &str,
        body: &'static str,
    ) -> (StatusCode, &'static str) {
        if h.get(k).is_some_and(|x| x == v) {
            (StatusCode::OK, body)
        } else {
            (StatusCode::FORBIDDEN, "")
        }
    }

    #[tokio::test]
    async fn each_provider_is_recognised() {
        let g = |b| get(move |h: HeaderMap| guarded(h, "metadata-flavor", "Google", b));
        let base = serve(
            Router::new()
                .route(
                    "/computeMetadata/v1/instance/zone",
                    g("projects/12/zones/us-central1-a"),
                )
                .route(
                    "/computeMetadata/v1/instance/machine-type",
                    g("projects/12/machineTypes/e2-small"),
                ),
        )
        .await;
        assert_eq!(
            detect(&base).await,
            found("gcp", "us-central1", "us-central1-a", "e2-small")
        );

        let a = |b| get(move |h: HeaderMap| guarded(h, "x-aws-ec2-metadata-token", "T", b));
        let base = serve(
            Router::new()
                .route("/latest/api/token", put(|| async { "T" }))
                .route("/latest/meta-data/placement/region", a("us-east-1"))
                .route(
                    "/latest/meta-data/placement/availability-zone",
                    a("us-east-1b"),
                )
                .route("/latest/meta-data/instance-type", a("t3.small")),
        )
        .await;
        assert_eq!(
            detect(&base).await,
            found("aws", "us-east-1", "us-east-1b", "t3.small")
        );

        let body =
            r#"{"location":"westus2","zone":"","vmSize":"Standard_B2s","subscriptionId":"s"}"#;
        let base = serve(Router::new().route(
            "/metadata/instance/compute",
            get(move |h: HeaderMap| guarded(h, "metadata", "true", body)),
        ))
        .await;
        assert_eq!(
            detect(&base).await,
            found("azure", "westus2", "", "Standard_B2s")
        );

        assert_eq!(detect(&serve(Router::new()).await).await.provider, "none");
    }
}
