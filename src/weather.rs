//! Current weather for a city from Open-Meteo, which needs no key.

use std::time::Duration;

use anyhow::Context;
use serde_json::{Value, json};

const GEOCODE: &str = "https://geocoding-api.open-meteo.com/v1/search";
const FORECAST: &str = "https://api.open-meteo.com/v1/forecast";

async fn get(http: &reqwest::Client, url: &str, q: &[(&str, &str)]) -> anyhow::Result<Value> {
    let r = http
        .get(url)
        .timeout(Duration::from_secs(20))
        .query(q)
        .send()
        .await?;
    Ok(r.error_for_status()?.json().await?)
}

pub async fn current(http: &reqwest::Client, city: &str) -> anyhow::Result<Value> {
    let found = get(http, GEOCODE, &[("name", city), ("count", "1")]).await?;
    let place = found
        .pointer("/results/0")
        .with_context(|| format!("no place called '{city}'"))?;
    let (lat, lon) = (
        place["latitude"].to_string(),
        place["longitude"].to_string(),
    );
    let w = get(
        http,
        FORECAST,
        &[
            ("latitude", &lat),
            ("longitude", &lon),
            ("timezone", "auto"),
            (
                "current",
                "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
            ),
        ],
    )
    .await?;
    let c = w
        .get("current")
        .context("no current weather in the reply")?;
    Ok(json!({
        "place": place["name"],
        "region": place["admin1"],
        "country": place["country"],
        "local_time": c["time"],
        "sky": describe(c["weather_code"].as_u64()),
        "temperature_c": c["temperature_2m"],
        "humidity_pct": c["relative_humidity_2m"],
        "wind_kmh": c["wind_speed_10m"],
    }))
}

/// WMO weather codes as Open-Meteo documents them.
fn describe(code: Option<u64>) -> &'static str {
    match code {
        Some(0) => "clear sky",
        Some(1) => "mainly clear",
        Some(2) => "partly cloudy",
        Some(3) => "overcast",
        Some(45 | 48) => "fog",
        Some(51 | 53 | 55) => "drizzle",
        Some(56 | 57) => "freezing drizzle",
        Some(61 | 63 | 65) => "rain",
        Some(66 | 67) => "freezing rain",
        Some(71 | 73 | 75) => "snowfall",
        Some(77) => "snow grains",
        Some(80..=82) => "rain showers",
        Some(85 | 86) => "snow showers",
        Some(95 | 97) => "thunderstorm",
        Some(96 | 99) => "thunderstorm with hail",
        _ => "unknown",
    }
}
