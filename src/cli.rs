use reqwest::Client;
use serde_json::{json, Value};
use std::io::{self, Read};

#[derive(Clone)]
pub struct ClientConfig {
    pub host: String,
    pub key: String,
}

impl ClientConfig {
    fn apply_auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request.bearer_auth(&self.key)
    }

    pub async fn me(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/me", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn publish(
        &self,
        target: &str,
        payload: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let actual_payload = if payload == "-" {
            let mut buffer = String::new();
            io::stdin().read_to_string(&mut buffer)?;
            buffer.trim_end().to_string()
        }
        else {
            payload.to_string()
        };

        let client = Client::new();
        let url = format!("{}/api/pub", self.host.trim_end_matches('/'));
        let response = self
            .apply_auth(client.post(&url).json(&json!({
                "target": target,
                "payload": actual_payload,
                "piggyback": true
            })))
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
            let id = parsed.get("id").and_then(|value| value.as_i64()).unwrap_or(0);
            let unread = parsed
                .get("unread")
                .and_then(|value| value.as_str())
                .unwrap_or("EMPTY");
            if unread == "EMPTY" {
                return Ok(format!("SENT #{}", id));
            }
            return Ok(format!("SENT #{}\n{}", id, unread));
        }
        Ok(text)
    }

    pub async fn subscribe(
        &self,
        wait: u64,
        no_ack: bool,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!(
            "{}/api/sub?wait={}&ack={}",
            self.host.trim_end_matches('/'),
            wait,
            !no_ack
        );
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }

    pub async fn who(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/who", self.host.trim_end_matches('/'));
        let response = self.apply_auth(client.get(&url)).send().await?;
        Ok(response.text().await?)
    }
}
