use reqwest::Client;
use serde_json::{json, Value};
use std::io::{self, Read};

#[derive(Clone)]
pub struct ClientConfig {
    pub host: String,
    pub psk: Option<String>,
    pub id: String,
    pub role: String,
    pub groups: Vec<String>,
}

impl ClientConfig {
    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(psk) = &self.psk {
            if !psk.is_empty() {
                return req.bearer_auth(psk);
            }
        }
        req
    }

    pub async fn reg(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/reg", self.host.trim_end_matches('/'));
        let resp = self
            .apply_auth(client.post(&url).json(&json!({
                "id": self.id,
                "role": self.role,
                "groups": self.groups
            })))
            .send()
            .await?;
        Ok(resp.text().await?)
    }

    pub async fn publish(
        &self,
        target: &str,
        payload: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let actual_payload = if payload == "-" {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf)?;
            buf.trim_end().to_string()
        } else {
            payload.to_string()
        };

        let client = Client::new();
        let url = format!("{}/api/pub", self.host.trim_end_matches('/'));
        let resp = self
            .apply_auth(client.post(&url).json(&json!({
                "sender": self.id,
                "target": target,
                "payload": actual_payload,
                "piggyback": true
            })))
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Ok(format!("ERR {} {}", status, text));
        }
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            let id = v.get("id").and_then(|x| x.as_i64()).unwrap_or(0);
            let unread = v.get("unread").and_then(|x| x.as_str()).unwrap_or("EMPTY");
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
            "{}/api/sub?id={}&wait={}&ack={}",
            self.host.trim_end_matches('/'),
            self.id,
            wait,
            !no_ack
        );
        let resp = self.apply_auth(client.get(&url)).send().await?;
        Ok(resp.text().await?)
    }

    pub async fn who(&self) -> Result<String, Box<dyn std::error::Error>> {
        let client = Client::new();
        let url = format!("{}/api/who", self.host.trim_end_matches('/'));
        let resp = self.apply_auth(client.get(&url)).send().await?;
        Ok(resp.text().await?)
    }
}
