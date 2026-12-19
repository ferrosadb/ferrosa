// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Authenticated membership operations. Never follow a redirect or send
//! Basic credentials over a non-loopback plaintext connection.
use crate::{
    commands::{body, WebError},
    credentials::{authorize, Credentials},
};
use reqwest::{Client, Url};
use serde_json::{json, Value};
use std::net::SocketAddr;
use uuid::Uuid;

pub enum Action {
    Status,
    Add(Option<String>),
    Switchover,
    Promote,
}

fn endpoint(addr: SocketAddr, port: u16, base: Option<&str>) -> Result<Url, WebError> {
    let mut url = match base {
        Some(value) => Url::parse(value).map_err(|_| "invalid --admin-url")?,
        None => Url::parse(&format!("http://{}", SocketAddr::new(addr.ip(), port)))?,
    };
    let loopback = url
        .host_str()
        .and_then(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .ok()
        })
        .is_some_and(|ip| ip.is_loopback());
    if !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("use --admin-url https://HOST:PORT without credentials or a path. Plain HTTP requires a loopback IP".into());
    }
    url.set_path("/api/cluster/");
    Ok(url)
}

pub async fn run(
    addr: SocketAddr,
    port: u16,
    base: Option<&str>,
    credentials: Option<&Credentials>,
    action: Action,
) -> Result<(), WebError> {
    let creds = credentials.ok_or("cluster control requires --username and a password")?;
    let url = endpoint(addr, port, base)?;
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(std::time::Duration::from_secs(60))
        .build()?;
    let send = |req: reqwest::RequestBuilder| async move {
        let resp = authorize(req, Some(creds))
            .header("x-ferrosa-require-auth", "true")
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(body::error_from_body(resp, "cluster control failed").await);
        }
        body::parse_json_body::<Value>(resp).await
    };
    let status = send(client.get(url.join("status")?)).await?;
    if status["authenticated"] != true {
        return Err("server did not confirm admin authentication".into());
    }
    let result = match action {
        Action::Status => status,
        Action::Add(id) => {
            let explicit = id.as_deref().map(Uuid::parse_str).transpose()?;
            let payload = match explicit {
                Some(id) => json!({"host_id":id.to_string()}),
                None => json!({"allocate":true}),
            };
            let reply = send(client.post(url.join("add-node")?).json(&payload)).await?;
            let approved = Uuid::parse_str(reply["host_id"].as_str().ok_or("missing host_id")?)?;
            if reply["status"] != "approved" || explicit.is_some_and(|id| id != approved) {
                return Err("server did not approve the requested node".into());
            }
            println!("{approved}");
            return Ok(());
        }
        Action::Switchover => send(client.post(url.join("switchover")?)).await?,
        Action::Promote => send(client.post(url.join("promote")?)).await?,
    };
    println!("{result}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_loopback_may_use_plaintext() {
        let addr = "192.0.2.1:9042".parse().unwrap();
        assert!(endpoint(addr, 9090, None).is_err());
        assert!(endpoint(addr, 9090, Some("https://user:abc@example.org")).is_err());
        assert!(endpoint(addr, 9090, Some("https://db.example.org:9090")).is_ok());
        assert!(endpoint("[::1]:9042".parse().unwrap(), 9090, None).is_ok());
    }
}
