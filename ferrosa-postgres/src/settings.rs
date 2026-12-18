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

//! Settings advertised at startup and queried by SHOW. Only application_name
//! can be changed. Other settings describe actual server behavior.
use crate::extended::Session;
use crate::messages::{BackendMessage, FieldDescription};
use crate::query::error_response;
use ferrosa_sql::Statement;

const APP: &str = "application_name";

pub(crate) fn parameters(application_name: &str) -> [(&'static str, &str); 8] {
    [
        ("server_version", "16.0 (ferrosa)"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        (APP, application_name),
    ]
}

#[derive(Default)]
pub(crate) struct Settings {
    startup: String,
    current: String,
    pub(crate) pending: Option<String>,
}

impl Settings {
    pub(crate) fn new(startup: String) -> Self {
        Self {
            current: startup.clone(),
            startup,
            pending: None,
        }
    }

    fn publish(&mut self, value: String) -> BackendMessage {
        self.current.clone_from(&value);
        BackendMessage::ParameterStatus {
            name: APP.into(),
            value,
        }
    }

    // end_txn clears staged state on every exit. The caller saves the
    // staged value and publishes it only after a successful COMMIT.
    pub(crate) fn finish(&mut self, pending: Option<String>, messages: &mut Vec<BackendMessage>) {
        if let Some(value) = pending {
            if matches!(messages.first(), Some(BackendMessage::CommandComplete{tag}) if tag == "COMMIT")
            {
                messages.push(self.publish(value));
            }
        }
    }
}

pub(crate) fn describe(stmt: &Statement, formats: &[i16]) -> BackendMessage {
    let Statement::Show { name } = stmt else {
        return BackendMessage::NoData;
    };
    let canonical = parameters("")
        .into_iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map_or(name.as_str(), |(key, _)| key);
    BackendMessage::RowDescription {
        fields: vec![FieldDescription {
            name: canonical.to_owned(),
            type_oid: 25,
            type_size: -1,
            format_code: formats.first().copied().unwrap_or(0),
        }],
    }
}

pub(crate) fn execute(
    session: &mut Session,
    stmt: &Statement,
    simple: bool,
) -> Option<Vec<BackendMessage>> {
    let name = match stmt {
        Statement::Show { name } | Statement::Set { name, .. } | Statement::Reset { name } => name,
        _ => return None,
    };
    let transactional = session.in_txn();
    let settings = &mut session.settings;
    let app = settings.pending.as_ref().unwrap_or(&settings.current);
    let Some((key, value)) = parameters(app)
        .into_iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
    else {
        session.mark_txn_failed();
        return Some(vec![error_response(
            "42704",
            &format!("unrecognized configuration parameter \"{name}\""),
        )]);
    };
    let mut messages = Vec::new();
    let tag = match stmt {
        Statement::Show { .. } => {
            if simple {
                messages.push(describe(stmt, &[]));
            }
            messages.push(BackendMessage::DataRow {
                columns: vec![Some(value.as_bytes().to_vec())],
            });
            "SHOW"
        }
        _ if key != APP => {
            session.mark_txn_failed();
            return Some(vec![error_response(
                "0A000",
                &format!("changing {key} is not supported"),
            )]);
        }
        _ => {
            let (tag, value) = match stmt {
                Statement::Set { value, .. } => ("SET", value.clone()),
                _ => ("RESET", settings.startup.clone()),
            };
            if transactional {
                settings.pending = Some(value);
            } else {
                messages.push(settings.publish(value));
            }
            tag
        }
    };
    messages.push(BackendMessage::CommandComplete { tag: tag.into() });
    Some(messages)
}
