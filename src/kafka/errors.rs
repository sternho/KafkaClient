//! Kafka error codes as readable text.

use kafka_protocol::error::ResponseError;

/// "UNKNOWN_TOPIC_OR_PARTITION" style name for a Kafka error code.
pub fn kerr(code: i16) -> String {
    match ResponseError::try_from_code(code) {
        None => "NONE".into(),
        Some(ResponseError::Unknown(c)) => format!("error code {c}"),
        Some(e) => {
            let name = format!("{e}");
            let mut out = String::new();
            for (i, ch) in name.chars().enumerate() {
                if ch.is_uppercase() && i > 0 {
                    out.push('_');
                }
                out.push(ch.to_ascii_uppercase());
            }
            let hint = hint(code);
            if hint.is_empty() {
                out
            } else {
                format!("{out} ({hint})")
            }
        }
    }
}

fn hint(code: i16) -> &'static str {
    match code {
        3 => "the topic or partition does not exist",
        29 => "not authorized for this topic",
        30 => "not authorized for this group",
        31 => "not authorized for this cluster operation",
        36 => "the topic already exists",
        41 => "this broker is not the controller",
        44 => "rejected by the broker's policy",
        54 => "the brokers have no ACL authorizer",
        58 => "wrong username or password",
        68 => "the group still has members",
        69 => "the group does not exist",
        73 => "topic deletion is disabled on the brokers",
        _ => "",
    }
}

/// Error for a non-zero code, with an optional broker message.
pub fn code_err(code: i16, msg: Option<&str>) -> anyhow::Result<()> {
    if code == 0 {
        return Ok(());
    }
    match msg.filter(|m| !m.is_empty()) {
        Some(m) => anyhow::bail!("{}: {m}", kerr(code)),
        None => anyhow::bail!("{}", kerr(code)),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn names() {
        assert!(super::kerr(3).starts_with("UNKNOWN_TOPIC_OR_PARTITION"));
        assert_eq!(super::kerr(0), "NONE");
    }
}
