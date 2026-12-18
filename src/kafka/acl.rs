//! Access control lists.

use anyhow::{Result, anyhow, bail};
use kafka_protocol::messages::{
    CreateAclsRequest, DeleteAclsRequest, DescribeAclsRequest, create_acls_request::AclCreation,
    delete_acls_request::DeleteAclsFilter,
};

use super::Conn;
use super::client::sname;
use super::errors::kerr;

pub const RESOURCE_TYPES: [(&str, i8); 6] = [
    ("TOPIC", 2),
    ("GROUP", 3),
    ("CLUSTER", 4),
    ("TRANSACTIONAL_ID", 5),
    ("DELEGATION_TOKEN", 6),
    ("USER", 7),
];
pub const PATTERN_TYPES: [(&str, i8); 2] = [("LITERAL", 3), ("PREFIXED", 4)];
pub const OPERATIONS: [(&str, i8); 14] = [
    ("ALL", 2),
    ("READ", 3),
    ("WRITE", 4),
    ("CREATE", 5),
    ("DELETE", 6),
    ("ALTER", 7),
    ("DESCRIBE", 8),
    ("CLUSTER_ACTION", 9),
    ("DESCRIBE_CONFIGS", 10),
    ("ALTER_CONFIGS", 11),
    ("IDEMPOTENT_WRITE", 12),
    ("CREATE_TOKENS", 13),
    ("DESCRIBE_TOKENS", 14),
    ("TWO_PHASE_COMMIT", 15),
];
pub const PERMISSIONS: [(&str, i8); 2] = [("ALLOW", 3), ("DENY", 2)];

fn name_of(table: &[(&'static str, i8)], v: i8) -> String {
    table
        .iter()
        .find(|(_, c)| *c == v)
        .map(|(n, _)| n.to_string())
        .unwrap_or_else(|| format!("UNKNOWN({v})"))
}
fn code_of(table: &[(&str, i8)], n: &str, what: &str) -> Result<i8> {
    table
        .iter()
        .find(|(x, _)| x.eq_ignore_ascii_case(n))
        .map(|(_, c)| *c)
        .ok_or_else(|| anyhow!("invalid {what} {n:?}"))
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Acl {
    pub resource_type: String,
    pub resource_name: String,
    pub pattern_type: String,
    /// e.g. User:alice
    pub principal: String,
    /// * for any
    pub host: String,
    pub operation: String,
    pub permission: String,
}

struct Parsed {
    rt: i8,
    pt: i8,
    op: i8,
    perm: i8,
}

fn parse(a: &Acl) -> Result<Parsed> {
    let p = Parsed {
        rt: code_of(&RESOURCE_TYPES, &a.resource_type, "resource type")?,
        pt: code_of(
            &PATTERN_TYPES,
            if a.pattern_type.is_empty() {
                "LITERAL"
            } else {
                &a.pattern_type
            },
            "pattern type",
        )?,
        op: code_of(&OPERATIONS, &a.operation, "operation")?,
        perm: code_of(&PERMISSIONS, &a.permission, "permission")?,
    };
    if !a.principal.contains(':') {
        bail!("principal must look like \"User:alice\"");
    }
    if a.resource_name.is_empty() {
        bail!("resource name is required (use kafka-cluster for the cluster resource)");
    }
    if a.host.is_empty() {
        bail!("host is required (use * for any host)");
    }
    Ok(p)
}

fn acl_err(code: i16, msg: Option<&str>) -> Result<()> {
    if code == 0 {
        return Ok(());
    }
    if code == 54 {
        bail!("ACLs are not enabled on this cluster (no authorizer is configured on the brokers)");
    }
    match msg.filter(|m| !m.is_empty()) {
        Some(m) => bail!("{}: {m}", kerr(code)),
        None => bail!("{}", kerr(code)),
    }
}

impl Conn {
    pub fn list_acls(&self) -> Result<Vec<Acl>> {
        let req = DescribeAclsRequest::default()
            .with_resource_type_filter(1)
            .with_resource_name_filter(None)
            .with_pattern_type_filter(1)
            .with_principal_filter(None)
            .with_host_filter(None)
            .with_operation(1)
            .with_permission_type(1);
        let resp = self.client.send_any(&req, 3)?;
        acl_err(
            resp.error_code,
            resp.error_message.as_ref().map(|s| s.as_str()),
        )?;
        let mut out = vec![];
        for r in resp.resources {
            for a in r.acls {
                out.push(Acl {
                    resource_type: name_of(&RESOURCE_TYPES, r.resource_type),
                    resource_name: r.resource_name.as_str().to_string(),
                    pattern_type: name_of(&PATTERN_TYPES, r.pattern_type),
                    principal: a.principal.as_str().to_string(),
                    host: a.host.as_str().to_string(),
                    operation: name_of(&OPERATIONS, a.operation),
                    permission: name_of(&PERMISSIONS, a.permission_type),
                });
            }
        }
        out.sort_by(|a, b| {
            (
                &a.resource_type,
                &a.resource_name,
                &a.principal,
                &a.operation,
            )
                .cmp(&(
                    &b.resource_type,
                    &b.resource_name,
                    &b.principal,
                    &b.operation,
                ))
        });
        Ok(out)
    }

    pub fn create_acl(&self, a: &Acl) -> Result<()> {
        self.check_writable()?;
        let p = parse(a)?;
        let req = CreateAclsRequest::default().with_creations(vec![
            AclCreation::default()
                .with_resource_type(p.rt)
                .with_resource_name(sname(&a.resource_name))
                .with_resource_pattern_type(p.pt)
                .with_principal(sname(&a.principal))
                .with_host(sname(&a.host))
                .with_operation(p.op)
                .with_permission_type(p.perm),
        ]);
        let resp = self.client.with_any(|c| c.send(&req, 3))?;
        for r in resp.results {
            acl_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
        }
        Ok(())
    }

    /// Deletes exactly one ACL (every field must match). Returns how many matched.
    pub fn delete_acl(&self, a: &Acl) -> Result<usize> {
        self.check_writable()?;
        let p = parse(a)?;
        let req = DeleteAclsRequest::default().with_filters(vec![
            DeleteAclsFilter::default()
                .with_resource_type_filter(p.rt)
                .with_resource_name_filter(Some(sname(&a.resource_name)))
                .with_pattern_type_filter(p.pt)
                .with_principal_filter(Some(sname(&a.principal)))
                .with_host_filter(Some(sname(&a.host)))
                .with_operation(p.op)
                .with_permission_type(p.perm),
        ]);
        let resp = self.client.with_any(|c| c.send(&req, 3))?;
        let mut n = 0;
        for r in resp.filter_results {
            acl_err(r.error_code, r.error_message.as_ref().map(|s| s.as_str()))?;
            n += r.matching_acls.len();
        }
        Ok(n)
    }
}
