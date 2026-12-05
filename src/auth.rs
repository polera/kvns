use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AuthOutcome {
    Admin,
    Namespace(String),
    Invalid,
}

#[derive(Clone, Debug, Default)]
pub struct AuthConfig {
    requirepass: Option<String>,
    namespace_tokens: Vec<(String, String)>,
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

impl AuthConfig {
    pub fn new(requirepass: Option<String>, namespace_tokens: HashMap<String, String>) -> Self {
        let mut pairs: Vec<(String, String)> = namespace_tokens.into_iter().collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        Self {
            requirepass,
            namespace_tokens: pairs,
        }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.requirepass.is_some() || !self.namespace_tokens.is_empty()
    }

    pub(crate) fn authenticate(&self, password: &[u8]) -> AuthOutcome {
        if let Some(admin_pw) = self.requirepass.as_deref()
            && ct_eq(admin_pw.as_bytes(), password)
        {
            return AuthOutcome::Admin;
        }
        for (ns, tok) in &self.namespace_tokens {
            if ct_eq(tok.as_bytes(), password) {
                return AuthOutcome::Namespace(ns.clone());
            }
        }
        AuthOutcome::Invalid
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_when_empty() {
        let auth = AuthConfig::default();
        assert!(!auth.is_enabled());
        assert_eq!(auth.authenticate(b"anything"), AuthOutcome::Invalid);
    }

    #[test]
    fn admin_and_namespace_tokens_authenticate_distinctly() {
        let mut tokens = HashMap::new();
        tokens.insert("app1".to_string(), "tok1".to_string());
        tokens.insert("app2".to_string(), "tok2".to_string());
        let auth = AuthConfig::new(Some("supersecret".to_string()), tokens);

        assert!(auth.is_enabled());
        assert_eq!(auth.authenticate(b"supersecret"), AuthOutcome::Admin);
        assert_eq!(
            auth.authenticate(b"tok1"),
            AuthOutcome::Namespace("app1".to_string())
        );
        assert_eq!(
            auth.authenticate(b"tok2"),
            AuthOutcome::Namespace("app2".to_string())
        );
        assert_eq!(auth.authenticate(b"wrong"), AuthOutcome::Invalid);
    }
}
