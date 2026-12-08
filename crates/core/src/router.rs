//! Deterministic model routing and pre-call budget checks.
//!
//! Resolution order for a requested `model`:
//! 1. an alias from `[routes]`;
//! 2. an explicit `provider/model` pair naming a configured provider;
//! 3. a model id listed by a provider (first provider in config order wins);
//! 4. the first `[[rules]]` entry whose prefix matches.
//!
//! Anything else is `model_not_found`. Learned routing is out of scope until
//! evaluation data exists.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::{ConfigError, NexusConfig};
use crate::cost::{Price, estimate_input_tokens};
use crate::error::NexusError;
use crate::types::{ModelInfo, Request};

/// The resolved destination for a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    pub provider: String,
    pub upstream_model: String,
}

impl Route {
    /// `provider/model`, the key used by the price table and usage ledger.
    pub fn key(&self) -> String {
        format!("{}/{}", self.provider, self.upstream_model)
    }
}

/// Immutable routing table built from configuration.
#[derive(Debug, Clone)]
pub struct Router {
    providers: Vec<String>,
    aliases: BTreeMap<String, Route>,
    served: Vec<(String, Vec<String>)>,
    rules: Vec<(String, String)>,
    prices: BTreeMap<String, Price>,
}

impl Router {
    /// `served` maps provider name -> model ids the adapter serves.
    pub fn new(
        config: &NexusConfig,
        served: &BTreeMap<String, Vec<String>>,
    ) -> Result<Self, ConfigError> {
        config.validate()?;
        let providers: Vec<String> = config.providers.iter().map(|p| p.name.clone()).collect();
        let mut aliases = BTreeMap::new();
        for (alias, target) in &config.routes {
            let (provider, model) = target
                .split_once('/')
                .ok_or_else(|| ConfigError::Invalid(format!("bad route target {target:?}")))?;
            aliases.insert(
                alias.clone(),
                Route {
                    provider: provider.to_string(),
                    upstream_model: model.to_string(),
                },
            );
        }
        let served = providers
            .iter()
            .map(|p| (p.clone(), served.get(p).cloned().unwrap_or_default()))
            .collect();
        let rules = config
            .rules
            .iter()
            .map(|r| (r.prefix.clone(), r.provider.clone()))
            .collect();
        Ok(Self {
            providers,
            aliases,
            served,
            rules,
            prices: config.prices.clone(),
        })
    }

    /// Resolve a model preference to a provider and upstream model.
    pub fn resolve(&self, model: &str) -> Result<Route, NexusError> {
        if model.is_empty() {
            return Err(NexusError::InvalidRequest("model must not be empty".into()));
        }
        if let Some(route) = self.aliases.get(model) {
            return Ok(route.clone());
        }
        if let Some((provider, upstream)) = model.split_once('/')
            && !upstream.is_empty()
            && self.providers.iter().any(|p| p == provider)
        {
            return Ok(Route {
                provider: provider.to_string(),
                upstream_model: upstream.to_string(),
            });
        }
        for (provider, models) in &self.served {
            if models.iter().any(|m| m == model) {
                return Ok(Route {
                    provider: provider.clone(),
                    upstream_model: model.to_string(),
                });
            }
        }
        for (prefix, provider) in &self.rules {
            if model.starts_with(prefix.as_str()) {
                return Ok(Route {
                    provider: provider.clone(),
                    upstream_model: model.to_string(),
                });
            }
        }
        Err(NexusError::ModelNotFound(model.to_string()))
    }

    /// Routable model ids: aliases first, then each served model once.
    pub fn models(&self) -> Vec<ModelInfo> {
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for (alias, route) in &self.aliases {
            if seen.insert(alias.clone()) {
                out.push(ModelInfo {
                    id: alias.clone(),
                    provider: route.provider.clone(),
                    upstream_model: route.upstream_model.clone(),
                });
            }
        }
        for (provider, models) in &self.served {
            for m in models {
                if seen.insert(m.clone()) {
                    out.push(ModelInfo {
                        id: m.clone(),
                        provider: provider.clone(),
                        upstream_model: m.clone(),
                    });
                }
            }
        }
        out
    }

    pub fn price(&self, route: &Route) -> Option<Price> {
        self.prices.get(&route.key()).copied()
    }

    /// Pre-call cost estimate in USD, if the route is priced.
    pub fn estimate_cost(
        &self,
        route: &Route,
        request: &Request,
        default_max_output_tokens: u32,
    ) -> Option<f64> {
        let price = self.price(route)?;
        let input = estimate_input_tokens(request.text_chars(), request.messages.len());
        let output = request
            .max_output_tokens
            .unwrap_or(default_max_output_tokens) as u64;
        Some(price.cost(input, output))
    }

    /// Reject the request if its budget cannot cover the estimate. A budget on
    /// an unpriced route is rejected because it cannot be enforced.
    pub fn check_budget(
        &self,
        route: &Route,
        request: &Request,
        default_max_output_tokens: u32,
    ) -> Result<Option<f64>, NexusError> {
        let estimate = self.estimate_cost(route, request, default_max_output_tokens);
        let Some(limit) = request.budget.as_ref().and_then(|b| b.max_cost_usd) else {
            return Ok(estimate);
        };
        match estimate {
            None => Err(NexusError::InvalidRequest(format!(
                "budget set but no price is configured for {}; cannot enforce budget",
                route.key()
            ))),
            Some(est) if est > limit => Err(NexusError::BudgetExceeded {
                estimated_usd: est,
                limit_usd: limit,
            }),
            Some(est) => Ok(Some(est)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Budget;

    fn router() -> Router {
        let cfg = NexusConfig::from_toml_str(
            r#"
            [[providers]]
            name = "mock"
            kind = "mock"
            [[providers]]
            name = "anthropic"
            kind = "anthropic"
            [[providers]]
            name = "openai"
            kind = "openai_compatible"
            [routes]
            fast = "openai/small-model"
            [[rules]]
            prefix = "claude-"
            provider = "anthropic"
            [prices."anthropic/claude-x"]
            input_per_million = 3.0
            output_per_million = 15.0
        "#,
        )
        .expect("valid");
        let mut served = BTreeMap::new();
        served.insert("mock".to_string(), vec!["mock".to_string()]);
        served.insert("openai".to_string(), vec!["shared".to_string()]);
        served.insert("anthropic".to_string(), vec!["shared".to_string()]);
        Router::new(&cfg, &served).expect("router")
    }

    fn route(p: &str, m: &str) -> Route {
        Route {
            provider: p.into(),
            upstream_model: m.into(),
        }
    }

    #[test]
    fn resolution_order() {
        let r = router();
        assert_eq!(r.resolve("fast").unwrap(), route("openai", "small-model"));
        assert_eq!(
            r.resolve("openai/anything").unwrap(),
            route("openai", "anything")
        );
        assert_eq!(r.resolve("mock").unwrap(), route("mock", "mock"));
        // first provider in config order wins for shared ids
        assert_eq!(r.resolve("shared").unwrap(), route("anthropic", "shared"));
        assert_eq!(
            r.resolve("claude-x").unwrap(),
            route("anthropic", "claude-x")
        );
        assert!(matches!(
            r.resolve("unknown"),
            Err(NexusError::ModelNotFound(_))
        ));
        assert!(matches!(
            r.resolve("nope/x"),
            Err(NexusError::ModelNotFound(_))
        ));
        assert!(matches!(r.resolve(""), Err(NexusError::InvalidRequest(_))));
    }

    #[test]
    fn models_lists_aliases_and_served_once() {
        let ids: Vec<String> = router().models().into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec!["fast", "mock", "shared"]);
    }

    #[test]
    fn budget_enforcement() {
        let r = router();
        let rt = route("anthropic", "claude-x");
        let mut req = Request::user_text("1", "claude-x", "hello there");
        req.max_output_tokens = Some(1000);
        // no budget: estimate returned, not enforced
        let est = r.check_budget(&rt, &req, 1024).unwrap().unwrap();
        assert!(est > 0.015 && est < 0.016, "{est}");
        req.budget = Some(Budget {
            max_cost_usd: Some(0.001),
        });
        assert!(matches!(
            r.check_budget(&rt, &req, 1024),
            Err(NexusError::BudgetExceeded { .. })
        ));
        req.budget = Some(Budget {
            max_cost_usd: Some(1.0),
        });
        assert!(r.check_budget(&rt, &req, 1024).is_ok());
        // unpriced route with a budget is rejected
        assert!(matches!(
            r.check_budget(&route("mock", "mock"), &req, 1024),
            Err(NexusError::InvalidRequest(_))
        ));
    }
}
