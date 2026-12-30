use crate::canonical::validate_safe_u64;
use crate::error::CanonicalError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetDimension {
    CostMicroUsd,
    Tokens,
    WallClockMs,
    Steps,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetViolation {
    pub dimension: BudgetDimension,
    pub limit: u64,
    pub observed: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetLimit {
    pub max_cost_micro_usd: Option<u64>,
    pub max_tokens: Option<u64>,
    pub max_wall_clock_ms: Option<u64>,
    pub max_steps: Option<u64>,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetUsage {
    pub cost_micro_usd: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub wall_clock_ms: u64,
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetSpent {
    pub cost_micro_usd: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub wall_clock_ms: u64,
    pub steps: u64,
}

fn check_all(xs: &[u64]) -> Result<(), CanonicalError> {
    for &x in xs {
        validate_safe_u64(x)?;
    }
    Ok(())
}
fn viol(dimension: BudgetDimension, limit: u64, observed: u64) -> BudgetViolation {
    BudgetViolation {
        dimension,
        limit,
        observed,
    }
}

impl BudgetUsage {
    pub const ZERO: Self = Self {
        cost_micro_usd: 0,
        input_tokens: 0,
        output_tokens: 0,
        wall_clock_ms: 0,
    };
    pub fn total_tokens(&self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }
    pub fn validate(&self) -> Result<(), CanonicalError> {
        let (a, b, c, d, e) = (
            self.cost_micro_usd,
            self.input_tokens,
            self.output_tokens,
            self.total_tokens(),
            self.wall_clock_ms,
        );
        check_all(&[a, b, c, d, e])
    }
}

impl BudgetSpent {
    pub const ZERO: Self = Self {
        cost_micro_usd: 0,
        input_tokens: 0,
        output_tokens: 0,
        wall_clock_ms: 0,
        steps: 0,
    };
    pub fn total_tokens(&self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }
    pub fn validate(&self) -> Result<(), CanonicalError> {
        let (a, b, c) = (self.cost_micro_usd, self.input_tokens, self.output_tokens);
        check_all(&[a, b, c, self.total_tokens(), self.wall_clock_ms, self.steps])
    }
    pub fn apply_step(&self, u: &BudgetUsage) -> Result<Self, CanonicalError> {
        u.validate()?;
        let next = Self {
            cost_micro_usd: self.cost_micro_usd.saturating_add(u.cost_micro_usd),
            input_tokens: self.input_tokens.saturating_add(u.input_tokens),
            output_tokens: self.output_tokens.saturating_add(u.output_tokens),
            wall_clock_ms: self.wall_clock_ms.saturating_add(u.wall_clock_ms),
            steps: self.steps.saturating_add(1),
        };
        next.validate()?;
        Ok(next)
    }
}

fn pre(d: BudgetDimension, sp: u64, est: u64, lim: Option<u64>) -> Result<(), BudgetViolation> {
    if let Some(l) = lim {
        let p = sp.saturating_add(est);
        if sp > l || p > l || (l > 0 && sp >= l && est == 0) {
            return Err(viol(d, l, p.max(sp)));
        }
    }
    Ok(())
}

fn post(d: BudgetDimension, obs: u64, lim: Option<u64>) -> Result<(), BudgetViolation> {
    if let Some(l) = lim
        && obs > l
    {
        return Err(viol(d, l, obs));
    }
    Ok(())
}

impl BudgetLimit {
    pub const UNLIMITED: Self = Self {
        max_cost_micro_usd: None,
        max_tokens: None,
        max_wall_clock_ms: None,
        max_steps: None,
    };
    pub fn validate(&self) -> Result<(), CanonicalError> {
        let (a, b, c, d) = (
            self.max_cost_micro_usd,
            self.max_tokens,
            self.max_wall_clock_ms,
            self.max_steps,
        );
        for v in [a, b, c, d].into_iter().flatten() {
            validate_safe_u64(v)?;
        }
        Ok(())
    }
    pub fn check_pre_dispatch(
        &self,
        s: &BudgetSpent,
        e: &BudgetUsage,
    ) -> Result<(), BudgetViolation> {
        use BudgetDimension::*;
        if let Some(l) = self.max_steps
            && s.steps >= l
        {
            return Err(viol(Steps, l, s.steps.saturating_add(1)));
        }
        let (mc, mt, mw) = (
            self.max_cost_micro_usd,
            self.max_tokens,
            self.max_wall_clock_ms,
        );
        pre(CostMicroUsd, s.cost_micro_usd, e.cost_micro_usd, mc)?;
        pre(Tokens, s.total_tokens(), e.total_tokens(), mt)?;
        pre(WallClockMs, s.wall_clock_ms, e.wall_clock_ms, mw)
    }
    pub fn check_post_step(&self, s: &BudgetSpent) -> Result<(), BudgetViolation> {
        use BudgetDimension::*;
        post(Steps, s.steps, self.max_steps)?;
        post(CostMicroUsd, s.cost_micro_usd, self.max_cost_micro_usd)?;
        post(Tokens, s.total_tokens(), self.max_tokens)?;
        post(WallClockMs, s.wall_clock_ms, self.max_wall_clock_ms)
    }
}
