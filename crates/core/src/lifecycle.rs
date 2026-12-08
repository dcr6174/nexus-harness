//! Run lifecycle state machine.
//!
//! `accepted -> queued -> running -> (waiting_for_tool -> running)* ->
//! completed | failed | cancelled`.

use serde::{Deserialize, Serialize};

/// State of a single run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Accepted,
    Queued,
    Running,
    WaitingForTool,
    Completed,
    Failed,
    Cancelled,
}

impl RunState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunState::Completed | RunState::Failed | RunState::Cancelled
        )
    }

    /// Whether `self -> next` is a legal transition.
    pub fn can_transition_to(self, next: RunState) -> bool {
        use RunState::*;
        match (self, next) {
            (Accepted, Queued) => true,
            (Queued, Running) => true,
            (Running, WaitingForTool) => true,
            (WaitingForTool, Running) => true,
            // Any non-terminal state may fail or be cancelled.
            (s, Failed | Cancelled) if !s.is_terminal() => true,
            (Running, Completed) => true,
            _ => false,
        }
    }
}

/// Rejected lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid run state transition {from:?} -> {to:?}")]
pub struct InvalidTransition {
    pub from: RunState,
    pub to: RunState,
}

/// Tracks the state of one run and enforces legal transitions.
#[derive(Debug, Clone)]
pub struct Lifecycle {
    state: RunState,
    history: Vec<RunState>,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl Lifecycle {
    pub fn new() -> Self {
        Self {
            state: RunState::Accepted,
            history: vec![RunState::Accepted],
        }
    }

    pub fn state(&self) -> RunState {
        self.state
    }

    pub fn history(&self) -> &[RunState] {
        &self.history
    }

    pub fn advance(&mut self, next: RunState) -> Result<(), InvalidTransition> {
        if !self.state.can_transition_to(next) {
            return Err(InvalidTransition {
                from: self.state,
                to: next,
            });
        }
        self.state = next;
        self.history.push(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn happy_path_with_tool_wait() {
        let mut lc = Lifecycle::new();
        for s in [
            RunState::Queued,
            RunState::Running,
            RunState::WaitingForTool,
            RunState::Running,
            RunState::Completed,
        ] {
            lc.advance(s).expect("legal transition");
        }
        assert_eq!(lc.state(), RunState::Completed);
        assert_eq!(lc.history().len(), 6);
    }

    #[test]
    fn terminal_states_are_final() {
        let mut lc = Lifecycle::new();
        lc.advance(RunState::Cancelled)
            .expect("cancel from accepted");
        assert!(lc.advance(RunState::Running).is_err());
        assert!(lc.advance(RunState::Failed).is_err());
    }

    #[test]
    fn cannot_skip_queue_or_complete_early() {
        assert!(!RunState::Accepted.can_transition_to(RunState::Running));
        assert!(!RunState::Queued.can_transition_to(RunState::Completed));
        assert!(!RunState::WaitingForTool.can_transition_to(RunState::Completed));
    }
}
