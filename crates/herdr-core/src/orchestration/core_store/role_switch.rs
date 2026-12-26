use super::*;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoleSwitchIntentStatus {
    Pending,
    Applied,
    FailedClosed,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct RoleSwitchIntent {
    pub intent_id: String,
    pub agent_uuid: String,
    pub role_name: String,
    pub status: RoleSwitchIntentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub recorded_ms: u64,
}

impl CoreStore {
    pub fn record_role_switch_intent(&mut self, intent: RoleSwitchIntent) -> Result<(), RpcError> {
        if self.has_incomplete_role_switch(&intent.agent_uuid) {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("agent {} already has an incomplete role-switch intent", intent.agent_uuid),
                "reconcile or clear the incomplete role-switch intent before switching again",
            ));
        }
        self.state.role_switch_intents.insert(intent.intent_id.clone(), intent);
        Ok(())
    }

    pub fn complete_role_switch_intent(&mut self, intent_id: &str) {
        if let Some(intent) = self.state.role_switch_intents.get_mut(intent_id) {
            intent.status = RoleSwitchIntentStatus::Applied;
            intent.last_error = None;
        }
    }

    pub fn fail_role_switch_intent(&mut self, intent_id: &str, reason: impl Into<String>) {
        if let Some(intent) = self.state.role_switch_intents.get_mut(intent_id) {
            intent.status = RoleSwitchIntentStatus::FailedClosed;
            intent.last_error = Some(reason.into());
        }
    }

    pub fn remove_role_switch_intent(&mut self, intent_id: &str) {
        self.state.role_switch_intents.remove(intent_id);
    }

    pub fn has_incomplete_role_switch(&self, agent_uuid: &str) -> bool {
        self.state.role_switch_intents.values().any(|intent| {
            intent.agent_uuid == agent_uuid
                && matches!(intent.status, RoleSwitchIntentStatus::Pending | RoleSwitchIntentStatus::FailedClosed)
        })
    }

    pub fn reconcile_role_switch_intents(&mut self) -> usize {
        let mut failed = 0;
        for intent in self.state.role_switch_intents.values_mut() {
            if intent.status == RoleSwitchIntentStatus::Pending {
                intent.status = RoleSwitchIntentStatus::FailedClosed;
                intent.last_error = Some("interrupted during role switch; recovery required".into());
                failed += 1;
            }
        }
        failed
    }

    pub fn enqueue_role_switch_notification(&mut self, target_key: &str, notice: String) {
        self.state.queued_notifications.entry(target_key.into()).or_default().push(notice);
    }

    pub fn take_queued_notifications(&mut self, target_keys: &[String]) -> Vec<(String, String)> {
        let mut taken = Vec::new();
        for key in target_keys {
            if let Some(notices) = self.state.queued_notifications.remove(key) {
                for notice in notices {
                    taken.push((key.clone(), notice));
                }
            }
        }
        taken
    }

    pub fn restore_queued_notifications(&mut self, taken: Vec<(String, String)>) {
        for (key, notice) in taken.into_iter().rev() {
            self.state.queued_notifications.entry(key).or_default().insert(0, notice);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_switch_intents_block_duplicates_and_reconcile_pending_to_failed_closed() {
        let mut store = CoreStore::empty();
        let intent = RoleSwitchIntent {
            intent_id: "sw-1".into(),
            agent_uuid: "a1".into(),
            role_name: "Verifier".into(),
            status: RoleSwitchIntentStatus::Pending,
            last_error: None,
            recorded_ms: 10,
        };
        store.record_role_switch_intent(intent.clone()).unwrap();
        assert!(store.has_incomplete_role_switch("a1"));
        assert_eq!(store.record_role_switch_intent(intent).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
        assert_eq!(store.reconcile_role_switch_intents(), 1);
        assert_eq!(store.state().role_switch_intents["sw-1"].status, RoleSwitchIntentStatus::FailedClosed);
        assert!(store.has_incomplete_role_switch("a1"));
        store.complete_role_switch_intent("sw-1");
        assert!(!store.has_incomplete_role_switch("a1"));
    }

    #[test]
    fn queued_notifications_round_trip_on_take_and_restore() {
        let mut store = CoreStore::empty();
        store.enqueue_role_switch_notification("t1", "first".into());
        store.enqueue_role_switch_notification("a1", "second".into());
        let taken = store.take_queued_notifications(&["t1".into(), "a1".into()]);
        assert_eq!(taken, vec![("t1".into(), "first".into()), ("a1".into(), "second".into())]);
        assert!(store.take_queued_notifications(&["t1".into(), "a1".into()]).is_empty());
        store.restore_queued_notifications(taken);
        let again = store.take_queued_notifications(&["t1".into(), "a1".into()]);
        assert_eq!(again, vec![("t1".into(), "first".into()), ("a1".into(), "second".into())]);
    }
}
