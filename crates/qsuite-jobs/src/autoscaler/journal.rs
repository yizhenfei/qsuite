use super::*;
use qsuite_storage::{
    sqlite::SqlitePool,
    tasks::{AutoscalerEvent, CloudInstanceOp, SystemAlert, TaskStore},
};

pub(super) struct Journal {
    pub pool: SqlitePool,
    pub version: i64,
}

fn alert(
    tx: &rusqlite::Transaction<'_>,
    reason: &str,
    active: bool,
    detail_json: Option<String>,
) -> qsuite_storage::Result<()> {
    let now = Utc::now().to_rfc3339();
    TaskStore::upsert_or_resolve_alert_in(
        tx,
        &SystemAlert {
            alert_id: 0,
            target_kind: "autoscaler".into(),
            target_id: "aliyun".into(),
            alert_reason: reason.into(),
            severity: "warning".into(),
            status: if active { "active" } else { "resolved" }.into(),
            occurrence_count: 1,
            first_seen_at: now.clone(),
            last_seen_at: now,
            resolved_at: None,
            detail_json,
        },
    )?;
    Ok(())
}

impl Journal {
    pub fn begin(
        &self,
        id: &str,
        billing: &str,
        ty: &str,
        instance: Option<&str>,
    ) -> Result<CloudInstanceOp> {
        let now = Utc::now().to_rfc3339();
        let op = CloudInstanceOp {
            op_id: id.into(),
            config_version: self.version,
            op_kind: if instance.is_some() {
                "delete"
            } else {
                "create"
            }
            .into(),
            provider: "aliyun".into(),
            billing_kind: Some(billing.into()),
            instance_type: Some(ty.into()),
            cloud_instance_id: instance.map(String::from),
            status: "pending".into(),
            error_message: None,
            created_at: now.clone(),
            updated_at: now,
        };
        self.save(&op)?;
        Ok(op)
    }
    fn save(&self, op: &CloudInstanceOp) -> Result<()> {
        self.pool
            .write_tx(|tx| TaskStore::upsert_cloud_instance_op_in(tx, op))?;
        Ok(())
    }
    pub fn finish(
        &self,
        mut op: CloudInstanceOp,
        status: &str,
        error: Option<String>,
    ) -> Result<()> {
        op.status = status.into();
        op.error_message = error;
        op.updated_at = Utc::now().to_rfc3339();
        self.save(&op)
    }
    pub fn reconcile(&self, instances: &[CloudInstance]) -> Result<Vec<CloudInstanceOp>> {
        let ops = self.pool.read()
            .prepare("SELECT * FROM cloud_instance_ops WHERE provider='aliyun' AND status IN ('pending','accepted')")?
            .query_map([], CloudInstanceOp::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut pending = vec![];
        for mut op in ops {
            let found = instances.iter().find(|i| {
                op.cloud_instance_id.as_ref() == Some(&i.instance_id)
                    || (op.op_kind == "create" && i.tags.get("qsuite:op_id") == Some(&op.op_id))
            });
            match (op.op_kind.as_str(), found) {
                ("create", Some(inst)) => op.cloud_instance_id = Some(inst.instance_id.clone()),
                ("delete", None) => {}
                _ => {
                    pending.push(op);
                    continue;
                }
            }
            self.finish(op, "confirmed", None)?;
        }
        Ok(pending)
    }
    pub fn audit(
        &self,
        d: &AutoscalerDecisionSnapshot,
        delete: &[CloudInstance],
        cap_alert: bool,
        record_event: bool,
    ) -> Result<()> {
        let event = if record_event {
            let tasks: std::collections::BTreeSet<_> =
                d.demand.work.iter().filter_map(|w| w.task_id).collect();
            let ids: Vec<_> = delete.iter().map(|i| &i.instance_id).collect();
            Some(AutoscalerEvent {
                event_id: 0,
                action: if d.requested_instances > 0 {
                    "create"
                } else if !ids.is_empty() {
                    "delete"
                } else {
                    "hold"
                }
                .into(),
                reason: d.reason.clone(),
                demand_core_secs: d.demand_core_secs,
                existing_capacity_core_secs: d.existing_capacity_core_secs,
                gap_core_secs: d.gap_core_secs,
                gap_duration_secs: d.gap_duration_secs as i64,
                target_delta: d.requested_instances as i64 - ids.len() as i64,
                related_task_ids_json: Some(serde_json::to_string(&tasks)?),
                instance_ids_json: Some(serde_json::to_string(&ids)?),
                created_at: Utc::now().to_rfc3339(),
            })
        } else {
            None
        };
        self.pool.write_tx(|tx| -> qsuite_storage::Result<()> {
            if let Some(event) = &event {
                TaskStore::record_autoscaler_event_in(tx, event)?;
            }
            alert(tx, "capacity_capped", cap_alert, None)
        })?;
        Ok(())
    }
    pub fn failure_alert(&self, active: bool, detail: Option<&str>) -> Result<()> {
        let detail_json = if active {
            detail
                .filter(|msg| !msg.is_empty())
                .map(|msg| serde_json::json!({ "error": msg }).to_string())
        } else {
            None
        };
        self.pool
            .write_tx(|tx| alert(tx, "cloud_op_failed", active, detail_json))?;
        Ok(())
    }
}
