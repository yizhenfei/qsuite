use super::*;
use qsuite_storage::{
    sqlite::SqlitePool,
    tasks::{AutoscalerEvent, CloudInstanceOp, SystemAlert, TaskStore},
};

const RECLAIM_GRACE_SECS: i64 = 30;
const RECLAIMED_ERROR_MESSAGE: &str = "云端实例已消失（Spot 抢占或外部释放）";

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
    pub fn detect_reclaimed(&self, instances: &[CloudInstance]) -> Result<Vec<CloudInstanceOp>> {
        let now = Utc::now();
        let live: HashSet<&str> = instances.iter().map(|i| i.instance_id.as_str()).collect();
        let rows = self
            .pool
            .read()
            .prepare(
                "SELECT c.* FROM cloud_instance_ops c
                 WHERE c.provider='aliyun'
                   AND c.op_kind='create'
                   AND c.status='confirmed'
                   AND c.cloud_instance_id IS NOT NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM cloud_instance_ops t
                       WHERE t.provider='aliyun'
                         AND t.cloud_instance_id=c.cloud_instance_id
                         AND t.op_kind IN ('delete','reclaimed')
                         AND t.status IN ('pending','accepted','confirmed')
                   )
                 ORDER BY c.updated_at DESC",
            )?
            .query_map([], CloudInstanceOp::from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut seen = HashSet::new();
        Ok(rows
            .into_iter()
            .filter(|op| {
                op.cloud_instance_id.as_deref().is_some_and(|id| {
                    !live.contains(id)
                        && chrono::DateTime::parse_from_rfc3339(&op.updated_at)
                            .is_ok_and(|t| (now - t.to_utc()).num_seconds() >= RECLAIM_GRACE_SECS)
                        && seen.insert(id.to_owned())
                })
            })
            .collect())
    }
    pub fn record_reclaimed(
        &self,
        ops: &[CloudInstanceOp],
        d: &AutoscalerDecisionSnapshot,
    ) -> Result<()> {
        let entries: Vec<(&str, &CloudInstanceOp)> = ops
            .iter()
            .filter_map(|op| op.cloud_instance_id.as_deref().map(|id| (id, op)))
            .collect();
        if entries.is_empty() {
            return Ok(());
        }
        let now_dt = Utc::now();
        let now = now_dt.to_rfc3339();
        let ts_micros = now_dt.timestamp_micros();
        let tasks: std::collections::BTreeSet<_> =
            d.demand.work.iter().filter_map(|w| w.task_id).collect();
        let related_task_ids_json = Some(serde_json::to_string(&tasks)?);
        let inserted = self.pool.write_tx(
            |tx| -> qsuite_storage::Result<Vec<(&str, &CloudInstanceOp)>> {
                let mut inserted = Vec::new();
                for &(id, op) in &entries {
                    let already_closed: bool = tx.query_row(
                        "SELECT EXISTS(
                             SELECT 1 FROM cloud_instance_ops
                             WHERE provider='aliyun'
                               AND cloud_instance_id=?1
                               AND op_kind IN ('delete','reclaimed')
                               AND status IN ('pending','accepted','confirmed')
                         )",
                        [id],
                        |r| r.get(0),
                    )?;
                    if already_closed {
                        continue;
                    }
                    let mut suffix = 0u64;
                    let mut reclaimed = CloudInstanceOp {
                        op_id: String::new(),
                        config_version: self.version,
                        op_kind: "reclaimed".into(),
                        provider: "aliyun".into(),
                        billing_kind: op.billing_kind.clone(),
                        instance_type: op.instance_type.clone(),
                        cloud_instance_id: Some(id.to_owned()),
                        status: "confirmed".into(),
                        error_message: Some(RECLAIMED_ERROR_MESSAGE.into()),
                        created_at: now.clone(),
                        updated_at: now.clone(),
                    };
                    loop {
                        reclaimed.op_id = if suffix == 0 {
                            format!("reclaim:{id}")
                        } else {
                            format!("reclaim:{id}:{ts_micros}-{suffix}")
                        };
                        if TaskStore::insert_cloud_instance_op_if_absent_in(tx, &reclaimed)? {
                            break;
                        }
                        suffix += 1;
                    }
                    inserted.push((id, op));
                }
                if !inserted.is_empty() {
                    let ids: Vec<&str> = inserted.iter().map(|(id, _)| *id).collect();
                    let event = AutoscalerEvent {
                        event_id: 0,
                        action: "reclaimed".into(),
                        reason: "external_reclaim".into(),
                        demand_core_secs: d.demand_core_secs,
                        existing_capacity_core_secs: d.existing_capacity_core_secs,
                        gap_core_secs: d.gap_core_secs,
                        gap_duration_secs: d.gap_duration_secs as i64,
                        target_delta: -(ids.len() as i64),
                        related_task_ids_json: related_task_ids_json.clone(),
                        instance_ids_json: Some(
                            serde_json::to_string(&ids).unwrap_or_else(|_| "[]".into()),
                        ),
                        created_at: now.clone(),
                    };
                    TaskStore::record_autoscaler_event_in(tx, &event)?;
                }
                Ok(inserted)
            },
        )?;
        for (id, op) in inserted {
            tracing::warn!(
                instance_id = id,
                instance_type = op.instance_type.as_deref().unwrap_or("unknown"),
                billing_kind = op.billing_kind.as_deref().unwrap_or("unknown"),
                "cloud instance vanished externally; recording reclaimed terminal op"
            );
        }
        Ok(())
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
