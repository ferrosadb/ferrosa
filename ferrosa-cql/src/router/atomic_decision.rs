//! Conditional UPDATE batches and arithmetic blocks make one validated
//! decision. Reads enter the transaction's read set before their values
//! influence either a condition or a staged mutation.
use super::*;
use crate::txn_registry::CqlTxnId;
use ferrosa_storage::accord::TransactionRead;

pub(super) fn arithmetic(s: &Statement) -> bool {
    matches!(s, Statement::Update(u) if u.assignments.iter().any(|a| matches!(a, Assignment::Add {column, lhs:Some(lhs), ..} | Assignment::Sub {column, lhs:Some(lhs), ..} if column == lhs)))
}

fn unsupported() -> CqlError {
    crate::error::CqlErrorKind::ConditionalUnsupported {
        scope: "a BATCH statement outside a single partition of UPDATEs",
    }
    .into()
}

fn read_for(u: &UpdateStatement, meta: &TableMetadata) -> Result<SelectStatement, CqlError> {
    let keys = meta
        .partition_key
        .iter()
        .chain(meta.clustering_key.iter().map(|(name, _)| name));
    if keys.clone().count() != u.where_clauses.len()
        || !keys.clone().all(|key| {
            u.where_clauses.iter().any(|w| {
                &w.column == key
                    && w.op == ComparisonOp::Eq
                    && !w.token_fn
                    && matches!(
                        w.value,
                        Term::IntegerLiteral(_)
                            | Term::StringLiteral(_)
                            | Term::UuidLiteral(_)
                            | Term::BoolLiteral(_)
                            | Term::BlobLiteral(_)
                            | Term::LargeInteger(_)
                            | Term::FloatLiteral(_)
                            | Term::ExactFloat(_)
                    )
            })
        })
    {
        return Err(CqlError::Invalid(
            "an atomic UPDATE requires equality on the full primary key".into(),
        ));
    }
    Ok(SelectStatement {
        keyspace: u.keyspace.clone(),
        table: u.table.clone(),
        columns: meta
            .columns
            .keys()
            .cloned()
            .map(SelectColumn::Column)
            .collect(),
        where_clauses: u.where_clauses.clone(),
        partition_selection: None,
        json: false,
        distinct: false,
        order_by: vec![],
        limit: None,
        allow_filtering: false,
        ann_of: None,
        geo_nearest: None,
        geo_predicates: vec![],
    })
}

pub(super) struct Member<'a> {
    update: &'a UpdateStatement,
    select: SelectStatement,
    read: TransactionRead,
}

fn validate_assignments(
    u: &UpdateStatement,
    meta: &TableMetadata,
    batch: bool,
) -> Result<(), CqlError> {
    let mut columns = std::collections::HashSet::new();
    for assignment in &u.assignments {
        let name = match assignment {
            Assignment::Simple { column, .. } => column,
            Assignment::Add {
                column,
                lhs: Some(lhs),
                ..
            }
            | Assignment::Sub {
                column,
                lhs: Some(lhs),
                ..
            } if !batch && column == lhs => column,
            _ => {
                return Err(CqlError::Invalid(
                    "expected a scalar assignment or integer self-update".into(),
                ))
            }
        };
        if !columns.insert(name)
            || !meta
                .columns
                .get(name)
                .is_some_and(|m| m.kind == ColumnKind::Regular)
        {
            return Err(CqlError::Invalid(format!(
                "invalid or repeated UPDATE target {name}"
            )));
        }
    }
    Ok(())
}

/// Validate the entire statement before allowing a failed condition to return
/// any row. In particular a false IF cannot hide a cross-partition batch.
pub(super) fn members<'a>(
    state: &SharedState,
    ctx: &RequestContext<'_>,
    statements: &'a [Statement],
    batch: bool,
) -> Result<Vec<Member<'a>>, CqlError> {
    for stmt in statements {
        authorize_conditional_statement(state, ctx, stmt)?;
    }
    let snap = state.schema.snapshot();
    let mut members: Vec<Member<'a>> = Vec::new();
    let mut targets = std::collections::HashSet::new();
    for stmt in statements {
        let Statement::Update(u) = stmt else {
            return Err(if batch {
                unsupported()
            } else {
                CqlError::Invalid("arithmetic blocks require UPDATE statements".into())
            });
        };
        let ks = resolve_keyspace(&u.keyspace, ctx.current_keyspace)?;
        check_write_permission(state, ctx, ks, &u.table, true)?;
        refuse_client_timestamp_in_transaction(stmt)?;
        let meta = snap
            .tables
            .get(&(ks.into(), u.table.clone()))
            .ok_or_else(|| CqlError::Invalid(format!("unknown table {ks}.{}", u.table)))?;
        let select = read_for(u, meta)?;
        let read = transaction_read_of(state, ctx, &select)
            .ok_or_else(|| CqlError::Invalid("invalid partition key in atomic UPDATE".into()))?;
        if batch && members.first().is_some_and(|m| m.read != read) {
            return Err(unsupported());
        }
        let ck_names: Vec<_> = meta.clustering_key.iter().map(|(n, _)| n.clone()).collect();
        let ck = statement_clustering_values(
            "UPDATE",
            &u.where_clauses,
            &ck_names,
            meta,
            ks,
            &state.schema,
        )?;
        validate_assignments(u, meta, batch)?;
        let row_key = bridge::build_row(&[], &ck, 0, None).clustering;
        if !targets.insert((
            read.keyspace.clone(),
            read.table.clone(),
            read.key.clone(),
            row_key,
        )) {
            return Err(CqlError::Invalid(
                "repeated row in atomic UPDATE block".into(),
            ));
        }
        members.push(Member {
            update: u,
            select,
            read,
        });
    }
    Ok(members)
}

pub(super) async fn stage(
    state: &SharedState,
    ctx: &RequestContext<'_>,
    id: CqlTxnId,
    plans: Vec<Member<'_>>,
) -> Result<Option<BytesMut>, CqlError> {
    let owner = ctx.auth.role.as_str();
    let read_ctx = RequestContext {
        auth: ctx.auth,
        current_keyspace: ctx.current_keyspace,
        consistency: ConsistencyLevel::Quorum,
        serial_consistency: None,
        paging: crate::paging::PagingParams::default(),
        client_address: ctx.client_address.clone(),
        protocol_version: ctx.protocol_version,
    };
    let mut registered = std::collections::HashSet::new();
    for Member {
        update,
        select,
        read,
    } in plans
    {
        let ks = &read.keyspace;
        if registered.insert((ks.clone(), read.table.clone(), read.key.clone())) {
            let accord = matches!(
                state.txn_registry.lock().snapshot_of(id, owner),
                Some((_, crate::session::SnapshotOrigin::Accord))
            );
            if accord {
                await_open_transaction_fence(
                    state,
                    ks,
                    &read.table,
                    ferrosa_cluster::txn_fence::TRANSACTION_FENCE_WAIT,
                )
                .await?;
            }
            if !hold_read_row_to_snapshot(state, owner, id, &read)? {
                return Err(CqlError::ReadConflict(
                    "a write overlapped an atomic read; retry".into(),
                ));
            }
            state.txn_registry.lock().stage_read(
                id,
                owner,
                std::time::Instant::now(),
                read.clone(),
            )?;
        }
        let snap = state.schema.snapshot();
        let meta = snap
            .tables
            .get(&(ks.clone(), read.table.clone()))
            .ok_or_else(|| CqlError::Invalid("atomic UPDATE table disappeared".into()))?;
        let conditions = crate::lwt_condition::resolve_conditions(&update.if_conditions, |name| {
            condition_column(&state.schema, ks, meta, name)
        })?;
        let table_id = TableId::new(ks, &read.table);
        let (raw, stored) = state
            .engine
            .read_with_layout_async(&table_id, || route_select_raw(state, &read_ctx, &select))
            .await?;
        // The SELECT decodes storage by `meta`'s column positions, and the
        // value it returns is what this block writes back.
        if stored != ColumnLayout::for_table(meta)? {
            return Err(
                ferrosa_common::Error::from(ferrosa_common::ErrorKind::SchemaChanged {
                    table: table_id.to_string(),
                    detail: "storage has not taken the last ALTER yet".into(),
                })
                .into(),
            );
        }
        if raw.rows.len() > 1
            || raw.paging_state.is_some()
            || !raw.column_names.iter().eq(meta.columns.keys())
        {
            return Err(CqlError::Invalid(
                "atomic read did not resolve to one row with stable columns".into(),
            ));
        }
        let existing = raw.rows.first();
        let lookup = existing.map(|row| {
            move |name: &str| {
                meta.columns
                    .get_index_of(name)
                    .and_then(|i| row[i].as_ref())
            }
        });
        if !crate::accord_router::if_conditions_hold(&conditions, update.if_exists, lookup) {
            return Ok(Some(encode_lwt_applied(
                false,
                ks,
                &read.table,
                meta,
                &state.schema,
                existing.map(Vec::as_slice),
                &update.if_conditions,
            )?));
        }
        let mut resolved = update.clone();
        resolved.if_conditions.clear();
        resolved.if_exists = false;
        let mut operands = Vec::new();
        for a in &update.assignments {
            if let Assignment::Add { column, .. } | Assignment::Sub { column, .. } = a {
                let value = lookup
                    .and_then(|get| get(column))
                    .ok_or_else(|| CqlError::Invalid(format!("no integer value for {column}")))?;
                operands.push((column.clone(), value.clone()));
            }
        }
        let stmt = resolve_bound_operands(&Statement::Update(resolved), &operands)?;
        stage_dml(state, ctx, owner, std::time::Instant::now(), id, &stmt)?;
    }
    Ok(None)
}

pub(super) async fn execute(
    state: &SharedState,
    ctx: &RequestContext<'_>,
    statements: &[Statement],
    batch: bool,
    timeout: Option<u64>,
    rollback: bool,
) -> Result<BytesMut, CqlError> {
    let plans = members(state, ctx, statements, batch)?;
    let first = plans
        .first()
        .ok_or_else(|| CqlError::Invalid("empty UPDATE block".into()))?;
    let (ks, table) = (first.read.keyspace.clone(), first.read.table.clone());
    let owner = ctx.auth.role.as_str();
    let mut shim = None;
    begin_transaction(state, owner, &mut shim, std::time::Instant::now(), timeout).await?;
    let id = shim.expect("BEGIN returned its transaction id");
    let decision = stage(state, ctx, id, plans).await;
    if rollback || !matches!(decision, Ok(None)) {
        rollback_transaction(state, owner, &mut shim, None)?;
        return match decision? {
            Some(body) if batch => Ok(body),
            Some(_) => Err(CqlError::Invalid(
                "transaction condition failed; nothing applied".into(),
            )),
            None => Ok(result::encode_void()),
        };
    }
    commit_transaction(
        state,
        owner,
        &mut shim,
        std::time::Instant::now(),
        None,
        CommitReply::Acknowledgment,
    )
    .await?;
    if batch {
        Ok(result::encode_rows(
            &["[applied]".into()],
            &[CqlType::Boolean],
            &ks,
            &table,
            &[vec![Some(CqlValue::Boolean(true))]],
        ))
    } else {
        Ok(result::encode_void())
    }
}
