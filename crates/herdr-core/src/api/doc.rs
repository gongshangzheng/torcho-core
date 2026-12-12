use super::*;
use crate::paths::write_atomic;

pub(super) async fn doc_get(core: Ctx<'_>, p: DocGetParams) -> Result<DocGetResult, RpcError> {
    crate::addr::check_name(&p.name)?;
    Ok(core.lock().docs.get(&p.name).cloned().unwrap_or_default())
}

pub(super) async fn doc_set(core: Ctx<'_>, p: DocSetParams) -> Result<DocSetResult, RpcError> {
    crate::addr::check_name(&p.name)?;
    let mut st = core.lock();
    set_in_state(core, &mut st, &p.name, p.value, p.version)
}

/// Write one document at the given version: the single write path, shared by
/// `doc.set` and the orchestration publisher, so both have the same size cap,
/// version check, atomic persist, and doc event.
pub(crate) fn set_in_state(
    core: &Core,
    st: &mut crate::runtime::State,
    name: &str,
    value: serde_json::Value,
    version: u64,
) -> Result<DocSetResult, RpcError> {
    crate::addr::check_name(name)?;
    if serde_json::to_vec(&value).map_err(|e| RpcError::invalid_params(e.to_string()))?.len() > 1024 * 1024 {
        return Err(RpcError::invalid_params("document exceeds 1 MiB of JSON"));
    }
    let name = name.to_string();
    let current = st.docs.get(&name).map_or(0, |d| d.version);
    if version != current {
        return Err(RpcError::new(
            "conflict",
            format!("document {name:?} is at version {current}, not {version}"),
            "read doc.get and retry with its version",
        ));
    }
    let version = current.checked_add(1).ok_or_else(|| RpcError::internal("document version exhausted"))?;
    let previous = st.docs.insert(name.clone(), DocGetResult { value, version });
    let bytes = serde_json::to_vec(&st.docs).expect("documents serialize");
    if let Err(e) = write_atomic(&core.paths.state.join("docs.json"), &bytes) {
        match previous {
            Some(doc) => {
                st.docs.insert(name, doc);
            }
            None => {
                st.docs.remove(&name);
            }
        }
        return Err(RpcError::internal(format!("cannot save document: {e}")));
    }
    core.doc_event(st, &name, json!({"name": name, "version": version}), None);
    Ok(DocSetResult { version })
}
