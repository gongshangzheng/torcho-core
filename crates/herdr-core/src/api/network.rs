use super::*;

pub(super) fn require_local_network(core: Ctx<'_>, action: &str) -> Result<Arc<crate::network::Network>, RpcError> {
    if from_afar(core) {
        return Err(RpcError::new("denied", format!("{action} from this core's console"), ""));
    }
    core.network().ok_or_else(|| {
        RpcError::new("unavailable", "this core is not connected to a network", "hc login, hc join, or hc network new")
    })
}

fn require_invite_network(
    core: Ctx<'_>,
    action: &str,
) -> Result<(Arc<crate::network::Network>, Option<iroh::EndpointId>), RpcError> {
    let denied = || RpcError::new("denied", format!("{action} from this core's console or a live network admin"), "");
    let peer = if from_afar(core) { Some(core.peer.filter(|p| p.is_live_admin()).ok_or_else(denied)?) } else { None };
    let net = core.network().ok_or_else(|| {
        RpcError::new("unavailable", "this core is not connected to a network", "hc login, hc join, or hc network new")
    })?;
    if peer.is_some_and(|p| !p.same_network(&net)) {
        return Err(denied());
    }
    Ok((net, peer.map(crate::network::Peer::remote_id)))
}

pub(super) async fn network_status(core: Ctx<'_>, _: Empty) -> Result<NetworkStatusResult, RpcError> {
    if from_afar(core) {
        return Err(RpcError::new("denied", "inspect network status from this core's console", ""));
    }
    crate::network::status(core.core)
}

pub(super) async fn network_leave(core: Ctx<'_>, _: Empty) -> Result<NetworkLeaveResult, RpcError> {
    if from_afar(core) {
        return Err(RpcError::new("denied", "leave a network from this core's console", ""));
    }
    core.network_login.cancel();
    crate::network::leave(core.core).await
}

fn require_local_login(core: Ctx<'_>) -> Result<(), RpcError> {
    if from_afar(core) {
        return Err(RpcError::new("denied", "manage login from this core's console", ""));
    }
    Ok(())
}

pub(super) async fn network_login_start(
    core: Ctx<'_>,
    params: NetworkLoginStartParams,
) -> Result<NetworkLoginStartResult, RpcError> {
    require_local_login(core)?;
    core.network_login.start(core, params).await
}

pub(super) async fn network_login_wait(core: Ctx<'_>, _: Empty) -> Result<NetworkLoginWaitResult, RpcError> {
    require_local_login(core)?;
    core.network_login.wait(core).await
}

pub(super) async fn network_login_cancel(core: Ctx<'_>, _: Empty) -> Result<NetworkLoginCancelResult, RpcError> {
    require_local_login(core)?;
    Ok(core.network_login.cancel())
}

pub(super) async fn network_invite_create(
    core: Ctx<'_>,
    p: NetworkInviteCreateParams,
) -> Result<NetworkInviteResult, RpcError> {
    let (net, requester) = require_invite_network(core, "create invites")?;
    net.create_invite_rpc(p, requester).await
}

pub(super) async fn network_invite_list(core: Ctx<'_>, _: Empty) -> Result<NetworkInviteListResult, RpcError> {
    let (net, requester) = require_invite_network(core, "list invites")?;
    Ok(NetworkInviteListResult { invites: net.list_invites(requester) })
}

pub(super) async fn network_invite_cancel(
    core: Ctx<'_>,
    p: NetworkInviteCancelParams,
) -> Result<NetworkInviteCancelResult, RpcError> {
    let (net, requester) = require_invite_network(core, "cancel invites")?;
    Ok(net.cancel_invite_rpc(p.id.as_deref(), requester))
}

pub(super) async fn network_relays(core: Ctx<'_>, p: NetworkRelaysParams) -> Result<NetworkRelaysResult, RpcError> {
    let net = require_local_network(core, "update relays")?;
    net.set_relays_rpc(core.core, p.relays, p.claim_token).await
}

pub(super) async fn machine_access(core: Ctx<'_>, p: MachineAccessParams) -> Result<NetworkAccessResult, RpcError> {
    let net = require_local_network(core, "change member access")?;
    net.set_access_rpc(core.core, p).await
}

pub(super) async fn machine_block(core: Ctx<'_>, p: MachineBlockParams) -> Result<NetworkBlockResult, RpcError> {
    let net = require_local_network(core, "change blocks")?;
    net.block(core.core, &p.machine, p.off)
}

pub(super) async fn machine_list(core: Ctx<'_>, _: Empty) -> Result<MachineListResult, RpcError> {
    let mut machines: Vec<_> = {
        let st = core.lock();
        st.machines.iter().map(|m| crate::remote::view(&st, m)).collect()
    };
    if let Some(net) = core.network() {
        net.merge_machine_views(&mut machines);
    }
    Ok(MachineListResult { machines })
}

pub(super) async fn machine_connect(core: Ctx<'_>, p: MachineParams) -> Result<crate::remote::MachineView, RpcError> {
    let m = {
        let mut st = core.lock();
        let m = crate::remote::outbound(&st, &p.machine, false)
            .cloned()
            .ok_or_else(|| crate::machines::unknown(&st.machines, &p.machine))?;
        use crate::remote::LineState;
        if !matches!(st.lines.get(&m.id), Some(LineState::Connected(_) | LineState::Connecting)) {
            crate::remote::keep_up_locked(core.core, &mut st, m.id.clone());
        }
        m
    };
    crate::remote::dialed(core, &m).await;
    let st = core.lock();
    let saved = crate::remote::current(&st, &m).ok_or_else(|| crate::machines::unknown(&st.machines, &p.machine))?;
    Ok(crate::remote::view(&st, saved))
}

pub(super) async fn machine_rename(
    core: Ctx<'_>,
    p: MachineRenameParams,
) -> Result<crate::machines::Machine, RpcError> {
    let mut st = core.lock();
    let i = st
        .machines
        .iter()
        .position(|m| m.name == p.machine)
        .ok_or_else(|| crate::machines::unknown(&st.machines, &p.machine))?;
    if st.machines[i].is_network() {
        return Err(RpcError::new("denied", "this machine's name comes from the network", "hc network status"));
    }
    if p.new_name != p.machine {
        free_name(core, &st, &p.new_name, Some(&st.machines[i].id))?;
    }
    let id = st.machines[i].id.clone();
    st.machines[i].name = p.new_name.clone();
    if p.new_name != p.machine {
        crate::remote::assign_peer_name(core, &mut st, &id, &p.new_name);
        crate::remote::rename_mirror(core, &mut st, &id, &p.machine, &p.new_name);
    }
    crate::machines::save(&core.paths.state, &st.machines);
    Ok(st.machines[i].clone())
}

pub(super) async fn machine_rm(core: Ctx<'_>, p: MachineRmParams) -> Result<RemoveResult, RpcError> {
    let net = core.network();
    let net_member = match net.as_ref().filter(|_| !p.ssh_only) {
        Some(net) => match net.match_member(&p.machine) {
            Ok(found) => found,
            Err(msg) => return Err(RpcError::invalid_params(msg).with_hint("see `hc machine ls`")),
        },
        None => None,
    };

    let (ssh_match, net_machine_key) = {
        let st = core.lock();
        let ssh_match = st.machines.iter().any(|m| !m.is_network() && m.name == p.machine);
        let net_machine_key = st
            .machines
            .iter()
            .find(|m| !p.ssh_only && m.is_network() && m.name == p.machine)
            .and_then(|m| m.target.strip_prefix(crate::network::TARGET).map(str::to_string));
        (ssh_match, net_machine_key)
    };

    let network_target = net_machine_key.or_else(|| net_member.map(|k| k.to_string()));
    if ssh_match && network_target.is_some() {
        return Err(RpcError::invalid_params(format!(
            "{:?} matches both an SSH machine and a network device",
            p.machine
        ))
        .with_hint(
            "pass a key prefix to revoke the network device, or use `hc machine rm --ssh` to remove the SSH entry",
        ));
    }

    if ssh_match {
        let mut st = core.lock();
        let i = st
            .machines
            .iter()
            .position(|m| !m.is_network() && m.name == p.machine)
            .ok_or_else(|| crate::machines::unknown(&st.machines, &p.machine))?;
        let gone = st.machines.remove(i);
        crate::remote::forget(core, &mut st, &gone.id);
        crate::machines::save(&core.paths.state, &st.machines);
        let last_on_target = !st.machines.iter().any(|m| m.target == gone.target);
        drop(st);
        if last_on_target {
            crate::machines::logout(&core.paths, gone.reach());
        }
        if let Some(net) = net {
            net.sync_machines(core.core);
        }
        return Ok(RemoveResult { removed: gone.name });
    }

    if let (Some(net), Some(target)) = (net, network_target) {
        if from_afar(core) {
            return Err(RpcError::new("denied", "revoke network devices from this core's console", ""));
        }
        let revoked = net.revoke_member_rpc(core.core, &target).await?;
        return Ok(RemoveResult { removed: revoked.name });
    }

    Err(crate::machines::unknown(&core.lock().machines, &p.machine))
}
