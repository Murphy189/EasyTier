use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::Arc,
};

use async_trait::async_trait;
use quanta::Instant;

use crate::{
    config::{P2pPolicyFlags, PeerId},
    foundation::task::ExternalTaskSignal,
    peers::{PeerConnectionOrigin, peer_manager::PeerManagerCore},
    proto::{
        common::{NatType, PeerFeatureFlag},
        peer_rpc::{
            TcpHolePunchRpc, TcpHolePunchRpcClientFactory, UdpHolePunchRpc,
            UdpHolePunchRpcClientFactory,
        },
        rpc_types::{controller::BaseController, handler::Handler},
    },
    tunnel::Tunnel,
};

use super::{
    HolePunchRpcRegistry, HolePunchTunnelSink,
    tcp::{TcpHolePunchPeerSource, TcpPunchCandidate},
    udp::{UdpHolePunchPeerSource, UdpHolePunchRpcSource, UdpPunchCandidate},
};

/// What hole punching still has to do for `peer_id`: whether it can skip
/// the usual punch from the interface the system routes through, and the
/// local IPv4 addresses of other interfaces to punch from.
///
/// Without multipath links planned for the peer, any direct connection
/// makes punching pointless, as upstream. With them, punching serves each
/// IPv4 link that no connection serves yet; hole punching only ever makes
/// IPv4 connections.
fn punch_plan(
    core: &PeerManagerCore,
    peer_id: PeerId,
    feature_flag: Option<&PeerFeatureFlag>,
) -> (bool, Vec<Ipv4Addr>) {
    let Some(missing) = core.missing_multipath_links(peer_id, feature_flag) else {
        return (core.get_peer_map().has_peer(peer_id), Vec::new());
    };
    let v4_links = missing.iter().filter(|link| link.wants_v4());
    let unbound = v4_links.clone().any(|link| link.bind_v4.is_none());
    let mut bound = Vec::new();
    for ip in v4_links.filter_map(|link| link.bind_v4) {
        if !bound.contains(&ip) {
            bound.push(ip);
        }
    }
    (!unbound, bound)
}

#[async_trait]
impl UdpHolePunchPeerSource for PeerManagerCore {
    fn local_peer_id(&self) -> PeerId {
        PeerManagerCore::my_peer_id(self)
    }

    fn p2p_policy_flags(&self) -> P2pPolicyFlags {
        PeerManagerCore::p2p_policy_flags(self)
    }

    async fn candidates(&self) -> Vec<UdpPunchCandidate> {
        let now = Instant::now();
        self.list_route_snapshots()
            .await
            .into_iter()
            .filter_map(|route| {
                let udp_nat_type = route
                    .stun_info
                    .as_ref()
                    .map(|info| info.udp_nat_type)
                    .unwrap_or_default();
                let Ok(udp_nat_type) = crate::proto::common::NatType::try_from(udp_nat_type) else {
                    return None;
                };
                let (has_direct_connection, bound_ipv4s) =
                    punch_plan(self, route.peer_id, route.feature_flag.as_ref());
                Some(UdpPunchCandidate {
                    peer_id: route.peer_id,
                    udp_nat_type,
                    has_direct_connection,
                    bound_ipv4s,
                    feature_flag: route.feature_flag,
                    has_recent_traffic: self.has_recent_traffic(route.peer_id, now),
                })
            })
            .collect()
    }

    fn p2p_demand_notify(&self) -> Arc<ExternalTaskSignal> {
        PeerManagerCore::p2p_demand_notify(self)
    }

    fn is_local_virtual_ip(&self, ip: &IpAddr) -> bool {
        PeerManagerCore::is_local_virtual_ip(self, ip)
    }

    async fn is_easytier_managed_ipv6(&self, ip: &Ipv6Addr) -> bool {
        PeerManagerCore::is_easytier_managed_ipv6(self, ip).await
    }
}

impl UdpHolePunchRpcSource for PeerManagerCore {
    fn local_peer_id(&self) -> PeerId {
        PeerManagerCore::my_peer_id(self)
    }

    fn rpc_stub(
        &self,
        dst_peer_id: PeerId,
    ) -> Box<dyn UdpHolePunchRpc<Controller = BaseController> + Send + Sync + 'static> {
        PeerManagerCore::get_peer_rpc_mgr(self)
            .rpc_client()
            .scoped_client::<UdpHolePunchRpcClientFactory<BaseController>>(
                PeerManagerCore::my_peer_id(self),
                dst_peer_id,
                PeerManagerCore::network_name(self).to_owned(),
            )
    }
}

#[async_trait]
impl HolePunchTunnelSink for PeerManagerCore {
    async fn add_client_tunnel(
        &self,
        tunnel: Box<dyn Tunnel>,
        origin: PeerConnectionOrigin,
    ) -> anyhow::Result<()> {
        self.add_client_tunnel_with_peer_id_hint(tunnel, origin, None)
            .await
            .map(|_| ())
            .map_err(anyhow::Error::from)
    }

    async fn add_server_tunnel(
        &self,
        tunnel: Box<dyn Tunnel>,
        origin: PeerConnectionOrigin,
    ) -> anyhow::Result<()> {
        self.add_tunnel_as_server_with_origin(tunnel, origin)
            .await
            .map(|_| ())
            .map_err(anyhow::Error::from)
    }
}

#[async_trait]
impl TcpHolePunchPeerSource for PeerManagerCore {
    fn local_peer_id(&self) -> PeerId {
        PeerManagerCore::my_peer_id(self)
    }

    fn p2p_policy_flags(&self) -> P2pPolicyFlags {
        PeerManagerCore::p2p_policy_flags(self)
    }

    fn tcp_hole_punching_disabled(&self) -> bool {
        PeerManagerCore::tcp_hole_punching_disabled(self)
    }

    fn p2p_demand_notify(&self) -> Arc<ExternalTaskSignal> {
        PeerManagerCore::p2p_demand_notify(self)
    }

    async fn candidates(&self) -> Vec<TcpPunchCandidate> {
        let now = Instant::now();
        self.list_route_snapshots()
            .await
            .into_iter()
            .map(|route| TcpPunchCandidate {
                // TCP hole punching stays on the interface the system routes
                // through.
                has_direct_connection: punch_plan(self, route.peer_id, route.feature_flag.as_ref())
                    .0,
                peer_id: route.peer_id,
                tcp_nat_type: route
                    .stun_info
                    .as_ref()
                    .map(|info| info.tcp_nat_type)
                    .and_then(|nat_type| NatType::try_from(nat_type).ok())
                    .unwrap_or(NatType::Unknown),
                feature_flag: route.feature_flag,
                has_recent_traffic: self.has_recent_traffic(route.peer_id, now),
            })
            .collect()
    }

    fn rpc_stub(
        &self,
        dst_peer_id: PeerId,
    ) -> Box<dyn TcpHolePunchRpc<Controller = BaseController> + Send + Sync + 'static> {
        PeerManagerCore::get_peer_rpc_mgr(self)
            .rpc_client()
            .scoped_client::<TcpHolePunchRpcClientFactory<BaseController>>(
                PeerManagerCore::my_peer_id(self),
                dst_peer_id,
                PeerManagerCore::network_name(self).to_owned(),
            )
    }
}

#[async_trait]
impl HolePunchRpcRegistry for PeerManagerCore {
    fn register_rpc_service<H>(&self, service: H)
    where
        H: Handler<Controller = BaseController>,
    {
        PeerManagerCore::get_peer_rpc_mgr(self)
            .rpc_server()
            .registry()
            .register(service, PeerManagerCore::network_name(self));
    }

    fn unregister_rpc_service<H>(&self, service: H)
    where
        H: Handler<Controller = BaseController>,
    {
        PeerManagerCore::get_peer_rpc_mgr(self)
            .rpc_server()
            .registry()
            .unregister(service, PeerManagerCore::network_name(self));
    }
}
