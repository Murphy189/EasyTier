use std::net::Ipv4Addr;

use crate::{
    config::{P2pPolicyFlags, PeerId},
    proto::common::{NatType, PeerFeatureFlag},
};

use super::{
    super::policy::{should_background_p2p_with_peer, should_try_p2p_with_peer},
    UdpNatType,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdpPunchCandidate {
    pub peer_id: PeerId,
    pub udp_nat_type: NatType,
    pub feature_flag: Option<PeerFeatureFlag>,
    /// The peer needs no hole punching from the interface the system
    /// routes through.
    pub has_direct_connection: bool,
    /// Local IPv4 addresses, one per other interface, that multipath still
    /// wants a hole-punched connection from.
    pub bound_ipv4s: Vec<Ipv4Addr>,
    pub has_recent_traffic: bool,
}

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub struct UdpPunchTaskInfo {
    pub dst_peer_id: PeerId,
    pub dst_nat_type: UdpNatType,
    pub my_nat_type: UdpNatType,
    /// Punch from a socket bound to this local address, with the cone
    /// method, instead of from the interface the system routes through.
    pub bind_v4: Option<Ipv4Addr>,
}

pub fn collect_udp_punch_tasks<I, F>(
    my_peer_id: PeerId,
    my_nat_type: UdpNatType,
    policy: P2pPolicyFlags,
    candidates: I,
    is_blacklisted: F,
) -> Vec<UdpPunchTaskInfo>
where
    I: IntoIterator<Item = UdpPunchCandidate>,
    F: Fn(PeerId) -> bool,
{
    candidates
        .into_iter()
        .flat_map(|candidate| {
            let static_allowed = should_background_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.lazy_p2p,
                policy.disable_p2p,
                policy.need_p2p,
            );
            let dynamic_allowed = should_try_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.disable_p2p,
                policy.need_p2p,
            ) && candidate.has_recent_traffic;
            let peer_id = candidate.peer_id;
            if !static_allowed && !dynamic_allowed || is_blacklisted(peer_id) {
                return Vec::new();
            }

            let peer_nat_type: UdpNatType = candidate.udp_nat_type.into();
            let mut tasks = Vec::new();
            if !candidate.has_direct_connection
                && !my_nat_type.is_open()
                && my_nat_type.can_punch_hole_as_client(
                    peer_nat_type,
                    my_peer_id,
                    peer_id,
                    policy.disable_sym_hole_punching,
                )
            {
                tasks.push(UdpPunchTaskInfo {
                    dst_peer_id: peer_id,
                    dst_nat_type: peer_nat_type,
                    my_nat_type,
                    bind_v4: None,
                });
            }
            // Other interfaces sit behind NATs of their own, which no probe
            // has classified, so they only try the cone method, which works
            // when the peer's side is open or a cone. Both ends start their
            // own, since each covers its own interfaces.
            if peer_nat_type.is_open() || peer_nat_type.is_cone() {
                tasks.extend(candidate.bound_ipv4s.iter().map(|ip| UdpPunchTaskInfo {
                    dst_peer_id: peer_id,
                    dst_nat_type: peer_nat_type,
                    my_nat_type,
                    bind_v4: Some(*ip),
                }));
            }
            tasks
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::PeerFeatureFlag;

    fn candidate(peer_id: PeerId, udp_nat_type: NatType) -> UdpPunchCandidate {
        UdpPunchCandidate {
            peer_id,
            udp_nat_type,
            feature_flag: Some(PeerFeatureFlag::default()),
            has_direct_connection: false,
            bound_ipv4s: Vec::new(),
            has_recent_traffic: false,
        }
    }

    fn collect(
        my_peer_id: PeerId,
        my_nat_type: NatType,
        policy: P2pPolicyFlags,
        candidates: Vec<UdpPunchCandidate>,
    ) -> Vec<UdpPunchTaskInfo> {
        collect_udp_punch_tasks(my_peer_id, my_nat_type.into(), policy, candidates, |_| {
            false
        })
    }

    #[test]
    fn open_nat_does_not_start_udp_punch_tasks() {
        let tasks = collect(
            1,
            NatType::OpenInternet,
            P2pPolicyFlags::default(),
            vec![candidate(2, NatType::PortRestricted)],
        );

        assert!(tasks.is_empty());
    }

    #[test]
    fn lazy_p2p_allows_recent_traffic_without_need_p2p_flag() {
        let mut idle = candidate(2, NatType::PortRestricted);
        idle.feature_flag = Some(PeerFeatureFlag {
            need_p2p: false,
            ..Default::default()
        });

        let mut active = idle.clone();
        active.peer_id = 3;
        active.has_recent_traffic = true;

        let tasks = collect(
            1,
            NatType::PortRestricted,
            P2pPolicyFlags {
                lazy_p2p: true,
                ..Default::default()
            },
            vec![idle, active],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 3);
    }

    #[test]
    fn skips_blacklisted_and_directly_connected_candidates() {
        let mut direct = candidate(2, NatType::PortRestricted);
        direct.has_direct_connection = true;

        let tasks = collect_udp_punch_tasks(
            1,
            NatType::PortRestricted.into(),
            P2pPolicyFlags::default(),
            vec![direct, candidate(3, NatType::PortRestricted)],
            |peer_id| peer_id == 3,
        );

        assert!(tasks.is_empty());
    }

    #[test]
    fn bound_interfaces_punch_with_cone_method_even_when_connected() {
        let mut peer = candidate(2, NatType::PortRestricted);
        peer.has_direct_connection = true;
        peer.bound_ipv4s = vec!["10.0.0.5".parse().unwrap(), "10.1.0.5".parse().unwrap()];
        let mut symmetric_peer = candidate(3, NatType::Symmetric);
        symmetric_peer.bound_ipv4s = vec!["10.0.0.5".parse().unwrap()];

        // Even an open default interface and the peer-id order of easy
        // symmetric pairs do not hold back the bound punches.
        let tasks = collect(
            9,
            NatType::OpenInternet,
            P2pPolicyFlags::default(),
            vec![peer, symmetric_peer],
        );

        assert_eq!(
            tasks
                .iter()
                .map(|task| (task.dst_peer_id, task.bind_v4))
                .collect::<Vec<_>>(),
            vec![
                (2, Some("10.0.0.5".parse().unwrap())),
                (2, Some("10.1.0.5".parse().unwrap())),
            ]
        );
    }

    #[test]
    fn unbound_and_bound_punches_run_side_by_side() {
        let mut peer = candidate(2, NatType::FullCone);
        peer.bound_ipv4s = vec!["10.0.0.5".parse().unwrap()];

        let tasks = collect(
            1,
            NatType::PortRestricted,
            P2pPolicyFlags::default(),
            vec![peer],
        );

        assert_eq!(
            tasks.iter().map(|task| task.bind_v4).collect::<Vec<_>>(),
            vec![None, Some("10.0.0.5".parse().unwrap())]
        );
    }

    #[test]
    fn filters_candidates_by_udp_nat_method() {
        let tasks = collect(
            1,
            NatType::PortRestricted,
            P2pPolicyFlags::default(),
            vec![
                candidate(2, NatType::Symmetric),
                candidate(3, NatType::PortRestricted),
            ],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 3);
        assert_eq!(tasks[0].dst_nat_type, NatType::PortRestricted.into());
    }

    #[test]
    fn easy_symmetric_pair_uses_lower_peer_id_as_initiator() {
        let tasks = collect(
            1,
            NatType::SymmetricEasyInc,
            P2pPolicyFlags::default(),
            vec![candidate(2, NatType::SymmetricEasyDec)],
        );
        assert_eq!(tasks.len(), 1);

        let tasks = collect(
            2,
            NatType::SymmetricEasyInc,
            P2pPolicyFlags::default(),
            vec![candidate(1, NatType::SymmetricEasyDec)],
        );
        assert!(tasks.is_empty());
    }

    #[test]
    fn disabling_symmetric_hole_punch_keeps_sym_to_cone_as_cone_method() {
        let tasks = collect(
            1,
            NatType::Symmetric,
            P2pPolicyFlags {
                disable_sym_hole_punching: true,
                ..Default::default()
            },
            vec![candidate(2, NatType::PortRestricted)],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 2);
    }
}
