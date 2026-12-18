//! Which direct connections a multipath peer should have.
//!
//! Without `enable_multipath_ip` and `enable_multipath_multi_nic` a node
//! keeps the usual connections. With them, each peer that supports
//! multipath gets one connection per *link*: an address family on a local
//! interface.
//!
//! | `ip` | `multi_nic` | Links per peer |
//! |------|-------------|----------------|
//! | off  | off         | none planned: the usual behaviour |
//! | on   | off         | IPv4 and IPv6, from the interfaces the system routes through |
//! | off  | on          | one of either family from each interface |
//! | on   | on          | IPv4 and IPv6 from each interface |
//!
//! A link counts per interface, not per address, so an interface with
//! several addresses of a family still gets one connection of that family.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use super::MultipathConfig;

/// At most this many direct connections are planned for one peer.
pub const MAX_LINKS: usize = 8;

/// A local network interface and the addresses usable to reach peers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalInterface {
    pub name: String,
    pub ipv4s: Vec<Ipv4Addr>,
    pub ipv6s: Vec<Ipv6Addr>,
    /// The system sends IPv4 traffic out of this interface by default.
    pub default_v4: bool,
    /// The system sends IPv6 traffic out of this interface by default.
    pub default_v6: bool,
}

impl LocalInterface {
    fn owns(&self, ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(ip) => self.ipv4s.contains(&ip),
            IpAddr::V6(ip) => self.ipv6s.contains(&ip),
        }
    }
}

/// The address family of a link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LinkFamily {
    /// Whichever family connects first, as a node does without multipath.
    Any,
    V4,
    V6,
}

/// One direct connection a peer should have.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Link {
    /// The interface it starts from, or `None` for the one the system picks.
    pub interface: Option<String>,
    pub family: LinkFamily,
    /// The IPv4 source to bind, or `None` to leave it to the system. Also
    /// `None` when the interface has no IPv4 address: see `has_v4`.
    pub bind_v4: Option<Ipv4Addr>,
    /// The IPv6 source to bind, or `None` to leave it to the system.
    pub bind_v6: Option<Ipv6Addr>,
    /// The link can use IPv4.
    pub has_v4: bool,
    /// The link can use IPv6.
    pub has_v6: bool,
}

impl Link {
    fn unbound(family: LinkFamily) -> Self {
        Self {
            interface: None,
            family,
            bind_v4: None,
            bind_v6: None,
            has_v4: family != LinkFamily::V6,
            has_v6: family != LinkFamily::V4,
        }
    }

    pub fn wants_v4(&self) -> bool {
        self.has_v4 && self.family != LinkFamily::V6
    }

    pub fn wants_v6(&self) -> bool {
        self.has_v6 && self.family != LinkFamily::V4
    }
}

/// The links every multipath peer should have, or nothing when this node
/// plans no extra connections. Without interface information multi-NIC
/// falls back to the interfaces the system routes through.
pub(crate) fn plan_links(config: &MultipathConfig, interfaces: &[LocalInterface]) -> Vec<Link> {
    if !config.plans_links() {
        return Vec::new();
    }
    let families: &[LinkFamily] = if config.ip {
        &[LinkFamily::V4, LinkFamily::V6]
    } else {
        &[LinkFamily::Any]
    };
    let interfaces: Vec<&LocalInterface> = interfaces
        .iter()
        .filter(|interface| !interface.ipv4s.is_empty() || !interface.ipv6s.is_empty())
        .collect();
    if !config.multi_nic || interfaces.is_empty() {
        if !config.ip {
            // Multi-NIC without interface information: one connection, as
            // without multipath.
            return Vec::new();
        }
        return families
            .iter()
            .map(|family| Link::unbound(*family))
            .collect();
    }

    let mut links = Vec::new();
    for interface in interfaces {
        // The interface the system routes through needs no binding, so the
        // usual ways to connect, every kind of hole punching included, can
        // serve it.
        let bind_v4 = (!interface.default_v4)
            .then(|| interface.ipv4s.first().copied())
            .flatten();
        let bind_v6 = (!interface.default_v6)
            .then(|| preferred_ipv6(&interface.ipv6s))
            .flatten();
        let has_v4 = !interface.ipv4s.is_empty();
        let has_v6 = !interface.ipv6s.is_empty();
        for family in families {
            let usable = match family {
                LinkFamily::Any => has_v4 || has_v6,
                LinkFamily::V4 => has_v4,
                LinkFamily::V6 => has_v6,
            };
            if usable {
                links.push(Link {
                    interface: Some(interface.name.clone()),
                    family: *family,
                    bind_v4,
                    bind_v6,
                    has_v4,
                    has_v6,
                });
            }
        }
    }
    links.truncate(MAX_LINKS);
    links
}

/// A global address if there is one, since peers outside the local network
/// can only answer those.
fn preferred_ipv6(ips: &[Ipv6Addr]) -> Option<Ipv6Addr> {
    ips.iter()
        .find(|ip| !ip.is_unique_local() && !ip.is_unicast_link_local())
        .or_else(|| ips.first())
        .copied()
}

/// The links in `links` that no open connection serves yet.
///
/// `conns` holds the local and remote IP of each open connection to the
/// peer. A connection serves the first unserved link that matches its family
/// and its local interface. A remote IP that cannot be read counts as IPv4,
/// and a local one that cannot be read, or is unspecified as on a listener
/// bound to all addresses, counts as the default interface of its family.
pub(crate) fn missing_links(
    links: &[Link],
    interfaces: &[LocalInterface],
    conns: &[(Option<IpAddr>, Option<IpAddr>)],
) -> Vec<Link> {
    if conns.len() >= MAX_LINKS {
        return Vec::new();
    }
    let mut served = vec![false; links.len()];
    for (local, remote) in conns {
        let v6 = remote.is_some_and(|ip| ip.is_ipv6());
        let interface = local
            .filter(|ip| !ip.is_unspecified())
            .and_then(|ip| interfaces.iter().find(|interface| interface.owns(ip)))
            .or_else(|| {
                interfaces.iter().find(|interface| {
                    if v6 {
                        interface.default_v6
                    } else {
                        interface.default_v4
                    }
                })
            })
            .map(|interface| interface.name.as_str());
        let slot = links.iter().enumerate().position(|(index, link)| {
            !served[index]
                && match link.family {
                    LinkFamily::Any => true,
                    LinkFamily::V4 => !v6,
                    LinkFamily::V6 => v6,
                }
                && link
                    .interface
                    .as_deref()
                    .is_none_or(|name| Some(name) == interface)
        });
        if let Some(slot) = slot {
            served[slot] = true;
        }
    }
    links
        .iter()
        .zip(served)
        .filter(|(_, served)| !served)
        .map(|(link, _)| link.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(ip: bool, multi_nic: bool) -> MultipathConfig {
        MultipathConfig {
            enabled: ip || multi_nic,
            ip,
            multi_nic,
            ..Default::default()
        }
    }

    fn nic(name: &str, v4: &[&str], v6: &[&str], default: bool) -> LocalInterface {
        LocalInterface {
            name: name.into(),
            ipv4s: v4.iter().map(|ip| ip.parse().unwrap()).collect(),
            ipv6s: v6.iter().map(|ip| ip.parse().unwrap()).collect(),
            default_v4: default,
            default_v6: default,
        }
    }

    fn two_nics() -> Vec<LocalInterface> {
        vec![
            nic(
                "eth0",
                &["192.168.1.10", "192.168.1.11"],
                &["2001:db8:1::10", "2001:db8:1::11"],
                true,
            ),
            nic("wlan0", &["10.0.0.5"], &["fd00::5", "2001:db8:2::5"], false),
        ]
    }

    fn conn(local: &str, remote: &str) -> (Option<IpAddr>, Option<IpAddr>) {
        (Some(local.parse().unwrap()), Some(remote.parse().unwrap()))
    }

    fn summary(links: &[Link]) -> Vec<(Option<&str>, LinkFamily)> {
        links
            .iter()
            .map(|link| (link.interface.as_deref(), link.family))
            .collect()
    }

    #[test]
    fn all_switches_off_plans_nothing() {
        assert!(plan_links(&config(false, false), &two_nics()).is_empty());
        let relay_only = MultipathConfig {
            enabled: true,
            relay: true,
            ..Default::default()
        };
        assert!(plan_links(&relay_only, &two_nics()).is_empty());
    }

    #[test]
    fn ip_alone_plans_one_unbound_link_per_family() {
        let links = plan_links(&config(true, false), &two_nics());
        assert_eq!(
            summary(&links),
            vec![(None, LinkFamily::V4), (None, LinkFamily::V6)]
        );
        assert!(
            links
                .iter()
                .all(|link| link.bind_v4.is_none() && link.bind_v6.is_none())
        );
    }

    #[test]
    fn multi_nic_alone_plans_one_link_per_interface() {
        let links = plan_links(&config(false, true), &two_nics());
        assert_eq!(
            summary(&links),
            vec![
                (Some("eth0"), LinkFamily::Any),
                (Some("wlan0"), LinkFamily::Any)
            ]
        );
        // The default interface is left unbound, the others are bound to one
        // address each, a global IPv6 one where there is one.
        assert_eq!((links[0].bind_v4, links[0].bind_v6), (None, None));
        assert_eq!(links[1].bind_v4, Some("10.0.0.5".parse().unwrap()));
        assert_eq!(links[1].bind_v6, Some("2001:db8:2::5".parse().unwrap()));
    }

    #[test]
    fn both_switches_plan_each_family_on_each_interface() {
        let mut interfaces = two_nics();
        interfaces.push(nic("wwan0", &["100.64.0.9"], &[], false));
        let links = plan_links(&config(true, true), &interfaces);
        assert_eq!(
            summary(&links),
            vec![
                (Some("eth0"), LinkFamily::V4),
                (Some("eth0"), LinkFamily::V6),
                (Some("wlan0"), LinkFamily::V4),
                (Some("wlan0"), LinkFamily::V6),
                (Some("wwan0"), LinkFamily::V4),
            ]
        );
    }

    #[test]
    fn multi_nic_without_interface_information_falls_back() {
        assert!(plan_links(&config(false, true), &[]).is_empty());
        assert_eq!(
            summary(&plan_links(&config(true, true), &[])),
            vec![(None, LinkFamily::V4), (None, LinkFamily::V6)]
        );
    }

    #[test]
    fn extra_addresses_on_one_interface_do_not_add_links() {
        let interfaces = two_nics();
        let links = plan_links(&config(true, true), &interfaces);
        let conns = [
            conn("192.168.1.10", "203.0.113.1"),
            conn("192.168.1.11", "203.0.113.1"),
            conn("2001:db8:1::10", "2001:db8:9::1"),
            conn("2001:db8:1::11", "2001:db8:9::1"),
        ];
        assert_eq!(
            summary(&missing_links(&links, &interfaces, &conns)),
            vec![
                (Some("wlan0"), LinkFamily::V4),
                (Some("wlan0"), LinkFamily::V6)
            ]
        );
    }

    #[test]
    fn ip_alone_is_served_by_one_connection_per_family() {
        let interfaces = two_nics();
        let links = plan_links(&config(true, false), &interfaces);
        let v6_only = [conn("2001:db8:1::10", "2001:db8:9::1")];
        assert_eq!(
            summary(&missing_links(&links, &interfaces, &v6_only)),
            vec![(None, LinkFamily::V4)]
        );
        let both = [
            conn("2001:db8:1::10", "2001:db8:9::1"),
            conn("10.0.0.5", "203.0.113.1"),
        ];
        assert!(missing_links(&links, &interfaces, &both).is_empty());
    }

    #[test]
    fn unreadable_addresses_count_as_default_interface_and_ipv4() {
        let interfaces = two_nics();
        let links = plan_links(&config(true, true), &interfaces);
        let conns = [
            (Some("0.0.0.0".parse().unwrap()), None),
            (None, Some("2001:db8:9::1".parse().unwrap())),
        ];
        assert_eq!(
            summary(&missing_links(&links, &interfaces, &conns)),
            vec![
                (Some("wlan0"), LinkFamily::V4),
                (Some("wlan0"), LinkFamily::V6)
            ]
        );
    }

    #[test]
    fn many_connections_stop_planning() {
        let interfaces = two_nics();
        let links = plan_links(&config(true, true), &interfaces);
        let conns = vec![conn("192.168.1.10", "203.0.113.1"); MAX_LINKS];
        assert!(missing_links(&links, &interfaces, &conns).is_empty());
    }
}
