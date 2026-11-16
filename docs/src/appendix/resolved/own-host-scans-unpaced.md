# 423. A client on a node's own host was paced as the node's network link, though its answers never left the host

## Symptom

[F147](../../features/scan-link-pace.md) paces every connection that writes a scan's answer to its part of a share of the
link its answers leave by, and never paces loopback. A client on the node's own host that reaches it at one of the
host's network addresses, rather than at 127.0.0.1, was paced as that network's link. A client routed by a cluster's
topology does exactly that, since a cluster's members are named by their network addresses. The kernel carries such a
connection over loopback, so it shared no wire with anything, and its scans went no faster than a share of a link they
never used.

At [M25's exit](../../future-work/scans/m25-exit.md) the bench's client on europa reached europa's node at europa's
address on the lab's network. Europa's node paced those connections at a quarter of its gigabit, a link rate of 31.25
MB/s among up to three streaming at once, with 251 rates set over one arm's scans of `Big` alone. Meanwhile 3,207 MiB went
over its loopback in that arm. Europa answered half of every scan's pages beside the cell, at 15 to 23 MiB a second. Since
[F151](../../features/scan-wire-version.md) a cluster's nodes pace, so [X38](../../future-work/scans/copies-two-ways.md)'s
europa, two days before F151, read its share unpaced.

## Cause

`ConnPace::resolve` (`shoal-core/src/server/link_pace.rs`) found a connection's link by its local address alone
(`Links::of_address`), the address the connection was accepted on. That address names the interface a connection leaves
by only when its peer is elsewhere. For a peer on the same host the kernel routes the connection through loopback,
whichever of the host's addresses it reached, so its local address names the interface's link while its bytes cross
none. F147's own test of loopback met its node at 127.0.0.1, where the local address is loopback's and the rule holds.

## Evidence

**Reproduced**, first on the lab and then by a test against the unfixed tree.

On the lab, M25's exit (2026-11-16): each member's `link_rate`, `link_paced`, `link_rates_set` and `link_streaming` over
the scan arms, beside europa's interface counters.

By test: `a_scan_from_its_own_host_at_a_network_address_is_not_paced` (`scan_link_pace.rs`) starts a node listening on the
address the host's packets would leave from, with its link speed named as 80 Mbit/s at a 50% share, and scans 4,800 rows
of a kibibyte through a client that reaches it there. Against the unfixed tree the node paced that client's scan on the
network's link:

```text
test a_scan_from_its_own_host_at_a_network_address_is_not_paced ... FAILED

thread 'a_scan_from_its_own_host_at_a_network_address_is_not_paced' panicked at shoal/tests/scan_link_pace.rs:293:5:
assertion `left == right` failed: ScanFigures { ... link_rate: 5000000, link_streaming: 0, link_paced: 1, link_rates_set: 1 }
  left: (5000000, 1, 1)
 right: (0, 0, 0)
```

## The fix

**A connection is judged by both of its ends** (`Links::of_connection`). When its peer's address is one an interface of
this host held at the node's start (`Links::holds`), the connection rides loopback and takes loopback's link. That link is
none, so the connection is paced on nothing, unless a test paces loopback (`faults::pace_loopback`). Any other connection
leaves by the link of its local address, as before. The peer is read from the socket (`PaceSocket::peer_address`,
`getpeername`) at the connection's first scan frame, when its local address is read too. A socket that will not name its
peer is judged by its local address alone.

Under the test fault loopback is a link, and a connection between two of the host's addresses is paced on it, so F147's
tests of a paced loopback still meet their node at 127.0.0.1 and are paced as they were.

## Alternatives rejected

- **Ask the kernel for the route a connection's packets take** (`RTM_GETROUTE` over netlink, or the interface index a
  socket's `IP_PKTINFO` names). That answer is exact and costs a netlink round trip a connection, and the address list
  read at the start already answers the only case F147 got wrong.
- **Never pace a connection whose peer and local address are the same.** That misses a client that binds another of the
  host's addresses, the bridge's or a second NIC's, which the kernel carries over loopback all the same.
- **Have the bench reach europa's node at 127.0.0.1.** A routed client names a member by its advertised address, and
  every client on a node's host has the same problem, the bench's driver only one of them.

## Invariants to uphold

- **A connection whose peer is one of this host's addresses is paced on loopback's link, and on nothing outside a test.**
  The kernel carries it over loopback whatever address it reached.
- **The host's addresses are the ones read at the node's start.** An address added later is not held, so a client on
  the host reaching it is paced as an unknown link's: a share it does not need, never a bound it could exceed.
- **A connection's link is still looked up once, at its first scan frame, by its own write relay**, which alone touches
  its socket.

## Still open

Nothing. M25's rounds were run again on the fix before M25 was delivered
([M25's exit](../../future-work/scans/m25-exit.md#the-rounds-again-on-item-423s-fix)), and the fix held on the lab:

- europa's node set no pace in any of the 32 scan arms;
- europa answered 0.62 of `Big`'s pages beside the cell where it had answered 0.50;
- `Big` alone read 1.15 times as fast;
- W7 held as it had.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_scan_from_its_own_host_at_a_network_address_is_not_paced` (`scan_link_pace.rs`) | A node listening on a network address of its host paces a scan from a client on that host as the network's link, the reproduction's `(5000000, 1, 1)`. A host with no route off it has no such address, and the test skips by name |
| `a_connection_from_its_own_host_rides_loopback` (`shoal-core`'s `link_pace`) | A peer at any address of the host (the NIC's own, an alias's, the bridge's, a v6 or mapped one) is judged by its local address and paced as the NIC's. The test also holds the other cases: a peer elsewhere, or one the socket will not name, still leaves by the NIC, a test's paced loopback takes such a connection, and a node with no share paces nothing |
| `the_hosts_interfaces_are_read` (`shoal-core`'s `link_pace`) | A connection's peer address is read from its socket, and a socket with no peer names none |

## Related

- [F147](../../features/scan-link-pace.md), the link pace, and [Resolved #390](resident-scan-fills-the-link.md), why it
  is there.
- [F151](../../features/scan-wire-version.md), since which a cluster's nodes pace.
- [M25's exit](../../future-work/scans/m25-exit.md), which found it.
