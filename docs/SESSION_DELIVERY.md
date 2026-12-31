# Outbound delivery and session lifecycle

The receive window counts outstanding QoS 1 and QoS 2 deliveries, not
QoS 0. An outgoing QoS 1 transfer releases its identifier only on PUBACK;
an outgoing QoS 2 transfer must first accept PUBREC before a terminal
PUBCOMP can remove its lease. Type and phase are checked while holding
the window mutex. Duplicate PUBREC repeats the PUBREL path without
downgrading state; a mismatched or unknown terminal ACK does not release
a packet identifier. This scope covers the successful QoS 2 handshake,
not all MQTT negative-reason DISCONNECT behavior.

The connection actor passes terminal acknowledgments through the session
so an obsolete actor cannot release a current lease. An accepted ACK
opens a slot and drains the bounded offline FIFO; a wrong or repeated
ACK leaves the queued messages untouched. QoS 0 bypasses the receive
window. Native synthetic actors capture the actual outgoing packet order
and check queue size, packet leases and capacity. This is not a claim
of exactly-once delivery over reconnects or concurrent network writes.

A clean or already expired disconnected session is replaced with a new
receive limit and packet pool, even if a background expiry scan has not
run yet. A genuine resume retains its outstanding messages but adopts
the new peer receive limit; if the outstanding count is already above
that limit it cannot admit further QoS deliveries. The native manager
tests cover stale state, prior leases and reduced windows. Broker-wide
subscription reaping, replay of all in-flight handshake states, durable
process crash recovery and transport failure semantics remain separate
requirements.
