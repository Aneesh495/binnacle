# Retained-store matching and lifetime

A topic filter is validated before any match. The first level of a system
topic starts with a literal dollar sign; a leading single-level or
multi-level wildcard must not match it. An exact first level such as
$SYS remains eligible. The terminal multi-level wildcard matches zero
or more remaining levels, so a/# includes a as well as its descendants,
while a/+ includes exactly one extra level, including an empty level.
Malformed filters return no matches. Results have stable topic order.

A message carrying MQTT message-expiry interval T is available until
elapsed time reaches T. The store records its original timestamp and
interval, prunes at the equality boundary, and supplies a detached
delivery copy with the remaining interval. A zero lifetime replaces
and removes a previously retained record. A message without an expiry
property does not expire from this mechanism. Elapsed time is clamped
at zero for a backward clock observation. Snapshot exports preserve
the original timestamp and properties rather than the reduced interval.
The current snapshot/WAL restore code does not yet preserve those fields;
this is an in-memory retained-store contract, not restart durability.

The store takes ownership of a copied property map and returns detached
message objects; mutations by the caller cannot rewrite retained payloads
or lifetimes. Match and count prune expired records under the same mutex.
A full scan is O(number of retained topics); sorting the names for
deterministic output costs O(n log n). No indexed or distributed routing
speedup is claimed. The native tests exercise the exact expiration
boundary with a synthetic clock and compare root wildcard fixtures.
