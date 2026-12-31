# Bounded offline FIFO

The native offline queue provides an admission and eviction policy, not an
end-to-end delivery guarantee. Queue capacity counts messages, not bytes.
A capacity of zero admits nothing; negative capacities and unsupported
eviction strategies are configuration errors.

For allocated ring length A, head h and live count n, the invariant is
0 <= n <= A <= capacity. Logical FIFO element i occupies
(h + i) mod A for 0 <= i < n. Append writes the logical tail.
Dequeue clears the head slot and advances h. At a full queue, drop-newest
rejects the input without changing the live sequence; drop-oldest replaces
the head and advances h, making the old head position the new logical tail.
At empty, no modulo or storage access is performed.

Allocation grows geometrically from one slot, never beyond capacity.
At growth the n live references are copied in FIFO order and h becomes zero.
Thus enqueue is amortized constant time, fixed-capacity enqueue and dequeue
are constant time, and drain costs linear time in the number of live messages.
No timing or memory-throughput speedup is asserted. Clear and drain release
the ring. A mutex serializes queue mutations and reads; message contents are
not copied by this queue, and ownership of mutable packets remains a caller
contract.

The native Pike suite checks literal FIFO order, both full-queue strategies,
zero capacity, invalid configuration and 4,608 deterministic mixed operations
against a separate list model (nine capacities and both policies).
The native job does not establish production MQTT wire interoperability,
cluster delivery, or equivalence of the C and Python implementations.
