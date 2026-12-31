// Binnacle: Distributed MQTT 5.0 Telemetry Broker and Message Fabric
// Bounded Offline Message Queue and Eviction Manager

int max_capacity;
string drop_strategy;
private array(object) slots;
private int head;
private int used;
Thread.Mutex queue_mutex;

void create(int|void _max, string|void _strategy) {
    max_capacity = zero_type(_max) ? Binnacle.Constants.DEFAULT_MAX_OFFLINE_MESSAGES : _max;
    drop_strategy = zero_type(_strategy) ? "drop_oldest" : _strategy;
    if (max_capacity < 0) error("Offline queue capacity must be nonnegative.\n");
    if (drop_strategy != "drop_oldest" && drop_strategy != "drop_newest")
        error("Unknown offline queue eviction policy.\n");
    slots = ({});
    head = 0;
    used = 0;
    queue_mutex = Thread.Mutex();
}

// Grow only when occupied slots fill the current ring, never beyond the
// explicitly configured bound. Copy the live FIFO sequence once per growth.
private void grow() {
    int old_capacity = sizeof(slots);
    int new_capacity = min(max_capacity, max(1, old_capacity * 2));
    array(object) expanded = allocate(new_capacity);
    for (int i = 0; i < used; i++) {
        expanded[i] = slots[(head + i) % old_capacity];
    }
    slots = expanded;
    head = 0;
}

//! Enqueue an offline message. At capacity, reject newest or overwrite oldest.
int enqueue(object pub_pkt) {
    Thread.MutexKey key = queue_mutex->lock();
    if (!max_capacity) {
        destruct(key);
        return 0;
    }
    if (used == max_capacity) {
        if (drop_strategy == "drop_newest") {
            destruct(key);
            return 0;
        }
        slots[head] = pub_pkt;
        head = (head + 1) % sizeof(slots);
        destruct(key);
        return 1;
    }
    if (used == sizeof(slots)) grow();
    slots[(head + used) % sizeof(slots)] = pub_pkt;
    used++;
    destruct(key);
    return 1;
}

//! Dequeue the next message and release its slot reference.
object dequeue() {
    Thread.MutexKey key = queue_mutex->lock();
    if (!used) {
        destruct(key);
        return 0;
    }
    object msg = slots[head];
    slots[head] = 0;
    head = (head + 1) % sizeof(slots);
    used--;
    if (!used) head = 0;
    destruct(key);
    return msg;
}

int size() {
    Thread.MutexKey key = queue_mutex->lock();
    int count = used;
    destruct(key);
    return count;
}

int is_empty() {
    return !size();
}

//! Drain in FIFO order, even when the live sequence crosses the ring end.
array(object) drain() {
    Thread.MutexKey key = queue_mutex->lock();
    array(object) all = allocate(used);
    for (int i = 0; i < used; i++) all[i] = slots[(head + i) % sizeof(slots)];
    slots = ({});
    head = 0;
    used = 0;
    destruct(key);
    return all;
}

void clear() {
    Thread.MutexKey key = queue_mutex->lock();
    slots = ({});
    head = 0;
    used = 0;
    destruct(key);
}
