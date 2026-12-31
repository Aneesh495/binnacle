// Binnacle: Distributed MQTT 5.0 Telemetry Broker and Message Fabric
// Retained Message Store and Topic Matching Engine

private mapping(string:object) retained_messages;
Thread.Mutex store_mutex;

void create() {
    retained_messages = ([]);
    store_mutex = Thread.Mutex();
}

//! Store or delete a retained message. A zero lifetime is an immediate
//! expiry, including replacement of a previously retained message.
int put(string topic, string payload, int qos, mapping(int:mixed)|void props, int|void now) {
    if (!Binnacle.Utils.StringUtil.is_valid_topic_name(topic))
        error("Invalid retained topic name.\n");
    if (qos < 0 || qos > 2) error("Invalid retained QoS.\n");
    int expiry = Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL;
    mapping(int:mixed) owned = copy_value(props || ([]));
    if (has_index(owned, expiry) &&
        (!intp(owned[expiry]) || owned[expiry] < 0 || owned[expiry] > 0xffffffff))
        error("Invalid retained message expiry interval.\n");
    int timestamp = zero_type(now) ? time() : now;

    Thread.MutexKey key = store_mutex->lock();
    if (!sizeof(payload) || (has_index(owned, expiry) && !owned[expiry])) {
        int existed = has_index(retained_messages, topic);
        m_delete(retained_messages, topic);
        destruct(key);
        return existed ? -1 : 0;
    }
    retained_messages[topic] = Binnacle.Types.RetainedMessage(topic, payload, qos, owned, timestamp);
    destruct(key);
    return 1;
}

private int remaining(object message, int now) {
    return message->properties[Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL] -
        max(0, now - message->timestamp);
}

private int expired(object message, int now) {
    return has_index(message->properties, Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL) &&
        remaining(message, now) <= 0;
}

// A caller never receives the stored mutable object or property map.
// Delivery copies expose remaining expiry; snapshot copies preserve the
// stored timestamp and original interval for a future persistence layer.
private object snapshot(object message, int now, int delivery) {
    mapping(int:mixed) properties = copy_value(message->properties);
    int timestamp = message->timestamp;
    int expiry = Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL;
    if (delivery && has_index(properties, expiry)) {
        properties[expiry] = max(0, remaining(message, now));
        timestamp = max(now, timestamp);
    }
    return Binnacle.Types.RetainedMessage(message->topic, message->payload, message->qos, properties, timestamp);
}

private void prune(int now) {
    foreach (indices(retained_messages), string name) {
        if (expired(retained_messages[name], now)) m_delete(retained_messages, name);
    }
}

object get(string topic, int|void now) {
    int clock = zero_type(now) ? time() : now;
    Thread.MutexKey key = store_mutex->lock();
    object message = retained_messages[topic];
    if (message && expired(message, clock)) {
        m_delete(retained_messages, topic);
        message = 0;
    }
    object result = message ? snapshot(message, clock, 1) : 0;
    destruct(key);
    return result;
}

int delete_topic(string topic) {
    Thread.MutexKey key = store_mutex->lock();
    int removed = has_index(retained_messages, topic);
    m_delete(retained_messages, topic);
    destruct(key);
    return removed;
}

//! Find nonexpired retained messages in stable topic order.
array(object) match(string filter, int|void now) {
    if (!Binnacle.Utils.StringUtil.is_valid_topic_filter(filter)) return ({});
    int clock = zero_type(now) ? time() : now;
    Thread.MutexKey key = store_mutex->lock();
    prune(clock);
    array(string) names = indices(retained_messages);
    sort(names);
    array(object) matched = ({});
    foreach (names, string name) {
        if (_topic_matches_filter(name, filter))
            matched += ({snapshot(retained_messages[name], clock, 1)});
    }
    destruct(key);
    return matched;
}

private int _topic_matches_filter(string topic, string filter) {
    array(string) ts = topic / "/";
    array(string) fs = filter / "/";
    // A leading wildcard does not include system topics. A literal first
    // level such as $SYS is allowed.
    if (sizeof(topic) && topic[0] == '$' && (fs[0] == "+" || fs[0] == "#")) return 0;
    for (int i = 0; i < sizeof(fs); i++) {
        if (fs[i] == "#") return 1; // validated terminal wildcard
        if (i >= sizeof(ts) || (fs[i] != "+" && fs[i] != ts[i])) return 0;
    }
    return sizeof(fs) == sizeof(ts);
}

int count(int|void now) {
    int clock = zero_type(now) ? time() : now;
    Thread.MutexKey key = store_mutex->lock();
    prune(clock);
    int count = sizeof(retained_messages);
    destruct(key);
    return count;
}

//! Export detached originals for snapshotting.
array(object) to_array(int|void now) {
    int clock = zero_type(now) ? time() : now;
    Thread.MutexKey key = store_mutex->lock();
    prune(clock);
    array(string) names = indices(retained_messages);
    sort(names);
    array(object) result = map(names, lambda(string name) {
        return snapshot(retained_messages[name], clock, 0);
    });
    destruct(key);
    return result;
}
