// Native retained-message reference cases, using fictional topics only.
array(string) topics(array(object) messages) {
    array(string) names = map(messages, lambda(object value) { return value->topic; });
    sort(names);
    return names;
}

int main() {
    object runner = TestFramework.TestRunner();
    runner->start_suite("Retained store matching and expiration");
    runner->test("Root wildcards exclude system topics and malformed filters match nothing", lambda() {
        object store = Binnacle.Router.RetainedStore();
        foreach (({"a","a/","a/b","a/b/c","b","$SYS/status","$SYS/other"}), string name)
            store->put(name, "sample", 1);
        runner->assert_true(equal(topics(store->match("#")), ({"a","a/","a/b","a/b/c","b"})));
        runner->assert_true(equal(topics(store->match("+/#")), ({"a","a/","a/b","a/b/c","b"})));
        runner->assert_true(equal(topics(store->match("a/#")), ({"a","a/","a/b","a/b/c"})));
        runner->assert_true(equal(topics(store->match("a/+")), ({"a/","a/b"})));
        runner->assert_true(equal(topics(store->match("$SYS/+")), ({"$SYS/other","$SYS/status"})));
        foreach (({"a/#/c","a+","a/b#",""}), string invalid)
            runner->assert_equal(sizeof(store->match(invalid)), 0);
    });

    runner->test("Retained copies do not share mutable property maps", lambda() {
        int expiry = Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL;
        object store = Binnacle.Router.RetainedStore();
        mapping(int:mixed) props = ([expiry: 500]);
        store->put("local/one", "original", 1, props);
        props[expiry] = 1;
        object first = store->get("local/one");
        runner->assert_true(first->properties[expiry] >= 490);
        first->properties[expiry] = 0;
        first->payload = "changed";
        object second = store->get("local/one");
        runner->assert_equal(second->payload, "original");
        runner->assert_true(second->properties[expiry] >= 490);
    });

    runner->test("A zero lifetime cannot create or retain an expired message", lambda() {
        int expiry = Binnacle.Constants.PROP_MESSAGE_EXPIRY_INTERVAL;
        object store = Binnacle.Router.RetainedStore();
        store->put("local/one", "older", 1);
        store->put("local/one", "immediately expired", 1, ([expiry: 0]));
        runner->assert_null(store->get("local/one"));
        runner->assert_equal(store->count(), 0);
        runner->assert_equal(sizeof(store->match("#")), 0);
    });
    return runner->report();
}
