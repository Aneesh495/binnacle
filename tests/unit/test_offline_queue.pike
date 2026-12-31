// Binnacle: Distributed MQTT 5.0 Telemetry Broker
// File: tests/unit/test_offline_queue.pike
// Description: Unit tests for bounded offline message queue and eviction strategies.

int main() {
    object runner = TestFramework.TestRunner();
    runner->start_suite("Offline Message Queue and Eviction Policies");

    runner->test("FIFO ordering and dequeue", lambda() {
        object q = Binnacle.Session.OfflineQueue(10, "drop_oldest");
        object m1 = Binnacle.Protocol.PublishPacket("t/1", "payload-1", 1, 0, 0, 1);
        object m2 = Binnacle.Protocol.PublishPacket("t/2", "payload-2", 1, 0, 0, 2);

        q->enqueue(m1);
        q->enqueue(m2);

        runner->assert_equal(q->size(), 2);
        object d1 = q->dequeue();
        runner->assert_equal(d1->payload, "payload-1");
        object d2 = q->dequeue();
        runner->assert_equal(d2->payload, "payload-2");
        runner->assert_equal(q->size(), 0);
        runner->assert_null(q->dequeue());
    });

    runner->test("Capacity overflow with drop_oldest policy", lambda() {
        object q = Binnacle.Session.OfflineQueue(2, "drop_oldest");
        object m1 = Binnacle.Protocol.PublishPacket("t/1", "first", 1, 0, 0, 1);
        object m2 = Binnacle.Protocol.PublishPacket("t/2", "second", 1, 0, 0, 2);
        object m3 = Binnacle.Protocol.PublishPacket("t/3", "third", 1, 0, 0, 3);

        q->enqueue(m1);
        q->enqueue(m2);
        runner->assert_equal(q->size(), 2);

        // Enqueueing m3 drops m1 (oldest)
        q->enqueue(m3);
        runner->assert_equal(q->size(), 2);

        object d1 = q->dequeue();
        runner->assert_equal(d1->payload, "second");
        object d2 = q->dequeue();
        runner->assert_equal(d2->payload, "third");
    });

    runner->test("Capacity overflow with drop_newest policy", lambda() {
        object q = Binnacle.Session.OfflineQueue(2, "drop_newest");
        object m1 = Binnacle.Protocol.PublishPacket("t/1", "first", 1, 0, 0, 1);
        object m2 = Binnacle.Protocol.PublishPacket("t/2", "second", 1, 0, 0, 2);
        object m3 = Binnacle.Protocol.PublishPacket("t/3", "third", 1, 0, 0, 3);

        q->enqueue(m1);
        q->enqueue(m2);

        // Enqueueing m3 should be rejected because queue is full
        int accepted = q->enqueue(m3);
        runner->assert_equal(accepted, 0);
        runner->assert_equal(q->size(), 2);

        object d1 = q->dequeue();
        runner->assert_equal(d1->payload, "first");
        object d2 = q->dequeue();
        runner->assert_equal(d2->payload, "second");
    });


    runner->test("Zero capacity rejects every message and invalid configuration is explicit", lambda() {
        foreach (({"drop_oldest", "drop_newest"}), string strategy) {
            object q = Binnacle.Session.OfflineQueue(0, strategy);
            object m = Binnacle.Protocol.PublishPacket("fixture/one", "zero", 1);
            runner->assert_equal(q->enqueue(m), 0);
            runner->assert_equal(q->size(), 0);
            runner->assert_true(q->is_empty());
            runner->assert_null(q->dequeue());
            runner->assert_equal(sizeof(q->drain()), 0);
        }
        runner->assert_throws(lambda() { Binnacle.Session.OfflineQueue(-1, "drop_oldest"); });
        runner->assert_throws(lambda() { Binnacle.Session.OfflineQueue(3, "unknown"); });
    });

    runner->test("Deterministic mixed operations agree with literal bounded FIFO", lambda() {
        int cases = 0;
        foreach (({"drop_oldest", "drop_newest"}), string strategy) {
            for (int cap = 1; cap <= 9; cap++) {
                object q = Binnacle.Session.OfflineQueue(cap, strategy);
                array(string) model = ({});
                int seed = 23;
                for (int turn = 0; turn < 256; turn++) {
                    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
                    int op = (seed >> 12) % 10;
                    if (op < 7) {
                        string payload = sprintf("event-%d", turn);
                        int accepted = 1;
                        if (sizeof(model) == cap) {
                            if (strategy == "drop_oldest") model = model[1..];
                            else accepted = 0;
                        }
                        if (accepted) model += ({payload});
                        runner->assert_equal(q->enqueue(Binnacle.Protocol.PublishPacket("fixture/data", payload, 1)), accepted);
                    } else if (op == 7) {
                        object actual = q->dequeue();
                        if (sizeof(model)) {
                            runner->assert_equal(actual->payload, model[0]);
                            model = model[1..];
                        } else runner->assert_null(actual);
                    } else if (op == 8) {
                        array(object) actual = q->drain();
                        runner->assert_equal(sizeof(actual), sizeof(model));
                        for (int i = 0; i < sizeof(model); i++) runner->assert_equal(actual[i]->payload, model[i]);
                        model = ({});
                    } else {
                        q->clear();
                        model = ({});
                    }
                    runner->assert_equal(q->size(), sizeof(model));
                    runner->assert_equal(q->is_empty(), sizeof(model) == 0);
                    cases++;
                }
            }
        }
        runner->assert_equal(cases, 4608);
    });

    return runner->report();
}
