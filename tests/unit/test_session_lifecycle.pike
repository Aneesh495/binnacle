// Binnacle: Distributed MQTT 5.0 Telemetry Broker
// File: tests/unit/test_session_lifecycle.pike
// Description: Unit tests for client session lifecycle, CleanStart semantics, and expiry.

class MockActor {
    array(object) sent = ({});
    void send_packet(object packet) { sent += ({packet}); }
}

class MemorySocket {
    array(string) writes = ({});
    void set_nonblocking(mixed read_cb, mixed write_cb, mixed close_cb) {}
    int write(string data) { writes += ({data}); return sizeof(data); }
}
class MemoryBroker {
    void record_bytes_received(int n) {}
    void record_bytes_sent(int n) {}
    void record_message_received() {}
    void record_message_sent() {}
}

int main() {
    object runner = TestFramework.TestRunner();
    runner->start_suite("Client Session Lifecycle and Registry");

    runner->test("Session initialization and active state transitions", lambda() {
        object sess = Binnacle.Session.Session("client-test-01", 300, 65535);
        runner->assert_equal(sess->client_id, "client-test-01");
        runner->assert_equal(sess->session_expiry_interval, 300);
        runner->assert_equal(sess->is_active, 0);

        sess->attach_connection(MockActor());
        runner->assert_equal(sess->is_active, 1);
        runner->assert_equal(sess->disconnected_at, 0);

        sess->detach_connection();
        runner->assert_equal(sess->is_active, 0);
        runner->assert_true(sess->disconnected_at > 0);
    });

    runner->test("Session Expiry Interval calculation", lambda() {
        object sess = Binnacle.Session.Session("client-exp-01", 2, 65535);
        sess->attach_connection(MockActor());
        runner->assert_false(sess->is_expired(), "Active session must never expire");

        sess->detach_connection();
        runner->assert_false(sess->is_expired(), "Freshly disconnected session is not expired yet");

        // Simulate passage of time
        sess->disconnected_at = time() - 5; // 5s ago (> 2s interval)
        runner->assert_true(sess->is_expired(), "Session past expiry interval must report expired");
    });

    runner->test("SessionManager CleanStart semantics", lambda() {
        object mgr = Binnacle.Session.SessionManager(0);

        // First connect with CleanStart=1
        array res1 = mgr->get_or_create_session("client-sess-01", 1, 3600, 100);
        object s1 = res1[0];
        int sp1 = res1[1];
        runner->assert_equal(sp1, 0, "Initial connection must have session_present=0");

        // Reconnect with CleanStart=0 (Resume)
        array res2 = mgr->get_or_create_session("client-sess-01", 0, 3600, 100);
        int sp2 = res2[1];
        runner->assert_equal(sp2, 1, "Resumed session must have session_present=1");

        // Reconnect with CleanStart=1 (Reset)
        array res3 = mgr->get_or_create_session("client-sess-01", 1, 3600, 100);
        int sp3 = res3[1];
        runner->assert_equal(sp3, 0, "CleanStart=1 must reset session_present=0");
    });

    runner->test("QoS zero is not blocked by a full QoS one delivery window", lambda() {
        object session = Binnacle.Session.Session("fixture", 300, 1);
        object actor = MockActor();
        session->attach_connection(actor);
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/a","first",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/b","queued",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/c","qos0",0));
        runner->assert_equal(sizeof(actor->sent),2);
        runner->assert_equal(actor->sent[1]->payload,"qos0");
        runner->assert_equal(session->inflight_window->size(),1);
        runner->assert_equal(session->offline_queue->size(),1);
    });

    runner->test("Clean session clears leases and adopts a new receive window", lambda() {
        object mgr = Binnacle.Session.SessionManager(0);
        object first = mgr->get_or_create_session("fixture", 1, 300, 1)[0];
        first->packet_id_pool->acquire();
        first->clear();
        runner->assert_equal(first->packet_id_pool->active_count(),0);
        array second = mgr->get_or_create_session("fixture", 1, 300, 4);
        runner->assert_equal(second[1],0);
        runner->assert_equal(second[0]->inflight_window->receive_maximum,4);
    });

    runner->test("Expired sessions cannot be resumed before the reaper runs", lambda() {
        object mgr = Binnacle.Session.SessionManager(0);
        object first = mgr->get_or_create_session("fixture", 1, 5, 3)[0];
        first->attach_connection(MockActor());
        first->detach_connection();
        first->disconnected_at = time() - 10;
        first->offline_queue->enqueue(Binnacle.Protocol.PublishPacket("fixture/a","stale",1));
        array result = mgr->get_or_create_session("fixture",0,300,1);
        runner->assert_equal(result[1],0);
        runner->assert_equal(result[0]->offline_queue->size(),0);
        runner->assert_equal(result[0]->inflight_window->receive_maximum,1);
    });
    runner->test("Only a typed ACK from the current actor drains the next queued message", lambda() {
        object session = Binnacle.Session.Session("fixture", 300, 1);
        object actor = MockActor();
        object stale = MockActor();
        object handler = Binnacle.Engine.QoSHandler();
        session->attach_connection(actor);
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/a","first",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/b","second",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/c","third",1));
        int id = actor->sent[0]->packet_id;
        runner->assert_equal(session->complete_outgoing(stale, handler, Binnacle.Protocol.PubAckPacket(id)),0);
        runner->assert_equal(session->complete_outgoing(actor, handler, Binnacle.Protocol.PubCompPacket(id)),0);
        runner->assert_equal(session->offline_queue->size(),2);
        runner->assert_equal(session->complete_outgoing(actor, handler, Binnacle.Protocol.PubAckPacket(id)),1);
        runner->assert_equal(actor->sent[1]->payload,"second");
        runner->assert_equal(session->offline_queue->size(),1);
        runner->assert_equal(session->inflight_window->size(),1);
        runner->assert_equal(session->complete_outgoing(actor,handler,Binnacle.Protocol.PubAckPacket(id)),0);
        runner->assert_equal(session->offline_queue->size(),1);
        int second = actor->sent[1]->packet_id;
        runner->assert_equal(session->complete_outgoing(actor,handler,Binnacle.Protocol.PubAckPacket(second)),1);
        runner->assert_equal(actor->sent[2]->payload,"third");
        runner->assert_equal(session->offline_queue->size(),0);
    });

    runner->test("Resume reconfigures the peer limit without erasing outstanding leases", lambda() {
        object mgr = Binnacle.Session.SessionManager(0);
        object session = mgr->get_or_create_session("fixture",1,300,3)[0];
        object actor = MockActor();
        session->attach_connection(actor);
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/a","a",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("fixture/b","b",1));
        session->detach_connection();
        array resumed = mgr->get_or_create_session("fixture",0,300,1);
        runner->assert_equal(resumed[1],1);
        runner->assert_true(resumed[0] == session);
        runner->assert_equal(session->inflight_window->receive_maximum,1);
        runner->assert_equal(session->inflight_window->size(),2);
        runner->assert_true(session->inflight_window->is_full());
    });
    runner->test("Encoded terminal acknowledgement reaches the actual ConnectionActor FIFO path", lambda() {
        object socket = MemorySocket();
        object actor = Binnacle.Engine.ConnectionActor(socket,MemoryBroker());
        object session = Binnacle.Session.Session("wire-fixture",300,1);
        actor->is_connected = 1;
        actor->session = session;
        session->attach_connection(actor);
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("local/a","first",1));
        session->dispatch_or_queue(Binnacle.Protocol.PublishPacket("local/b","second",1));
        runner->assert_equal(sizeof(socket->writes),1);
        array first = Binnacle.Protocol.PacketParser.parse_packet(socket->writes[0],actor->protocol_version);
        int id = first[0]->packet_id;
        actor->read_callback(0,Binnacle.Protocol.PubCompPacket(id)->encode());
        runner->assert_equal(sizeof(socket->writes),1);
        actor->read_callback(0,Binnacle.Protocol.PubAckPacket(id)->encode());
        runner->assert_equal(sizeof(socket->writes),2);
        array second = Binnacle.Protocol.PacketParser.parse_packet(socket->writes[1],actor->protocol_version);
        runner->assert_equal(second[0]->payload,"second");
        runner->assert_equal(session->offline_queue->size(),0);
        runner->assert_equal(session->inflight_window->size(),1);
    });
    return runner->report();
}
