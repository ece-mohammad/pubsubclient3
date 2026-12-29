#include "BDDTest.h"
#include "Buffer.h"
#include "PubSubClient.h"
#include "ShimClient.h"
#include "trace.h"

byte server[] = {172, 16, 0, 2};

// function declarations
void callback(char* topic, uint8_t* payload, size_t plength);
void confirmedHandler(uint16_t packetId);
void publishingHandler(uint16_t packetId);
void reset_confirmed();
int test_pubrec_sends_pubrel();
int test_pubrec_long();
int test_pubrec_long_length_field();
int test_pubrec_incomplete();
int test_pubrec_short();
int test_qos2_handshake();
int test_pubcomp_long();
int test_pubcomp_long_length_field_complete();
int test_pubcomp_incomplete();
int test_pubcomp_id_zero();
int test_pubcomp_unknown_id();
int test_pubcomp_short();
int test_pubcomp_handler_survives_reconnect();
int test_puback_then_pubcomp();
int test_handler_removed();
int test_publish_in_pubcomp_handler();
int test_no_handler();
int test_pubrec_larger_than_buffer();
int test_pubcomp_larger_than_buffer();

int confirmedCount = 0;
uint16_t lastConfirmedId = 0;
PubSubClient* handlerClient = nullptr;
bool handlerPublishResult = false;

void callback(_UNUSED_ char* topic, _UNUSED_ uint8_t* payload, _UNUSED_ size_t plength) {
    // handle message arrived
}

void confirmedHandler(uint16_t packetId) {
    confirmedCount++;
    lastConfirmedId = packetId;
}

void publishingHandler(uint16_t packetId) {
    lastConfirmedId = packetId;
    handlerPublishResult = handlerClient->publish("topic", "second", MQTT_QOS2, false);
}

void reset_confirmed() {
    confirmedCount = 0;
    lastConfirmedId = 0xFFFF;
}

int test_pubrec_sends_pubrel() {
    IT("answers a PUBREC with a PUBREL and does not call the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x02, 0x12, 0x34};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x12, 0x34};
    shimClient.expect(pubrel, sizeof(pubrel));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(shimClient.received() == sent + 4);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubrec_long() {
    IT("sends a 4-byte PUBREL for a PUBREC with extra bytes");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x03, 0x12, 0x34, 0xFF};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x12, 0x34};
    shimClient.expect(pubrel, sizeof(pubrel));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(shimClient.received() == sent + 4);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubrec_long_length_field() {
    IT("reads the PUBREC identifier after a long length field");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x82, 0x00, 0x12, 0x34};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x12, 0x34};
    shimClient.expect(pubrel, sizeof(pubrel));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(shimClient.received() == sent + 4);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubrec_incomplete() {
    IT("accepts a PUBREC without an identifier and sends no PUBREL");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x81, 0x00, 0x00};
    shimClient.respond(pubrec, sizeof(pubrec));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubrec_short() {
    IT("disconnects on a short PUBREC and sends no PUBREL");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x01, 0x00};
    shimClient.respond(pubrec, sizeof(pubrec));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_FALSE(rc);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(confirmedCount == 0);
    IS_FALSE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_qos2_handshake() {
    IT("calls the handler with the publish identifier on PUBCOMP, not on PUBREC");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte publish[] = {0x34, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x02, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(publish, sizeof(publish));
    rc = client.publish("topic", "payload", MQTT_QOS2, false);
    IS_TRUE(rc);
    IS_TRUE(client.getLastPacketId() == 2);

    byte pubrec[] = {0x50, 0x02, 0x00, 0x02};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x00, 0x02};
    shimClient.expect(pubrel, sizeof(pubrel));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 0);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x02};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 2);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_long() {
    IT("ignores bytes after the identifier in a long PUBCOMP");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x03, 0x00, 0x02, 0xFF};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 2);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_long_length_field_complete() {
    IT("reads the PUBCOMP identifier after a long length field");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x82, 0x00, 0x12, 0x34};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 0x1234);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_incomplete() {
    IT("accepts a PUBCOMP without an identifier without calling the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x81, 0x00, 0x00};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_id_zero() {
    IT("passes identifier 0 to the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x00};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 0);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_unknown_id() {
    IT("passes an identifier that was never sent to the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x02, 0xAB, 0xCD};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 0xABCD);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_short() {
    IT("disconnects on a short PUBCOMP without calling the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x01, 0x00};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_FALSE(rc);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(shimClient.received() == sent);
    IS_FALSE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_handler_survives_reconnect() {
    IT("keeps the handler registered across disconnect and reconnect");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    client.disconnect();
    IS_FALSE(client.connected());

    shimClient.respond(connack, sizeof(connack));
    rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x02};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 2);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_then_pubcomp() {
    IT("calls one handler for a PUBACK and then a PUBCOMP, in arrival order");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 1);
    IS_TRUE(lastConfirmedId == 2);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x03};
    shimClient.respond(pubcomp, sizeof(pubcomp));
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 2);
    IS_TRUE(lastConfirmedId == 3);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_handler_removed() {
    IT("calls nothing for PUBACK or PUBCOMP after the handler is removed");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    client.setPublishConfirmedCallback(nullptr);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));
    rc = client.loop();
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x03};
    shimClient.respond(pubcomp, sizeof(pubcomp));
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_publish_in_pubcomp_handler() {
    IT("publishes the next QoS 2 message from inside the handler on PUBCOMP");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    handlerClient = &client;
    client.setPublishConfirmedCallback(publishingHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte first[] = {0x34, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x02, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(first, sizeof(first));
    rc = client.publish("topic", "payload", MQTT_QOS2, false);
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x02, 0x00, 0x02};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x00, 0x02};
    shimClient.expect(pubrel, sizeof(pubrel));
    rc = client.loop();
    IS_TRUE(rc);

    byte second[] = {0x34, 0x0F, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x03, 's', 'e', 'c', 'o', 'n', 'd'};
    shimClient.expect(second, sizeof(second));
    byte pubcomp[] = {0x70, 0x02, 0x00, 0x02};
    shimClient.respond(pubcomp, sizeof(pubcomp));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(lastConfirmedId == 2);
    IS_TRUE(handlerPublishResult);
    IS_TRUE(client.getLastPacketId() == 3);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_no_handler() {
    IT("accepts PUBACK, PUBREC and PUBCOMP with no handler and stays connected");
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));
    rc = client.loop();
    IS_TRUE(rc);

    byte pubrec[] = {0x50, 0x02, 0x00, 0x03};
    shimClient.respond(pubrec, sizeof(pubrec));
    byte pubrel[] = {0x62, 0x02, 0x00, 0x03};
    shimClient.expect(pubrel, sizeof(pubrel));
    rc = client.loop();
    IS_TRUE(rc);

    byte pubcomp[] = {0x70, 0x02, 0x00, 0x03};
    shimClient.respond(pubcomp, sizeof(pubcomp));
    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubrec_larger_than_buffer() {
    IT("ignores a PUBREC larger than the buffer and sends no PUBREL");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    // PUBREC with remaining length 258: 261 bytes in all, larger than the default 256-byte buffer
    byte packet[261] = {0x50, 0x82, 0x02, 0x00, 0x02};
    shimClient.respond(packet, sizeof(packet));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_pubcomp_larger_than_buffer() {
    IT("ignores a PUBCOMP larger than the buffer without calling the handler");
    reset_confirmed();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(confirmedHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    // PUBCOMP with remaining length 258: 261 bytes in all, larger than the default 256-byte buffer
    byte packet[261] = {0x70, 0x82, 0x02, 0x00, 0x02};
    shimClient.respond(packet, sizeof(packet));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(confirmedCount == 0);
    IS_TRUE(shimClient.received() == sent);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int main() {
    SUITE("QoS 2 publish confirmation");

    test_pubrec_sends_pubrel();
    test_pubrec_long();
    test_pubrec_long_length_field();
    test_pubrec_incomplete();
    test_pubrec_short();
    test_qos2_handshake();
    test_pubcomp_long();
    test_pubcomp_long_length_field_complete();
    test_pubcomp_incomplete();
    test_pubcomp_id_zero();
    test_pubcomp_unknown_id();
    test_pubcomp_short();
    test_pubcomp_handler_survives_reconnect();
    test_puback_then_pubcomp();
    test_handler_removed();
    test_publish_in_pubcomp_handler();
    test_no_handler();
    test_pubrec_larger_than_buffer();
    test_pubcomp_larger_than_buffer();

    FINISH
}
