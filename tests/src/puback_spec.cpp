#include "BDDTest.h"
#include "Buffer.h"
#include "PubSubClient.h"
#include "ShimClient.h"
#include "trace.h"

byte server[] = {172, 16, 0, 2};

// function declarations
void callback(char* topic, uint8_t* payload, size_t plength);
void pubackHandler(uint16_t packetId);
void reset_puback();
int test_last_packet_id_publish();
int test_last_packet_id_begin_publish();
int test_last_packet_id_subscribe();
int test_puback_calls_handler();
int test_puback_id_zero();
int test_puback_handler_survives_reconnect();
int test_puback_long();
int test_puback_long_length_field_complete();

int pubackCount = 0;
uint16_t lastPubackId = 0;

void callback(_UNUSED_ char* topic, _UNUSED_ uint8_t* payload, _UNUSED_ size_t plength) {
    // handle message arrived
}

void pubackHandler(uint16_t packetId) {
    pubackCount++;
    lastPubackId = packetId;
}

void reset_puback() {
    pubackCount = 0;
    lastPubackId = 0xFFFF;
}

int test_last_packet_id_publish() {
    IT("returns the identifier of a QoS 1 publish");
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte publish[] = {0x32, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x02, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(publish, sizeof(publish));

    rc = client.publish("topic", "payload", MQTT_QOS1, false);
    IS_TRUE(rc);
    IS_TRUE(client.getLastPacketId() == 2);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_last_packet_id_begin_publish() {
    IT("returns the identifier of a QoS 1 beginPublish/endPublish");
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte publish[] = {0x32, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x02, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(publish, sizeof(publish));

    rc = client.beginPublish("topic", 7, MQTT_QOS1, false);
    IS_TRUE(rc);
    client.write((const uint8_t*)"payload", 7);
    rc = client.endPublish();
    IS_TRUE(rc);
    IS_TRUE(client.getLastPacketId() == 2);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_last_packet_id_subscribe() {
    IT("shares the identifier sequence with subscribe");
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte subscribe[] = {0x82, 0xa, 0x0, 0x2, 0x0, 0x5, 't', 'o', 'p', 'i', 'c', 0x0};
    shimClient.expect(subscribe, sizeof(subscribe));
    byte publish[] = {0x32, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x03, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(publish, sizeof(publish));

    rc = client.subscribe("topic");
    IS_TRUE(rc);
    IS_TRUE(client.getLastPacketId() == 2);

    rc = client.publish("topic", "payload", MQTT_QOS1, false);
    IS_TRUE(rc);
    IS_TRUE(client.getLastPacketId() == 3);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_calls_handler() {
    IT("calls the handler once with the PUBACK identifier");
    reset_puback();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));

    uint16_t sent = shimClient.received();
    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(pubackCount == 1);
    IS_TRUE(lastPubackId == 2);
    IS_TRUE(client.connected());
    IS_TRUE(shimClient.received() == sent);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_id_zero() {
    IT("passes identifier 0 to the handler");
    reset_puback();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x00};
    shimClient.respond(puback, sizeof(puback));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(pubackCount == 1);
    IS_TRUE(lastPubackId == 0);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_handler_survives_reconnect() {
    IT("keeps the handler across disconnect and reconnect");
    reset_puback();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    client.disconnect();
    IS_FALSE(client.connected());

    shimClient.respond(connack, sizeof(connack));
    rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(pubackCount == 1);
    IS_TRUE(lastPubackId == 2);

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_long() {
    IT("ignores bytes after the identifier in a long PUBACK");
    reset_puback();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x03, 0x00, 0x02, 0xFF};
    shimClient.respond(puback, sizeof(puback));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(pubackCount == 1);
    IS_TRUE(lastPubackId == 2);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int test_puback_long_length_field_complete() {
    IT("calls the handler for a complete PUBACK with a 2-byte length field");
    reset_puback();
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte puback[] = {0x40, 0x82, 0x00, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(pubackCount == 1);
    IS_TRUE(lastPubackId == 2);
    IS_TRUE(client.connected());

    IS_FALSE(shimClient.error());

    END_IT
}

int main() {
    SUITE("PUBACK");
    test_last_packet_id_publish();
    test_last_packet_id_begin_publish();
    test_last_packet_id_subscribe();
    test_puback_calls_handler();
    test_puback_id_zero();
    test_puback_handler_survives_reconnect();
    test_puback_long();
    test_puback_long_length_field_complete();
    FINISH
}
