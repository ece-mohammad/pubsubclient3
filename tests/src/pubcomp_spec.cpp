#include "BDDTest.h"
#include "Buffer.h"
#include "PubSubClient.h"
#include "ShimClient.h"
#include "trace.h"

byte server[] = {172, 16, 0, 2};

// function declarations
void callback(char* topic, uint8_t* payload, size_t plength);
void confirmedHandler(uint16_t packetId);
void reset_confirmed();
int test_pubrec_sends_pubrel();
int test_pubrec_long();
int test_pubrec_long_length_field();
int test_pubrec_incomplete();
int test_pubrec_short();

int confirmedCount = 0;
uint16_t lastConfirmedId = 0;

void callback(_UNUSED_ char* topic, _UNUSED_ uint8_t* payload, _UNUSED_ size_t plength) {
    // handle message arrived
}

void confirmedHandler(uint16_t packetId) {
    confirmedCount++;
    lastConfirmedId = packetId;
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

int main() {
    SUITE("QoS 2 publish confirmation");

    test_pubrec_sends_pubrel();
    test_pubrec_long();
    test_pubrec_long_length_field();
    test_pubrec_incomplete();
    test_pubrec_short();

    FINISH
}
