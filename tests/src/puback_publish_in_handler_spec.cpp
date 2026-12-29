#include "BDDTest.h"
#include "Buffer.h"
#include "PubSubClient.h"
#include "ShimClient.h"
#include "trace.h"

byte server[] = {172, 16, 0, 2};

// function declarations
void callback(char* topic, uint8_t* payload, size_t plength);
void pubackHandler(uint16_t packetId);
int test_publish_in_handler();

PubSubClient* handlerClient = nullptr;
uint16_t lastPubackId = 0;
bool handlerPublishResult = false;

void callback(_UNUSED_ char* topic, _UNUSED_ uint8_t* payload, _UNUSED_ size_t plength) {
    // handle message arrived
}

void pubackHandler(uint16_t packetId) {
    lastPubackId = packetId;
    handlerPublishResult = handlerClient->publish("topic", "second", MQTT_QOS1, false);
}

int test_publish_in_handler() {
    IT("publishes the next QoS 1 message from inside the PUBACK handler");
    ShimClient shimClient;
    shimClient.setAllowConnect(true);

    byte connack[] = {0x20, 0x02, 0x00, 0x00};
    shimClient.respond(connack, sizeof(connack));

    PubSubClient client(server, 1883, callback, shimClient);
    handlerClient = &client;
    client.setPublishConfirmedCallback(pubackHandler);
    bool rc = client.connect("client_test1");
    IS_TRUE(rc);

    byte first[] = {0x32, 0x10, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x02, 'p', 'a', 'y', 'l', 'o', 'a', 'd'};
    shimClient.expect(first, sizeof(first));
    rc = client.publish("topic", "payload", MQTT_QOS1, false);
    IS_TRUE(rc);

    byte second[] = {0x32, 0x0f, 0x00, 0x05, 't', 'o', 'p', 'i', 'c', 0x00, 0x03, 's', 'e', 'c', 'o', 'n', 'd'};
    shimClient.expect(second, sizeof(second));
    byte puback[] = {0x40, 0x02, 0x00, 0x02};
    shimClient.respond(puback, sizeof(puback));

    rc = client.loop();
    IS_TRUE(rc);
    IS_TRUE(lastPubackId == 2);
    IS_TRUE(handlerPublishResult);
    IS_TRUE(client.getLastPacketId() == 3);

    IS_FALSE(shimClient.error());

    END_IT
}

int main() {
    SUITE("PUBACK publish in handler");
    test_publish_in_handler();
    FINISH
}
