//
// FILE            iotajsonMeasuresTest.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The measures as records: what the record is, its time, where it goes, and what is refused
//
#include <stdio.h>                                    // snprintf, sscanf
#include <string.h>                                   // strcmp, strcpy, strlen, strstr, memset
#include <time.h>                                     // time

#include "iotaTest.h"                                 // driver, driverStartAll, testBroker*, mqttMessage, memoryFailsAt

#define JSON "Content-Type: application/json"



COR_TEST(theEndpointsOfDataChannels)
{
  COR_CHECK_INT(driverStart("{}"), BRIDGE_OK);

  COR_CHECK_INT(driver.channelAdd("key",       BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("key",       BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("key/dev",   BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("",          BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.channelAdd("/dev",      BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.channelAdd("key/",      BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);
  COR_CHECK_INT(driver.channelAdd("key/dev/t", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_BAD_INPUT);

  COR_CHECK_INT(driver.channelDel("other"),   BRIDGE_NOT_FOUND);
  COR_CHECK_INT(driver.channelDel("key"),     BRIDGE_OK);
  COR_CHECK_INT(driver.channelDel("key"),     BRIDGE_NOT_FOUND);
  COR_CHECK_INT(driver.channelDel("key/dev"), BRIDGE_OK);

  memoryFailsAt(0);
  COR_CHECK_INT(driver.channelAdd("a", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_ERR);
  memoryFailsAt(1);
  COR_CHECK_INT(driver.channelAdd("a", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_ERR);
  memoryBack();
  COR_CHECK_INT(driver.channelDel("a"), BRIDGE_NOT_FOUND);
  COR_CHECK_INT(driver.channelAdd("a", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelDel("a"), BRIDGE_OK);

  driver.close();
}



COR_TEST(theRecordOfAMeasure)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("grp", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("grp/own", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  //
  // The device's keys, id and type renamed, TimeInstant the time - on the group's DataChannel, or the device's own
  //
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=grp&i=dev", JSON,
                               "{\"t\":21.5,\"id\":\"x\",\"type\":\"y\",\"on\":true,\"no\":null,\"l\":[1,{\"a\":2}],\"TimeInstant\":\"2026-10-20T21:00:00Z\"}"), 200);
  COR_CHECK_STR(testBrokerHttpBody, "{}");
  COR_CHECK_STR(testBrokerSaid(), "sampleIn iotajson grp {\"t\":21.5,\"measure_id\":\"x\",\"measure_type\":\"y\",\"on\":true,\"no\":null,\"l\":[1,{\"a\":2}],"
                                  "\"@deviceId\":\"dev\",\"@apikey\":\"grp\"} 1792530000000000000\n");

  testBrokerForget();
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=grp&i=own&t=2026-10-20T21:00:00Z", JSON, "{\"t\":1}"), 200);
  COR_CHECK_STR(testBrokerSaid(), "sampleIn iotajson grp/own {\"t\":1,\"@deviceId\":\"own\",\"@apikey\":\"grp\"} 1792530000000000000\n");

  //
  // A TimeInstant that is no time stays what the device said: a key
  //
  testBrokerForget();
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=grp&i=dev&t=2026-10-20T21:00:00Z", JSON, "{\"TimeInstant\":\"noon\"}"), 200);
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=grp&i=dev&t=2026-10-20T21:00:00Z", JSON, "{\"TimeInstant\":12}"), 200);
  COR_CHECK_STR(testBrokerSaid(), "sampleIn iotajson grp {\"TimeInstant\":\"noon\",\"@deviceId\":\"dev\",\"@apikey\":\"grp\"} 1792530000000000000\n"
                                  "sampleIn iotajson grp {\"TimeInstant\":12,\"@deviceId\":\"dev\",\"@apikey\":\"grp\"} 1792530000000000000\n");

  driver.close();
}



COR_TEST(aMultiMeasure)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  //
  // In time order, and the device's own where the times are the same
  //
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=th&i=d&t=2026-10-20T21:00:00Z", JSON,
                               "[{\"n\":1,\"TimeInstant\":\"2026-10-20T21:00:02Z\"},{\"n\":2},{\"n\":3},{\"n\":4,\"TimeInstant\":\"2026-10-20T20:59:59Z\"}]"), 200);
  COR_CHECK_STR(testBrokerSaid(), "sampleIn iotajson th {\"n\":4,\"@deviceId\":\"d\",\"@apikey\":\"th\"} 1792529999000000000\n"
                                  "sampleIn iotajson th {\"n\":2,\"@deviceId\":\"d\",\"@apikey\":\"th\"} 1792530000000000000\n"
                                  "sampleIn iotajson th {\"n\":3,\"@deviceId\":\"d\",\"@apikey\":\"th\"} 1792530000000000000\n"
                                  "sampleIn iotajson th {\"n\":1,\"@deviceId\":\"d\",\"@apikey\":\"th\"} 1792530002000000000\n");

  testBrokerForget();
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=th&i=d", JSON, "[]"), 200);
  COR_CHECK_STR(testBrokerSaid(), "");

  driver.close();
}



COR_TEST(whatIsNoMeasure)
{
  static const char* bodyV[] = { "42", "\"t\"", "null", "{\"t\":", "{\"t\":1} x", "[1]", "[{\"t\":1},2]", "[[{\"t\":1}]]" };

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th",      BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("dev/one", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  for (int ix = 0; ix < (int) (sizeof(bodyV) / sizeof(bodyV[0])); ix++)
  {
    COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=th&i=d", JSON, bodyV[ix]), 400);
    COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"BAD_PAYLOAD\",\"message\":\"a measure is a JSON object, or an array of them\"}");
  }

  //
  // No DataChannel for it: no group, or a group's devices and not this one - an apikey is the whole of the first part
  //
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=de&i=one", JSON, "{}"), 404);
  COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"DEVICE_GROUP_NOT_FOUND\",\"message\":\"Couldn't find device group for apikey de\"}");
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=dev&i=two", JSON, "{}"), 404);
  COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"DEVICE_NOT_FOUND\",\"message\":\"No device was found with id:two and apikey dev\"}");

  mqttMessage("/th/d/attrs", "42");                   // over MQTT: logged and dropped
  COR_CHECK_STR(testBrokerSaid(), "");

  driver.close();
}



COR_TEST(oneAttribute)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  #define ATTR(type, body, value)                                                                                              \
    testBrokerForget();                                                                                                        \
    COR_CHECK_INT(testBrokerHttp("POST", "/iot/json/attrs/a", "k=th&i=d&t=2026-10-20T21:00:00Z", "Content-Type: " type, body), 200);  \
    COR_CHECK_STR(testBrokerSaid(), "sampleIn iotajson th {\"a\":" value ",\"@deviceId\":\"d\",\"@apikey\":\"th\"} 1792530000000000000\n")

  ATTR("application/json",              "17",             "17");
  ATTR("application/json",              "{\"b\":[1]}",    "{\"b\":[1]}");
  ATTR("application/json",              "J.",             "\"4a2e\"");
  ATTR("text/plain;charset=utf-8",      "17",             "\"17\"");
  ATTR("text/plain",                    "say \"hi\"",     "\"say \\\"hi\\\"\"");
  ATTR("text/plain",                    "",               "\"\"");
  ATTR("application/octet-stream",      "17",             "\"3137\"");

  //
  // MQTT: JSON, else the bytes as hex - none of them too
  //
  static const char bytes[] = { 0x00, (char) 0xff, 0x10 };

  testBrokerForget();
  mqttMessage("/th/d/attrs/a", "true");
  mqttMessageBytes("/th/d/attrs/a", bytes, sizeof(bytes));
  mqttMessageBytes("/th/d/attrs/a", NULL, 0);
  COR_CHECK(strstr(testBrokerSaid(), "sampleIn iotajson th {\"a\":true,\"@deviceId\":\"d\",\"@apikey\":\"th\"} ") != NULL);
  COR_CHECK(strstr(testBrokerSaid(), "sampleIn iotajson th {\"a\":\"00ff10\",\"@deviceId\":\"d\",\"@apikey\":\"th\"} ") != NULL);
  COR_CHECK(strstr(testBrokerSaid(), "sampleIn iotajson th {\"a\":\"\",\"@deviceId\":\"d\",\"@apikey\":\"th\"} ") != NULL);

  driver.close();
}



// -----------------------------------------------------------------------------
//
// timeOf - the time the record of a measure with this 't' has; 0: the arrival time - 't' was not taken
//
static long long timeOf(const char* t)
{
  char      params[128];
  long long recordTime = -1;
  long long now        = (long long) time(NULL) * 1000000000LL;

  testBrokerForget();
  snprintf(params, sizeof(params), "k=th&i=dev&d={}&t=%s", t);
  COR_CHECK_INT(testBrokerHttp("GET", "/iot/json", params, NULL, NULL), 200);
  COR_CHECK_INT(sscanf(testBrokerSaid(), "sampleIn %*s %*s %*s %lld", &recordTime), 1);

  return ((recordTime >= now) && (recordTime < now + 60 * 1000000000LL)) ? 0 : recordTime;
}

COR_TEST(theTimeOfAMeasure)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  //
  // ISO 8601, by hand: date -u -d <time> +%s
  //
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00Z"),               1792530000000000000LL);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00.5Z"),             1792530000500000000LL);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00.1234567899Z"),    1792530000123456789LL);
  COR_CHECK_INT(timeOf("2026-10-20T23:00:00+02:00"),          1792530000000000000LL);
  COR_CHECK_INT(timeOf("2026-10-20T15:30:00.25-05:30"),       1792530000250000000LL);
  COR_CHECK_INT(timeOf("2024-02-29T00:00:00Z"),               1709164800000000000LL);
  COR_CHECK_INT(timeOf("2000-02-29T12:00:00Z"),                951825600000000000LL);
  COR_CHECK_INT(timeOf("2016-12-31T23:59:60Z"),               1483228800000000000LL);   // a leap second
  COR_CHECK_INT(timeOf("1969-12-31T23:59:59Z"),                       -1000000000LL);

  //
  // Not a time
  //
  COR_CHECK_INT(timeOf(""),                          0);
  COR_CHECK_INT(timeOf("yesterday"),                 0);
  COR_CHECK_INT(timeOf("2026-10-20"),                0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00"),       0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00.Z"),     0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00Zulu"),   0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00+2"),     0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00+02:00x"), 0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00+24:00"), 0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00+02:60"), 0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:00+-2:00"), 0);
  COR_CHECK_INT(timeOf("2026-10-20T-1:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-10-20T 1:00:00Z"),      0);
  COR_CHECK_INT(timeOf("-026-10-20T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-00-20T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-13-20T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-10-00T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-11-31T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-02-29T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2100-02-29T21:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-10-20T24:00:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-10-20T21:60:00Z"),      0);
  COR_CHECK_INT(timeOf("2026-10-20T21:00:61Z"),      0);

  //
  // A time that 64 bits of nanoseconds cannot say
  //
  COR_CHECK_INT(timeOf("2262-04-11T23:47:15Z"),      9223372035000000000LL);
  COR_CHECK_INT(timeOf("9999-12-31T23:59:59Z"),      0);
  COR_CHECK_INT(timeOf("0001-01-01T00:00:00Z"),      0);

  driver.close();
}



COR_TEST(aMeasureThatIsNotStoredIsNotAnswered200)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  testBrokerAnswer = BRIDGE_ERR;                      // the broker wrote nothing
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=th&i=d", JSON, "{\"t\":1}"), 500);
  COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"INTERNAL_ERROR\",\"message\":\"the measure could not be stored\"}");
  testBrokerAnswer = BRIDGE_NOT_FOUND;                // nobody asked for it: no error
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=th&i=d", JSON, "{\"t\":1}"), 200);
  testBrokerAnswer = BRIDGE_OK;

  driver.close();
}



//
// noMemory - each allocation of a request fails, one after the other: the device is told
//
static void noMemory(const char* path, const char* type, const char* body, const char* record)
{
  int n = 0;

  for (;; n++)
  {
    testBrokerForget();
    memoryFailsAt(n);

    int  status = testBrokerHttp("POST", path, "k=th&i=d", type, body);
    bool failed = memoryBack();

    if (failed == false)
    {
      COR_CHECK_INT(status, 200);
      COR_CHECK(strstr(testBrokerSaid(), record) != NULL);
      break;
    }

    COR_CHECK_INT(status, 500);

    if ((status != 500) || (n > 100))
      break;
  }

  COR_CHECK(n > 2);
}

COR_TEST(aMeasureAndNoMemory)
{
  static char big[60 * 1024];                         // more than the buffers on the stack: the trees are malloc'd

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  int len = snprintf(big, sizeof(big), "[{\"t\":[0");
  while (len < (int) sizeof(big) - 100)
    len += snprintf(&big[len], sizeof(big) - len, ",1");
  snprintf(&big[len], sizeof(big) - len, "]},{\"end\":1}]");
  noMemory("/iot/json", JSON, big, "{\"end\":1,");

  noMemory("/iot/json",         JSON,                                     "{\"t\":1}", "{\"t\":1,");
  noMemory("/iot/json/attrs/a", JSON,                                     &big[5],     "{\"a\":\"3a5b30");

  memset(big, 'x', sizeof(big) - 1);
  noMemory("/iot/json/attrs/a", "Content-Type: text/plain",               big,         "{\"a\":\"xxxx");
  noMemory("/iot/json/attrs/a", "Content-Type: application/octet-stream", big,         "{\"a\":\"7878");
  big[0] = '"';
  big[sizeof(big) - 2] = '"';
  noMemory("/iot/json/attrs/a", JSON,                                     big,         "{\"a\":\"xxxx");

  driver.close();
}



//
// noChunk - the allocator that a tree is built in gets no more than the buffer on the stack; anything else is there
//
static void* noChunk(size_t size)
{
  return (size == 16 * 1024) ? NULL : __real_malloc(size);
}

COR_TEST(noMemoryWhereverTheBufferOnTheStackEnds)
{
  static char body[2048];
  int         stored = 0;
  int         lost   = 0;

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  //
  // One value more each time: the first allocation that does not fit is another one each time, from the last of the
  // record to the first of the tree
  //
  for (int values = 1; values < 200; values++)
  {
    int len = snprintf(body, sizeof(body), "{\"t\":[0");

    for (int ix = 1; ix < values; ix++)
      len += snprintf(&body[len], sizeof(body) - len, ",1");
    snprintf(&body[len], sizeof(body) - len, "]}");

    testBrokerForget();
    mallocMock = noChunk;
    int status = testBrokerHttp("POST", "/iot/json", "k=th&i=d", JSON, body);
    mallocMock = NULL;

    if (strcmp(testBrokerSaid(), "") != 0)
      stored++;
    else
    {
      COR_CHECK_INT(status, 500);
      lost++;
    }
  }

  COR_CHECK(stored > 0);
  COR_CHECK(lost > 0);
  driver.close();
}



COR_TEST(oneAttributeAndNoMemoryWhereverTheBufferOnTheStackEnds)
{
  static char body[9 * 1024];

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("th", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);

  for (int len = 1000; len < 8900; len += 100)        // not JSON: the text, and then its hex, twice as long
  {
    memset(body, 'x', len);
    body[len] = 0;

    testBrokerForget();
    mallocMock = noChunk;
    int status = testBrokerHttp("POST", "/iot/json/attrs/a", "k=th&i=d", JSON, body);
    mallocMock = NULL;

    COR_CHECK_INT(status, (strcmp(testBrokerSaid(), "") != 0) ? 200 : 500);
    if (len > 8000)
      COR_CHECK_INT(status, 500);
  }

  strcpy(body, "[0");                                 // JSON, and no memory for its tree: that is not "not JSON"
  for (int ix = 2; ix < 1000; ix += 2)
    strcpy(&body[ix], ",1");
  strcpy(&body[1000], "]");
  mallocMock = noChunk;
  testBrokerForget();
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json/attrs/a", "k=th&i=d", JSON, body), 500);
  COR_CHECK_STR(testBrokerSaid(), "");
  mallocMock = NULL;

  driver.close();
}
