//
// FILE            iotajsonSouthTest.c
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// The southbound port: its resources, its parameters and its errors, as iotagent-json's
//
#include <string.h>                                   // memset, strcpy, strlen, strstr

#include "iotaTest.h"                                 // driver, driverStartAll, testBroker*

#define NOT_FOUND "{\"name\":\"NOT_FOUND\",\"message\":\"no such resource\"}"
#define MISSING(what) "{\"name\":\"MANDATORY_PARAMS_NOT_FOUND\",\"message\":\"Some of the mandatory params weren't found in the request: [" what "]\"}"



COR_TEST(theResourcesOfThePort)
{
  static const char* requestV[][2] =
  {
    { "GET",    "/" },                  { "GET",  "/iot/json/" },       { "GET",  "/iot/json/commands" }, { "POST", "/iot/json/attrs" },
    { "POST",   "/iot/json/attrs/" },   { "POST", "/iot/json/attrs/a/b" }, { "GET",  "/iot/json/attrs/a" },  { "PUT",  "/iot/json" },
    { "DELETE", "/iot/json" }
  };

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);

  for (int ix = 0; ix < (int) (sizeof(requestV) / sizeof(requestV[0])); ix++)
  {
    COR_CHECK_INT(testBrokerHttp(requestV[ix][0], requestV[ix][1], "k=key&i=dev&getCmd=1", NULL, NULL), 404);
    COR_CHECK_STR(testBrokerHttpBody, NOT_FOUND);
    COR_CHECK_STR(testBrokerHttpType, "application/json");
  }

  testBrokerHttpTooBig = 1;
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=key&i=dev", NULL, ""), 413);
  COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"PAYLOAD_TOO_LARGE\",\"message\":\"request entity too large\"}");
  testBrokerHttpTooBig = 0;

  driver.close();
}



COR_TEST(theMandatoryParameters)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);

  COR_CHECK_INT(testBrokerHttp("GET", "/iot/json", NULL, NULL, NULL), 400);
  COR_CHECK_STR(testBrokerHttpBody, MISSING("\\\"API Key\\\",\\\"Device Id\\\",\\\"Payload\\\""));
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json/commands", "k=&i=dev", NULL, "{}"), 400);
  COR_CHECK_STR(testBrokerHttpBody, MISSING("\\\"API Key\\\""));
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json/attrs/a", "k=key&i=", NULL, "1"), 400);
  COR_CHECK_STR(testBrokerHttpBody, MISSING("\\\"Device Id\\\""));
  COR_CHECK_INT(testBrokerHttp("GET", "/iot/json", "k=key&i=dev&getCmd=0", NULL, NULL), 400);
  COR_CHECK_STR(testBrokerHttpBody, MISSING("\\\"Payload\\\""));

  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json",          "k=key&i=dev", NULL, NULL), 200);    // a POST may be empty
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json/commands", "k=key&i=dev", NULL, NULL), 200);
  COR_CHECK_STR(testBrokerHttpBody, "{}");

  driver.close();
}



COR_TEST(aMeasureAndTheCommandsInOneRequest)
{
  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(driver.channelAdd("key", BridgeChannelTopic, BridgeDirectionIn), BRIDGE_OK);
  COR_CHECK_INT(driver.serviceExecute("iota-json+poll://key/dev/on", "e1", "{\"value\":1}"), BRIDGE_OK);
  COR_CHECK_INT(testBrokerHttp("GET", "/iot/json", "k=key&i=dev&getCmd=1&d={\"t\":1}", NULL, NULL), 200);
  COR_CHECK_STR(testBrokerHttpBody, "{\"on\":1}");
  COR_CHECK(strstr(testBrokerSaid(), "sampleIn iotajson key {\"t\":1,\"@deviceId\":\"dev\",\"@apikey\":\"key\"} ") != NULL);
  COR_CHECK(strstr(testBrokerSaid(), "\nserviceUpdateIn iotajson e1 executing {\"delivered\":true} - -\n") != NULL);
  driver.close();
}



COR_TEST(anErrorIsJsonWhateverTheDeviceIsCalled)
{
  char params[1024];

  COR_CHECK_INT(driverStartAll(), BRIDGE_OK);
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", "k=a\"b\\c\x01&i=dev", NULL, "{}"), 404);
  COR_CHECK_STR(testBrokerHttpBody, "{\"name\":\"DEVICE_GROUP_NOT_FOUND\",\"message\":\"Couldn't find device group for apikey a\\\"b\\\\c\\u0001\"}");

  memset(params, 1, sizeof(params));                  // the longest message, every byte escaped: cut between two of them
  params[0] = 'k';
  params[1] = '=';
  strcpy(&params[900], "&i=dev");
  COR_CHECK_INT(testBrokerHttp("POST", "/iot/json", params, NULL, "{}"), 404);
  COR_CHECK_STR(&testBrokerHttpBody[strlen(testBrokerHttpBody) - 14], "\\u0001\\u0001\"}");

  driver.close();
}
