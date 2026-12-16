// Copyright (c) 2026 WSO2 LLC. (http://www.wso2.org).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/lang.runtime;
import ballerina/observe;
import ballerina/observe.mockextension;
import ballerina/test;

// Observability is turned on for the tests in tests/Config.toml. Each test here uses its own topics and consumer
// groups, so the series and spans it checks are its own.

const string OBS_GROUP = "observability";
// Tests that read the mock tracer's spans. The mock tracer cannot return spans in a GraalVM native image, so the
// build leaves this group out of GraalVM test runs.
const string OBS_SPAN_GROUP = "observability-spans";

const string OBS_CLIENT_TOPIC = "obs-client-topic";
const string OBS_CLIENT_GROUP = "obs-client-group";
const string OBS_PAYLOAD_TOPIC = "obs-payload-topic";
const string OBS_PAYLOAD_GROUP = "obs-payload-group";
const string OBS_NO_SEEK_GROUP = "obs-payload-no-seek-group";
const string OBS_LISTENER_TOPIC = "obs-listener-topic";
const string OBS_LISTENER_GROUP = "obs-listener-group";
const string OBS_BINDING_TOPIC = "obs-binding-topic";
const string OBS_BINDING_GROUP = "obs-binding-group";
const string OBS_REBALANCE_TOPIC = "obs-rebalance-topic";
const string OBS_REBALANCE_GROUP = "obs-rebalance-group";
const string OBS_TRANSACTION_TOPIC = "obs-transaction-topic";
const string OBS_FAILURE_TOPIC = "obs-failure-topic";
// Not a valid topic name, so the broker rejects it and the listener's poll fails
const string OBS_INVALID_TOPIC = "obs invalid topic";

const string OBS_SERVER_ADDRESS = "localhost";
const string OBS_SERVER_PORT = "9092";
const string OBS_HANDLER = "onConsumerRecord";

// The mock tracer propagates no trace context, so the records carry the trace context of a producer that is not this
// test, as records from another service would
function obsTraceparent(int span) returns string =>
    string `00-0af7651916cd43dd8448eb211c80319c-${(span + 1000000000000000).toString()}-01`;

// The tag keys of each event_* metric, from the observability design
final readonly & map<string[]> OBS_ALLOWED_TAG_KEYS = {
    "event_total": ["module", "protocol", "type", "server.address", "server.port", "destination.template",
        "destination.kind", "consumer.group", "destination.partition", "event.stage", "event.outcome",
        "event.outcome_reason", "handler.name", "event.type", "event.backfill"],
    "event_bytes_transferred_total": ["module", "protocol", "type", "server.address", "server.port",
        "destination.template", "destination.kind", "direction"],
    "event_databinding_duration_seconds": ["module", "protocol", "type", "server.address", "server.port",
        "destination.template", "destination.kind", "handler.name", "error.type"],
    "event_internal_operation_duration_seconds": ["module", "protocol", "type", "server.address", "server.port",
        "destination.template", "destination.kind", "operation.type", "error.type"],
    "event_inprogress": ["module", "protocol", "type", "server.address", "server.port", "destination.template",
        "destination.kind", "consumer.group", "destination.partition", "inprogress.kind"],
    "event_links_active": ["module", "protocol", "type", "server.address", "server.port", "destination.template",
        "link.kind"]
};

// Tags whose values are unbounded: spans only
final readonly & string[] OBS_EVENT_SCOPED_TAGS = ["event.position", "event.created", "event.size", "event.key",
    "destination.name", "event.batch_size"];

function obsMetricValue(string name, map<string> tags) returns float {
    float total = 0;
    foreach observe:Metric metric in observe:getAllMetrics() {
        if metric.name != name || !obsHasTags(metric.tags, tags) {
            continue;
        }
        int|float value = metric.value;
        total += value is int ? <float>value : value;
    }
    return total;
}

function obsHasMetric(string name, map<string> tags) returns boolean {
    foreach observe:Metric metric in observe:getAllMetrics() {
        if metric.name == name && obsHasTags(metric.tags, tags) {
            return true;
        }
    }
    return false;
}

function obsHasTags(map<string> actual, map<string> expected) returns boolean {
    foreach [string, string] [key, value] in expected.entries() {
        if actual[key] != value {
            return false;
        }
    }
    return true;
}

// The event_total count of one stage of a topic's events
function obsEvents(string topic, string group, string stage, string outcome, string reason = "none",
        string handlerName = "none", string 'type = "client") returns int {
    return <int>obsMetricValue("event_total", {
        "module": "kafka",
        "protocol": "kafka",
        "type": 'type,
        "server.address": OBS_SERVER_ADDRESS,
        "server.port": OBS_SERVER_PORT,
        "destination.template": topic,
        "destination.kind": "topic",
        "consumer.group": group,
        "destination.partition": "0",
        "event.stage": stage,
        "event.outcome": outcome,
        "event.outcome_reason": reason,
        "handler.name": handlerName,
        "event.type": "message",
        "event.backfill": "none"
    });
}

function obsInProgress(string topic, string group, string kind) returns float =>
    obsMetricValue("event_inprogress", {
        "destination.template": topic,
        "consumer.group": group,
        "destination.partition": "0",
        "inprogress.kind": kind
    });

function obsInProgressSeries(string topic, string group, string kind) returns boolean =>
    obsHasMetric("event_inprogress", {
        "destination.template": topic,
        "consumer.group": group,
        "inprogress.kind": kind
    });

function obsLinksActive(string 'type) returns float => obsMetricValue("event_links_active", {
    "module": "kafka",
    "type": 'type,
    "server.address": OBS_SERVER_ADDRESS,
    "server.port": OBS_SERVER_PORT,
    "destination.template": "none",
    "link.kind": "connection"
});

// Polls the condition every 100 ms for up to the given number of seconds
function obsWaitUntil(function () returns boolean condition, decimal timeoutSeconds = 30) returns boolean {
    int attempts = <int>(timeoutSeconds * 10);
    foreach int i in 0 ..< attempts {
        if condition() {
            return true;
        }
        runtime:sleep(0.1);
    }
    return condition();
}

// Polls until the consumer has received the given number of records in total
function obsPollRecords(Consumer consumer, int count) returns BytesConsumerRecord[]|error {
    BytesConsumerRecord[] received = [];
    foreach int i in 0 ..< 20 {
        BytesConsumerRecord[] records = check consumer->poll(1);
        received.push(...records);
        if received.length() >= count {
            break;
        }
    }
    return received;
}

// The mock tracer keeps the spans per service. The calls a test function makes are spans of the default service,
// and the runtime names the services of this package ballerinax_kafka_svc_<N>.
function obsSpans() returns mockextension:Span[] {
    mockextension:Span[] spans = [];
    string[] serviceNames = ["Ballerina"];
    foreach int i in 0 ..< 300 {
        serviceNames.push(string `ballerinax_kafka_svc_${i}`);
    }
    foreach string serviceName in serviceNames {
        spans.push(...mockextension:getFinishedSpans(serviceName));
    }
    return spans;
}

function obsSpansOf(string operationName, map<string> tags) returns mockextension:Span[] =>
    obsSpans().filter(span => span.operationName == operationName && obsHasTags(span.tags, tags));

float obsClientLinksBefore = 0;

// A producer and a consumer that commits itself: received, in flight, settled by commits and released by seeks
@test:Config {groups: [OBS_GROUP]}
function testObservedClientConsumer() returns error? {
    kafkaTopics.push(OBS_CLIENT_TOPIC);
    obsClientLinksBefore = obsLinksActive("client");
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-01"});
    check obsProducer->send({topic: OBS_CLIENT_TOPIC, key: "key-0".toBytes(), value: "m0".toBytes(), partition: 0,
        headers: {"traceparent": obsTraceparent(0)}});
    RecordMetadata metadata = check obsProducer->sendWithMetadata({topic: OBS_CLIENT_TOPIC, value: "m1".toBytes()});
    test:assertEquals(metadata.partition, 0);
    check obsProducer->send({topic: OBS_CLIENT_TOPIC, value: "m2".toBytes()});
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore + 1.0, "the producer's link is not up");
    check obsProducer->close();
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore, "the producer's link is still up");
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, "none", "published", "success"), 3);
    test:assertEquals(obsMetricValue("event_bytes_transferred_total", {
        "destination.template": OBS_CLIENT_TOPIC,
        "direction": "outbound"
    }), 6.0);

    Consumer consumer = check new (DEFAULT_URL, {
        topics: [OBS_CLIENT_TOPIC],
        groupId: OBS_CLIENT_GROUP,
        clientId: "obs-consumer-01",
        offsetReset: OFFSET_RESET_EARLIEST,
        autoCommit: false
    });
    BytesConsumerRecord[] records = check obsPollRecords(consumer, 3);
    test:assertEquals(records.length(), 3);
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "received", "success"), 3);
    test:assertEquals(obsMetricValue("event_bytes_transferred_total", {
        "destination.template": OBS_CLIENT_TOPIC,
        "direction": "inbound"
    }), 6.0);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 3.0);
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore + 1.0, "the consumer's link is not up");

    // A commit of offset 2 settles the records below it
    check consumer->commitOffset([{partition: {topic: OBS_CLIENT_TOPIC, partition: 0}, offset: 2}]);
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "settled", "accepted"), 2);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 1.0);

    // A seek back releases the records from there, which are received again
    check consumer->seek({partition: {topic: OBS_CLIENT_TOPIC, partition: 0}, offset: 2});
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "settled", "released"), 1);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 0.0);
    records = check obsPollRecords(consumer, 1);
    test:assertEquals(records.length(), 1);
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "received", "success"), 4);

    // Seeking every assigned partition to the beginning releases what is in flight
    check consumer->seekToBeginning([]);
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "settled", "released"), 2);
    records = check obsPollRecords(consumer, 3);
    test:assertEquals(records.length(), 3);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 3.0);

    // Seeking to the end delivers nothing again, so the records stay in flight
    check consumer->seekToEnd([{topic: OBS_CLIENT_TOPIC, partition: 0}]);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 3.0);

    // A commit of everything settles every record in flight
    check consumer->'commit();
    test:assertEquals(obsEvents(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "settled", "accepted"), 5);
    test:assertEquals(obsInProgress(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"), 0.0);

    check consumer->close();
    test:assertFalse(obsInProgressSeries(OBS_CLIENT_TOPIC, OBS_CLIENT_GROUP, "inflight"),
            "the in-flight series is not removed on close");
    test:assertEquals(obsLinksActive("client"), obsClientLinksBefore, "the consumer's link is still up");

    // A closed client fails to poll and to send
    BytesConsumerRecord[]|Error pollResult = consumer->poll(1);
    test:assertTrue(pollResult is Error);
    string[]|Error payloadResult = consumer->pollPayload(1);
    test:assertTrue(payloadResult is Error);
}

@test:Config {groups: [OBS_GROUP, OBS_SPAN_GROUP], dependsOn: [testObservedClientConsumer]}
function testObservedClientSpans() returns error? {
    map<string> serverTags = {
        "module": "kafka",
        "protocol": "kafka",
        "type": "client",
        "server.address": OBS_SERVER_ADDRESS,
        "server.port": OBS_SERVER_PORT,
        "destination.kind": "topic"
    };

    mockextension:Span[] sends = obsSpansOf("ballerinax/kafka/Producer:send", {"destination.name": OBS_CLIENT_TOPIC});
    test:assertEquals(sends.length(), 2);
    foreach mockextension:Span span in sends {
        test:assertTrue(obsHasTags(span.tags, serverTags), "server tags of " + span.tags.toString());
        test:assertEquals(span.tags["destination.template"], OBS_CLIENT_TOPIC);
        test:assertEquals(span.tags["destination.partition"], "0");
        test:assertEquals(span.tags["event.size"], "2");
        test:assertTrue(span.tags.hasKey("event.position"), "no event.position on a send");
    }
    test:assertEquals(sends.filter(span => span.tags["event.key"] == "key-0").length(), 1);
    test:assertEquals(obsSpansOf("ballerinax/kafka/Producer:sendWithMetadata",
            {"destination.name": OBS_CLIENT_TOPIC, "event.position": "1"}).length(), 1);

    mockextension:Span[] polls = obsSpansOf("ballerinax/kafka/Consumer:poll",
            {"destination.name": OBS_CLIENT_TOPIC, "consumer.group": OBS_CLIENT_GROUP});
    test:assertTrue(polls.length() > 0, "no poll span with records");
    int polled = 0;
    foreach mockextension:Span span in polls {
        test:assertTrue(obsHasTags(span.tags, serverTags), "server tags of " + span.tags.toString());
        polled += check int:fromString(span.tags["event.batch_size"] ?: "0");
    }
    test:assertEquals(polled, 7);

    // A commit is a settled span with the number of records it commits
    mockextension:Span[] commits = obsSpansOf("ballerinax/kafka/Consumer:commitOffset",
            {"consumer.group": OBS_CLIENT_GROUP});
    test:assertEquals(commits.length(), 1);
    test:assertEquals(commits[0].tags["event.stage"], "settled");
    test:assertEquals(commits[0].tags["event.outcome"], "accepted");
    test:assertEquals(commits[0].tags["event.batch_size"], "2");
    test:assertEquals(commits[0].tags["destination.name"], OBS_CLIENT_TOPIC);
    commits = obsSpansOf("ballerinax/kafka/Consumer:commit", {"consumer.group": OBS_CLIENT_GROUP});
    test:assertEquals(commits.length(), 1);
    test:assertEquals(commits[0].tags["event.batch_size"], "3");
}

// A consumer that binds payloads: a record that cannot be bound is skipped, or sought back to and released
@test:Config {groups: [OBS_GROUP]}
function testObservedPayloadBinding() returns error? {
    kafkaTopics.push(OBS_PAYLOAD_TOPIC);
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-02"});
    foreach string value in ["1", "2", "not a number", "4"] {
        check obsProducer->send({topic: OBS_PAYLOAD_TOPIC, value: value.toBytes(), partition: 0});
    }
    check obsProducer->close();

    // The connector commits what it hands over, and skips what it cannot bind
    Consumer consumer = check new (DEFAULT_URL, {
        topics: [OBS_PAYLOAD_TOPIC],
        groupId: OBS_PAYLOAD_GROUP,
        clientId: "obs-consumer-02",
        offsetReset: OFFSET_RESET_EARLIEST
    });
    int[] payloads = [];
    foreach int i in 0 ..< 20 {
        int[] polled = check consumer->pollPayload(1);
        payloads.push(...polled);
        if payloads.length() >= 3 {
            break;
        }
    }
    test:assertEquals(payloads, [1, 2, 4]);
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_PAYLOAD_GROUP, "received", "success"), 4);
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_PAYLOAD_GROUP, "received", "skipped", "validation_failed"), 1);
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_PAYLOAD_GROUP, "settled", "accepted"), 3);
    test:assertTrue(obsHasMetric("event_internal_operation_duration_seconds", {
        "type": "client",
        "destination.template": OBS_PAYLOAD_TOPIC,
        "operation.type": "commit",
        "error.type": "none"
    }), "the connector's commit is not timed");
    check consumer->close();

    // Without the seek past a failure, the records from the failed one go back to Kafka. The partition is assigned,
    // not subscribed to, so no rebalance takes it away on the close.
    consumer = check new (DEFAULT_URL, {
        groupId: OBS_NO_SEEK_GROUP,
        clientId: "obs-consumer-03",
        offsetReset: OFFSET_RESET_EARLIEST,
        autoCommit: false,
        autoSeekOnValidationFailure: false
    });
    check consumer->assign([{topic: OBS_PAYLOAD_TOPIC, partition: 0}]);
    payloads = [];
    foreach int i in 0 ..< 20 {
        int[] polled = check consumer->pollPayload(1);
        payloads.push(...polled);
        if payloads.length() >= 2 {
            break;
        }
    }
    test:assertEquals(payloads, [1, 2]);
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_NO_SEEK_GROUP, "settled", "released", "validation_failed"), 2);
    test:assertEquals(obsInProgress(OBS_PAYLOAD_TOPIC, OBS_NO_SEEK_GROUP, "inflight"), 2.0);

    // The failed record is now the first one, so the poll fails
    int[]|Error failed = consumer->pollPayload(5);
    test:assertTrue(failed is Error, "a record that cannot be bound was returned");
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_NO_SEEK_GROUP, "settled", "released", "validation_failed"), 4);

    // Closing releases the records that were never committed
    check consumer->close();
    test:assertEquals(obsEvents(OBS_PAYLOAD_TOPIC, OBS_NO_SEEK_GROUP, "settled", "released"), 2);
    test:assertFalse(obsInProgressSeries(OBS_PAYLOAD_TOPIC, OBS_NO_SEEK_GROUP, "inflight"));
}

int obsListenerRecords = 0;
int obsListenerPayloads = 0;
int obsListenerCommits = 0;

Service obsListenerService = service object {
    remote function onConsumerRecord(Caller caller, BytesConsumerRecord[] records, @Payload string[] payloads)
            returns error? {
        obsListenerRecords += records.length();
        obsListenerPayloads += payloads.length();
        check caller->'commit();
        obsListenerCommits += 1;
    }
};

// A listener that commits from its handler: the poll, the buffer, the binding and the commit
@test:Config {groups: [OBS_GROUP]}
function testObservedListener() returns error? {
    kafkaTopics.push(OBS_LISTENER_TOPIC);
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-03"});
    foreach int i in 0 ..< 3 {
        check obsProducer->send({topic: OBS_LISTENER_TOPIC, value: string `batch-${i}`.toBytes(), partition: 0,
            headers: {"traceparent": obsTraceparent(i)}});
    }

    float linksBefore = obsLinksActive("listener");
    Listener obsListener = check new (DEFAULT_URL, {
        topics: [OBS_LISTENER_TOPIC],
        groupId: OBS_LISTENER_GROUP,
        clientId: "obs-listener-01",
        offsetReset: OFFSET_RESET_EARLIEST,
        autoCommit: false,
        pollingInterval: 0.5
    });
    check obsListener.attach(obsListenerService);
    check obsListener.'start();
    test:assertTrue(obsWaitUntil(() => obsListenerRecords == 3 && obsListenerCommits > 0),
            "the first records were not handled");

    // A record on its own is dispatched alone, so its handler span carries its own tags
    check obsProducer->send({topic: OBS_LISTENER_TOPIC, key: "single".toBytes(), value: "single".toBytes(),
        headers: {"traceparent": obsTraceparent(9)},
        partition: 0});
    check obsProducer->close();
    test:assertTrue(obsWaitUntil(() => obsListenerRecords == 4 && obsEvents(OBS_LISTENER_TOPIC, OBS_LISTENER_GROUP,
            "settled", "accepted", handlerName = OBS_HANDLER, 'type = "listener") == 4),
            "the last record was not handled");
    test:assertEquals(obsListenerPayloads, 4, "the payloads were not bound once per record");

    test:assertEquals(obsEvents(OBS_LISTENER_TOPIC, OBS_LISTENER_GROUP, "received", "success", 'type = "listener"), 4);
    test:assertEquals(obsInProgress(OBS_LISTENER_TOPIC, OBS_LISTENER_GROUP, "buffered"), 0.0);
    test:assertEquals(obsInProgress(OBS_LISTENER_TOPIC, OBS_LISTENER_GROUP, "inflight"), 0.0);
    test:assertTrue(obsHasMetric("event_databinding_duration_seconds", {
        "type": "listener",
        "destination.template": OBS_LISTENER_TOPIC,
        "handler.name": OBS_HANDLER,
        "error.type": "none"
    }), "the binding is not timed");
    test:assertTrue(obsHasMetric("event_internal_operation_duration_seconds", {
        "type": "listener",
        "destination.template": OBS_LISTENER_TOPIC,
        "operation.type": "poll",
        "error.type": "none"
    }), "the listener's poll is not timed");
    test:assertEquals(obsLinksActive("listener"), linksBefore + 1.0, "the listener's link is not up");

    check obsListener.gracefulStop();
}

@test:Config {groups: [OBS_GROUP, OBS_SPAN_GROUP], dependsOn: [testObservedListener]}
function testObservedListenerSpans() returns error? {
    mockextension:Span[] handlerSpans = obsSpans().filter(span => span.tags["consumer.group"] == OBS_LISTENER_GROUP
        && span.tags["handler.name"] == OBS_HANDLER);
    test:assertTrue(handlerSpans.length() >= 2, "no handler spans");
    int handled = 0;
    foreach mockextension:Span span in handlerSpans {
        test:assertEquals(span.tags["module"], "kafka");
        test:assertEquals(span.tags["type"], "listener");
        test:assertEquals(span.tags["destination.name"], OBS_LISTENER_TOPIC);
        handled += check int:fromString(span.tags["event.batch_size"] ?: "0");
    }
    test:assertEquals(handled, 4);

    // The handler span of a single record carries the record's own tags
    mockextension:Span[] single = handlerSpans.filter(span => span.tags["event.key"] == "single");
    test:assertEquals(single.length(), 1);
    test:assertEquals(single[0].tags["event.size"], "6");
    test:assertTrue(single[0].tags.hasKey("event.position"));
    test:assertTrue(single[0].tags.hasKey("event.created"));
    // Several records are not tagged one by one
    foreach mockextension:Span span in handlerSpans.filter(span => span.tags["event.batch_size"] != "1") {
        test:assertFalse(span.tags.hasKey("event.position"));
    }

    // The commits made from the handler are settled spans
    mockextension:Span[] commits = obsSpansOf("ballerinax/kafka/Caller:commit",
            {"consumer.group": OBS_LISTENER_GROUP, "event.stage": "settled"});
    test:assertTrue(commits.length() >= 2, "no commit spans");
}

string[] obsBindingErrors = [];

Service obsBindingService = service object {
    remote function onConsumerRecord(int[] payloads) returns error? {
        test:assertFail("records that cannot be bound were handled: " + payloads.toString());
    }

    remote function onError(Error e) {
        obsBindingErrors.push(e.message());
    }
};

// A listener whose handler cannot take the payloads: the binding fails with its error type
@test:Config {groups: [OBS_GROUP]}
function testObservedListenerBindingFailure() returns error? {
    kafkaTopics.push(OBS_BINDING_TOPIC);
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-04"});
    check obsProducer->send({topic: OBS_BINDING_TOPIC, value: "not a number".toBytes(), partition: 0});
    check obsProducer->close();

    Listener obsListener = check new (DEFAULT_URL, {
        topics: [OBS_BINDING_TOPIC],
        groupId: OBS_BINDING_GROUP,
        clientId: "obs-listener-02",
        offsetReset: OFFSET_RESET_EARLIEST,
        autoSeekOnValidationFailure: false,
        pollingInterval: 0.5
    });
    check obsListener.attach(obsBindingService);
    check obsListener.'start();
    test:assertTrue(obsWaitUntil(() => obsBindingErrors.length() > 0), "the binding failure did not reach onError");
    check obsListener.gracefulStop();

    test:assertTrue(obsHasMetric("event_databinding_duration_seconds", {
        "type": "listener",
        "destination.template": OBS_BINDING_TOPIC,
        "handler.name": OBS_HANDLER,
        "error.type": "PayloadBindingError"
    }), "the failed binding is not timed with its error type");
    test:assertEquals(obsInProgress(OBS_BINDING_TOPIC, OBS_BINDING_GROUP, "buffered"), 0.0);
}

string[] obsInvalidTopicErrors = [];
int obsInvalidTopicRecords = 0;

// The topic name is invalid, so a poll never returns records and the handler is never called
Service obsInvalidTopicService = service object {
    remote function onConsumerRecord(BytesConsumerRecord[] records) {
        obsInvalidTopicRecords += records.length();
    }

    remote function onError(Error e) {
        obsInvalidTopicErrors.push(e.message());
    }
};

// A listener whose poll fails: the failed poll is timed with its error type
@test:Config {groups: [OBS_GROUP]}
function testObservedListenerPollFailure() returns error? {
    Listener obsListener = check new (DEFAULT_URL, {
        topics: [OBS_INVALID_TOPIC],
        groupId: "obs-invalid-topic-group",
        clientId: "obs-listener-03",
        pollingInterval: 0.5
    });
    check obsListener.attach(obsInvalidTopicService);
    check obsListener.'start();
    test:assertTrue(obsWaitUntil(() => obsHasMetric("event_internal_operation_duration_seconds", {
        "type": "listener",
        "operation.type": "poll",
        "error.type": "InvalidTopicException"
    })), "the failed poll is not timed with its error type");
    check obsListener.gracefulStop();
    test:assertEquals(obsInvalidTopicRecords, 0, "records were delivered from an invalid topic");
}

// Polls once and returns whether the poll worked
function obsPollOnce(Consumer consumer, decimal timeout) returns boolean {
    BytesConsumerRecord[]|Error records = consumer->poll(timeout);
    return records is BytesConsumerRecord[];
}

// A rebalance takes the partition from a consumer, so its records in flight go back to Kafka
@test:Config {groups: [OBS_GROUP]}
function testObservedRebalance() returns error? {
    kafkaTopics.push(OBS_REBALANCE_TOPIC);
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-05"});
    check obsProducer->send({topic: OBS_REBALANCE_TOPIC, value: "r0".toBytes(), partition: 0});
    check obsProducer->send({topic: OBS_REBALANCE_TOPIC, value: "r1".toBytes(), partition: 0});
    check obsProducer->close();

    ConsumerConfiguration config = {
        topics: [OBS_REBALANCE_TOPIC],
        groupId: OBS_REBALANCE_GROUP,
        offsetReset: OFFSET_RESET_EARLIEST,
        autoCommit: false
    };
    Consumer first = check new (DEFAULT_URL, config);
    BytesConsumerRecord[] records = check obsPollRecords(first, 2);
    test:assertEquals(records.length(), 2);
    test:assertEquals(obsInProgress(OBS_REBALANCE_TOPIC, OBS_REBALANCE_GROUP, "inflight"), 2.0);

    // The second consumer joins the group while the first one keeps polling
    Consumer second = check new (DEFAULT_URL, config);
    future<boolean> joined = start obsPollOnce(second, 20);
    test:assertTrue(obsWaitUntil(function() returns boolean {
        _ = obsPollOnce(first, 0.5);
        return obsEvents(OBS_REBALANCE_TOPIC, OBS_REBALANCE_GROUP, "settled", "released", "lock_lost") == 2;
    }, 60), "the revoked records were not released");
    boolean|error joinedPoll = wait joined;
    test:assertTrue(joinedPoll is boolean);
    check first->close();
    check second->close();
}

// A producer's transaction: the commit or rollback is a span of its sends
@test:Config {groups: [OBS_GROUP, OBS_SPAN_GROUP]}
function testObservedTransactions() returns error? {
    kafkaTopics.push(OBS_TRANSACTION_TOPIC);
    Producer obsProducer = check new (DEFAULT_URL, {
        clientId: "obs-producer-06",
        acks: "all",
        enableIdempotence: true,
        transactionalId: "obs-transactional-id"
    });
    transaction {
        check obsProducer->send({topic: OBS_TRANSACTION_TOPIC, value: "t0".toBytes(), partition: 0});
        check obsProducer->send({topic: OBS_TRANSACTION_TOPIC, value: "t1".toBytes(), partition: 0});
        check commit;
    }
    do {
        transaction {
            check obsProducer->send({topic: OBS_TRANSACTION_TOPIC, value: "t2".toBytes(), partition: 0});
            check failTransaction();
            check commit;
        }
    } on fail error e {
        test:assertEquals(e.message(), "Fail!");
    }
    check obsProducer->close();

    mockextension:Span[] commits = obsSpansOf("ballerinax/kafka/Transaction:commit",
            {"destination.name": OBS_TRANSACTION_TOPIC});
    test:assertEquals(commits.length(), 1);
    test:assertEquals(commits[0].tags["event.stage"], "published");
    test:assertEquals(commits[0].tags["event.outcome"], "committed");
    test:assertEquals(commits[0].tags["event.batch_size"], "2");
    test:assertEquals(commits[0].tags["type"], "client");
    mockextension:Span[] rollbacks = obsSpansOf("ballerinax/kafka/Transaction:rollback",
            {"destination.name": OBS_TRANSACTION_TOPIC});
    test:assertEquals(rollbacks.length(), 1);
    test:assertEquals(rollbacks[0].tags["event.outcome"], "rolled_back");
    test:assertEquals(rollbacks[0].tags["event.batch_size"], "1");
    test:assertEquals(obsEvents(OBS_TRANSACTION_TOPIC, "none", "published", "success"), 3);
}

// A send that fails is a published event with the failure outcome
@test:Config {groups: [OBS_GROUP]}
function testObservedSendFailure() returns error? {
    Producer obsProducer = check new (DEFAULT_URL, {clientId: "obs-producer-07"});
    check obsProducer->close();
    Error? sent = obsProducer->send({topic: OBS_FAILURE_TOPIC, value: "lost".toBytes()});
    test:assertTrue(sent is Error);
    RecordMetadata|Error sentWithMetadata = obsProducer->sendWithMetadata({topic: OBS_FAILURE_TOPIC,
        value: "lost".toBytes()});
    test:assertTrue(sentWithMetadata is Error);
    // No partition was chosen for the record
    test:assertEquals(obsMetricValue("event_total", {
        "type": "client",
        "destination.template": OBS_FAILURE_TOPIC,
        "consumer.group": "none",
        "destination.partition": "none",
        "event.stage": "published",
        "event.outcome": "failure"
    }), 2.0);
    test:assertFalse(obsHasMetric("event_bytes_transferred_total", {"destination.template": OBS_FAILURE_TOPIC}));
}

@test:Config {
    groups: [OBS_GROUP],
    dependsOn: [testObservedClientConsumer, testObservedPayloadBinding, testObservedListener,
        testObservedListenerBindingFailure, testObservedRebalance, testObservedSendFailure]
}
function testEventMetricsCarryOnlyDesignTags() {
    int checked = 0;
    foreach observe:Metric metric in observe:getAllMetrics() {
        if !metric.name.startsWith("event_") {
            continue;
        }
        string[]? allowed = OBS_ALLOWED_TAG_KEYS[metric.name];
        if allowed is () {
            test:assertFail("unexpected metric " + metric.name);
        }
        test:assertEquals(metric.tags.keys().sort(), allowed.clone().sort(), "tags of " + metric.name);
        foreach string key in OBS_EVENT_SCOPED_TAGS {
            test:assertFalse(metric.tags.hasKey(key), key + " on " + metric.name);
        }
        checked += 1;
    }
    test:assertTrue(checked > 0);
}
