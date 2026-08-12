import ballerina/http;
import ballerina/lang.runtime;
import ballerina/lang.value;
import ballerina/log;
import ballerina/time;
import ballerinax/rabbitmq;

configurable int inboundPort = 8080;

configurable string rabbitHost = "localhost";
configurable int rabbitPort = 5672;
configurable string rabbitUser = "guest";
configurable string rabbitPassword = "guest";

configurable string backendBaseUrl = "http://localhost:8090";
configurable string backendPath = "/process";
configurable decimal backendTimeout = 5;

configurable int rateLimitMaxRequests = 10;
configurable decimal rateLimitWindowSec = 3;

configurable int prefetchCount = 20;

const string MAIN_QUEUE = "tasks.main";
const string FAILED_QUEUE = "tasks.failed";

const string HEADER_ATTEMPT = "x-attempt";

type RetryStage record {|
    int attempts;
    int delaySec;
    string? queueName;
|};

final RetryStage[] retryStages = [
    {attempts: 2, delaySec: 0, queueName: ()},
    {attempts: 5, delaySec: 3, queueName: "tasks.retry.3s"},
    {attempts: 5, delaySec: 15, queueName: "tasks.retry.15s"},
    {attempts: 5, delaySec: 60, queueName: "tasks.retry.60s"},
    {attempts: 5, delaySec: 120, queueName: "tasks.retry.120s"},
    {attempts: 5, delaySec: 240, queueName: "tasks.retry.240s"}
];

function stageForAttempt(int attemptNumber) returns RetryStage? {
    int cumulative = 0;
    foreach var stage in retryStages {
        cumulative += stage.attempts;
        if attemptNumber <= cumulative {
            return stage;
        }
    }
    return ();
}

final rabbitmq:Client rmqClient = check new (rabbitHost, rabbitPort,
    username = rabbitUser, password = rabbitPassword
);

function setupTopology() returns error? {
    check rmqClient->queueDeclare(MAIN_QUEUE, {
        durable: true,
        arguments: {
            "x-single-active-consumer": true
        }
    });
    check rmqClient->queueDeclare(FAILED_QUEUE, {durable: true});

    foreach var stage in retryStages {
        string? qName = stage.queueName;
        if qName is string {
            check rmqClient->queueDeclare(qName, {
                durable: true,
                arguments: {
                    "x-message-ttl": stage.delaySec * 1000,
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": MAIN_QUEUE
                }
            });
        }
    }

    log:printInfo("RabbitMQ topology created",
            mainQueue = MAIN_QUEUE, failedQueue = FAILED_QUEUE,
            levels = retryStages.length());
}

function publishTo(string queueName, json payload, int attempt) returns error? {
    byte[] content = payload.toJsonString().toBytes();

    map<string> headers = {
        [HEADER_ATTEMPT]: attempt.toString()
    };

    rabbitmq:BasicProperties props = {
        contentType: "application/json",
        headers: headers
    };

    check rmqClient->publishMessage({
        content: content,
        routingKey: queueName,
        properties: props
    });
}

isolated class RateLimiter {
    private final int maxRequests;
    private final decimal windowSec;
    private int count = 0;
    private decimal windowStart;

    function init(int maxRequests, decimal windowSec) {
        self.maxRequests = maxRequests;
        self.windowSec = windowSec;
        self.windowStart = time:monotonicNow();
    }

    isolated function tryAcquire() returns boolean {
        lock {
            decimal now = time:monotonicNow();
            if now - self.windowStart >= self.windowSec {
                self.windowStart = now;
                self.count = 0;
            }
            if self.count < self.maxRequests {
                self.count += 1;
                return true;
            }
            return false;
        }
    }
}

final RateLimiter backendRateLimiter = new (rateLimitMaxRequests, rateLimitWindowSec);

function waitForRateLimitSlot() {
    while !backendRateLimiter.tryAcquire() {
        runtime:sleep(0.05);
    }
}

final http:Client backendClient = check new (backendBaseUrl, {
    timeout: backendTimeout
});

function processTask(json payload) returns error? {
    waitForRateLimitSlot();

    http:Response|http:ClientError resp = backendClient->post(backendPath, payload);

    if resp is http:ClientError {
        return error(string `Failed to reach backend: ${resp.message()}`);
    }

    if resp.statusCode < 200 || resp.statusCode >= 300 {
        json|error body = resp.getJsonPayload();
        string bodyStr = body is json ? body.toJsonString() : "<no body>";
        return error(string `Backend returned status ${resp.statusCode}: ${bodyStr}`);
    }

    log:printInfo("Task successfully sent to backend", statusCode = resp.statusCode);
    return;
}

service /queue on new http:Listener(inboundPort) {

    resource function post tasks(@http:Payload json payload) returns http:Accepted|http:InternalServerError {
        error? result = publishTo(MAIN_QUEUE, payload, 1);

        if result is error {
            log:printError("Failed to queue the task", 'error = result);
            return <http:InternalServerError>{
                body: {message: "Failed to enqueue task"}
            };
        }

        log:printInfo("Task accepted and enqueued", payload = payload);
        return <http:Accepted>{
            body: {message: "Task accepted for processing"}
        };
    }
}

listener rabbitmq:Listener mainListener = check new (rabbitHost, rabbitPort,
    {prefetchCount: prefetchCount},
    username = rabbitUser, password = rabbitPassword
);

@rabbitmq:ServiceConfig {
    queueName: MAIN_QUEUE,
    autoAck: false,
    config: {
        durable: true,
        arguments: {
            "x-single-active-consumer": true
        }
    }
}

service rabbitmq:Service on mainListener {

    remote function onMessage(rabbitmq:BytesMessage message, rabbitmq:Caller caller) returns error? {
        string contentStr = check string:fromBytes(message.content);
        json payload = check value:fromJsonString(contentStr);

        int attempt = 1;
        rabbitmq:BasicProperties? props = message.properties;
        if props is rabbitmq:BasicProperties {
            map<anydata>? headers = props.headers;
            if headers is map<anydata> {
                anydata? raw = headers[HEADER_ATTEMPT];
                if raw is string {
                    attempt = check int:fromString(raw);
                } else if raw is int {
                    attempt = raw;
                }
            }
        }

        error? result = processTask(payload);

        if result is () {
            check caller->basicAck();
            log:printInfo("Task processed successfully", attempt = attempt);
            return;
        }

        log:printWarn("Task processing attempt failed",
                attempt = attempt, cause = result.message());

        int nextAttempt = attempt + 1;
        RetryStage? stage = stageForAttempt(nextAttempt);

        error? publishResult = ();

        if stage is () {
            publishResult = publishTo(FAILED_QUEUE, payload, nextAttempt);
            if publishResult is error {
                log:printError("Failed to send to FAILED_QUEUE", 'error = publishResult);
            } else {
                log:printError("Task permanently failed, moved to FAILED_QUEUE", totalAttempts = attempt);
            }
        } else if stage.delaySec == 0 {
            publishResult = publishTo(MAIN_QUEUE, payload, nextAttempt);
            if publishResult is error {
                log:printError("Failed to republish to MAIN_QUEUE", 'error = publishResult);
            }
        } else {
            string qName = <string>stage.queueName;
            publishResult = publishTo(qName, payload, nextAttempt);
            if publishResult is error {
                log:printError(string `Failed to send to delay queue ${qName}`, 'error = publishResult);
            }
        }

        if publishResult is () {
            check caller->basicAck();
        } else {
            log:printError("Critical retry error, rejecting message");
            check caller->basicNack(requeue = false);
        }
    }
}

public function main() returns error? {
    check setupTopology();
    log:printInfo("Queue service is running and listening", queue = MAIN_QUEUE);
}
