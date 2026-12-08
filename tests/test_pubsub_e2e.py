import base64
import json
import ssl
import time
import unittest
import urllib.error
import urllib.request

MQ_REST_BASE = "https://localhost:9443/ibmmq/rest/v2/messaging/qmgr/QM1/queue"
MQ_USER = "app"
MQ_PASS = "passw0rd"

INGRESS_Q = "AUDIT.TRANSFERS.Q"
ANALYTICS_Q = "ANALYTICS.LEDGER.Q"
COMPLIANCE_Q = "COMPLIANCE.HIGHVALUE.Q"
FRAUD_Q = "ALERTS.FRAUD.Q"
DLQ = "AUDIT.TRANSFERS.DLQ"

ALL_QUEUES = [INGRESS_Q, ANALYTICS_Q, COMPLIANCE_Q, FRAUD_Q, DLQ]

# Self-signed dev cert on local IBM MQ container
SSL_CTX = ssl._create_unverified_context()
AUTH_HEADER = "Basic " + base64.b64encode(f"{MQ_USER}:{MQ_PASS}".encode()).decode()


def mq_put(queue_name: str, payload: str) -> None:
    url = f"{MQ_REST_BASE}/{queue_name}/message"
    req = urllib.request.Request(
        url,
        data=payload.encode("utf-8"),
        method="POST",
        headers={
            "Authorization": AUTH_HEADER,
            "ibm-mq-rest-csrf-token": "e2e-test",
            "Content-Type": "text/plain;charset=utf-8",
        },
    )
    with urllib.request.urlopen(req, context=SSL_CTX, timeout=10) as resp:
        if resp.status not in (200, 201):
            raise RuntimeError(f"MQ PUT failed on {queue_name}: HTTP {resp.status}")


def mq_get(queue_name: str) -> str | None:
    url = f"{MQ_REST_BASE}/{queue_name}/message"
    req = urllib.request.Request(
        url,
        method="DELETE",
        headers={
            "Authorization": AUTH_HEADER,
            "ibm-mq-rest-csrf-token": "e2e-test",
        },
    )
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=10) as resp:
            if resp.status == 204:
                return None
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        if exc.code == 204:
            return None
        raise


def mq_drain(queue_name: str) -> list[str]:
    messages = []
    while True:
        msg = mq_get(queue_name)
        if msg is None:
            break
        messages.append(msg)
    return messages


def wait_for_message(queue_name: str, timeout: float = 5.0) -> str | None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        msg = mq_get(queue_name)
        if msg is not None:
            return msg
        time.sleep(0.25)
    return None


class TestPubSubEventRouterE2E(unittest.TestCase):
    def setUp(self):
        for q in ALL_QUEUES:
            mq_drain(q)

    def test_01_standard_clean_event(self):
        event = {
            "transactionId": "TXN-E2E-001",
            "sourceIban": "PK36****0011",
            "destinationIban": "PK88****4422",
            "amount": 250.00,
            "currency": "USD",
            "referenceNote": "Monthly SaaS invoice",
        }
        mq_put(INGRESS_Q, json.dumps(event))

        analytics_raw = wait_for_message(ANALYTICS_Q)
        self.assertIsNotNone(analytics_raw, "Expected event in ANALYTICS.LEDGER.Q")
        data = json.loads(analytics_raw)

        self.assertEqual(data["transactionId"], "TXN-E2E-001")
        self.assertEqual(data["routing"]["routedTopic"], "payments/events/standard/clean")
        self.assertEqual(data["routing"]["tier"], "standard")
        self.assertEqual(data["routing"]["riskLevel"], "clean")
        self.assertEqual(data["routing"]["routerService"], "PUBSUB_ROUTER_IS")

        time.sleep(0.5)
        self.assertIsNone(mq_get(COMPLIANCE_Q), "Standard event must not hit COMPLIANCE.HIGHVALUE.Q")
        self.assertIsNone(mq_get(FRAUD_Q), "Clean event must not hit ALERTS.FRAUD.Q")
        self.assertIsNone(mq_get(DLQ), "Valid event must not hit DLQ")

    def test_02_highvalue_clean_event(self):
        event = {
            "transactionId": "TXN-E2E-002",
            "sourceIban": "PK36****0011",
            "destinationIban": "PK88****4422",
            "amount": 25000.00,
            "currency": "USD",
            "referenceNote": "Supplier settlement Q4",
        }
        mq_put(INGRESS_Q, json.dumps(event))

        analytics_raw = wait_for_message(ANALYTICS_Q)
        compliance_raw = wait_for_message(COMPLIANCE_Q)
        self.assertIsNotNone(analytics_raw, "Expected event in ANALYTICS.LEDGER.Q")
        self.assertIsNotNone(compliance_raw, "Expected event in COMPLIANCE.HIGHVALUE.Q")

        for raw in (analytics_raw, compliance_raw):
            data = json.loads(raw)
            self.assertEqual(data["transactionId"], "TXN-E2E-002")
            self.assertEqual(data["routing"]["routedTopic"], "payments/events/highvalue/clean")
            self.assertEqual(data["routing"]["tier"], "highvalue")
            self.assertEqual(data["routing"]["riskLevel"], "clean")

        time.sleep(0.5)
        self.assertIsNone(mq_get(FRAUD_Q), "Clean high-value event must not hit ALERTS.FRAUD.Q")
        self.assertIsNone(mq_get(DLQ))

    def test_03_highvalue_flagged_event(self):
        event = {
            "transactionId": "TXN-E2E-003",
            "sourceIban": "PK36****0011",
            "destinationIban": "PK88****4422",
            "amount": 75000.00,
            "currency": "USD",
            "referenceNote": "Wire transfer",
        }
        mq_put(INGRESS_Q, json.dumps(event))

        analytics_raw = wait_for_message(ANALYTICS_Q)
        compliance_raw = wait_for_message(COMPLIANCE_Q)
        fraud_raw = wait_for_message(FRAUD_Q)

        self.assertIsNotNone(analytics_raw, "Expected event in ANALYTICS.LEDGER.Q")
        self.assertIsNotNone(compliance_raw, "Expected event in COMPLIANCE.HIGHVALUE.Q")
        self.assertIsNotNone(fraud_raw, "Expected event in ALERTS.FRAUD.Q")

        for raw in (analytics_raw, compliance_raw, fraud_raw):
            data = json.loads(raw)
            self.assertEqual(data["transactionId"], "TXN-E2E-003")
            self.assertEqual(data["routing"]["routedTopic"], "payments/events/highvalue/flagged")
            self.assertEqual(data["routing"]["tier"], "highvalue")
            self.assertEqual(data["routing"]["riskLevel"], "flagged")

        time.sleep(0.5)
        self.assertIsNone(mq_get(DLQ))

    def test_04_standard_flagged_wildcard(self):
        event = {
            "transactionId": "TXN-E2E-004",
            "sourceIban": "PK36****0011",
            "destinationIban": "PK88****4422",
            "amount": 500.00,
            "currency": "USD",
            "referenceNote": "SUSPICIOUS split transfer",
        }
        mq_put(INGRESS_Q, json.dumps(event))

        analytics_raw = wait_for_message(ANALYTICS_Q)
        fraud_raw = wait_for_message(FRAUD_Q)

        self.assertIsNotNone(analytics_raw, "Expected event in ANALYTICS.LEDGER.Q")
        self.assertIsNotNone(fraud_raw, "Expected event in ALERTS.FRAUD.Q via +/flagged wildcard")

        data = json.loads(fraud_raw)
        self.assertEqual(data["routing"]["routedTopic"], "payments/events/standard/flagged")
        self.assertEqual(data["routing"]["tier"], "standard")
        self.assertEqual(data["routing"]["riskLevel"], "flagged")

        time.sleep(0.5)
        self.assertIsNone(mq_get(COMPLIANCE_Q), "Standard flagged event must not hit COMPLIANCE.HIGHVALUE.Q")
        self.assertIsNone(mq_get(DLQ))

    def test_05_poison_message_to_dlq(self):
        poison_payload = "{corrupted-json-payload-no-closing-brace"
        mq_put(INGRESS_Q, poison_payload)

        dlq_raw = wait_for_message(DLQ, timeout=8.0)
        self.assertIsNotNone(dlq_raw, "Poison message should route to AUDIT.TRANSFERS.DLQ after BOTHRESH(3)")
        self.assertEqual(dlq_raw, poison_payload)

        self.assertIsNone(mq_get(ANALYTICS_Q), "Poison message must not leak to ANALYTICS.LEDGER.Q")
        self.assertIsNone(mq_get(COMPLIANCE_Q), "Poison message must not leak to COMPLIANCE.HIGHVALUE.Q")
        self.assertIsNone(mq_get(FRAUD_Q), "Poison message must not leak to ALERTS.FRAUD.Q")


if __name__ == "__main__":
    unittest.main(verbosity=2)