import pika
import json
import random
import time

def validate_schema(data):
    # Simple validation logic for demonstration
    if 'vehicleInfo' not in data or 'customerInfo' not in data:
        return False, "Missing required fields"
    return True, "Schema valid"

def get_premium():
    return round(random.uniform(100.0, 500.0), 2)

def make_underwriting_decision(data):
    # A simple business rule for demonstration purposes
    if data['customerInfo']['dob'].startswith('19'):
        return {"status": "Approved", "premium": get_premium()}
    return {"status": "Rejected", "reason": "Applicant too young based on DOB"}

def handle_request(ch, method, properties, body):
    payload = json.loads(body)
    transaction_id = payload['transactionId']
    print(f"[Underwriting Agent] Received transaction: {transaction_id}")

    # Simulate some processing time
    time.sleep(1)

    # 1. Validate incoming data
    is_valid, reason = validate_schema(payload['applicationData'])
    if not is_valid:
        print(f"[Underwriting Agent] Schema validation failed for {transaction_id}: {reason}")
        decision = {"transactionId": transaction_id, "status": "Rejected", "reason": reason}
    else:
        print(f"[Underwriting Agent] Schema validation passed for {transaction_id}.")
        
        # 2. Make an underwriting decision
        decision = make_underwriting_decision(payload['applicationData'])
        decision["transactionId"] = transaction_id
    
    # 3. Publish the decision back
    channel.basic_publish(exchange='', routing_key='underwriting_decisions', body=json.dumps(decision))
    print(f"[Underwriting Agent] Sent decision for {transaction_id}. Status: {decision['status']}")
    
    ch.basic_ack(delivery_tag=method.delivery_tag)


connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='underwriting_requests')
channel.queue_declare(queue='underwriting_decisions')

print("[Underwriting Agent] Waiting for messages. To exit press CTRL+C")
channel.basic_consume(queue='underwriting_requests', on_message_callback=handle_request, auto_ack=False)
channel.start_consuming()