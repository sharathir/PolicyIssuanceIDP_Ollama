import pika
import json
import requests
import time

def handle_commit_request(ch, method, properties, body):
    policy_data = json.loads(body)
    transaction_id = policy_data['transactionId']
    
    # 1. Make an API call to the PAS server to commit the policy
    api_url = "http://localhost:8080/api/policies/commit"
    payload = {
        "policyId": transaction_id,
        "premium": policy_data['premium'],
        "status": "Active",
        "timestamp": json.dumps(int(time.time())),
    }
    
    print(f"[Commitment Agent] Sending policy {transaction_id} to PAS.")
    try:
        response = requests.post(api_url, json=payload)
        response_data = response.json()

        if response.status_code == 201:
            print(f"[Commitment Agent] Policy {response_data['policyId']} committed to PAS successfully.")
        else:
            print(f"[Commitment Agent] Failed to commit policy {transaction_id}. Status: {response.status_code}")
    except requests.exceptions.ConnectionError:
        print("[Commitment Agent] Error: Could not connect to PAS server. Is it running?")
    except Exception as e:
        print(f"[Commitment Agent] An error occurred: {e}")
    
    ch.basic_ack(delivery_tag=method.delivery_tag)

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='commit_to_pas')

print("[Commitment Agent] Waiting for approved policies. To exit press CTRL+C")
channel.basic_consume(queue='commit_to_pas', on_message_callback=handle_commit_request, auto_ack=False)
channel.start_consuming()