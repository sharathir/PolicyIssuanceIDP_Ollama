import pika
import json
import uuid

def handle_new_application(ch, method, properties, body):
    payload = json.loads(body)
    print(f"[Issuer Agent IN] Received new application: {payload['applicationId']}")
    
    payload['transactionId'] = str(uuid.uuid4())
    
    ch.basic_publish(exchange='', routing_key='underwriting_requests', body=json.dumps(payload))
    print(f"[Issuer Agent IN] Forwarded for underwriting: {payload['transactionId']}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='application_submitted')
channel.queue_declare(queue='underwriting_requests')

print("[Issuer Agent IN] Waiting for new applications. To exit press CTRL+C")
channel.basic_consume(queue='application_submitted', on_message_callback=handle_new_application, auto_ack=False)
channel.start_consuming()