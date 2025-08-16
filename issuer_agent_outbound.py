import pika
import json

def handle_underwriting_decision(ch, method, properties, body):
    decision = json.loads(body)
    transaction_id = decision['transactionId']
    
    if decision['status'] == 'Approved':
        print(f"[Issuer Agent OUT] Underwriting approved for {transaction_id}. Premium: ${decision['premium']}")
        
        ch.basic_publish(exchange='', routing_key='commit_to_pas', body=json.dumps(decision))
        print(f"[Issuer Agent OUT] Forwarded to commitment agent.")
    else:
        print(f"[Issuer Agent OUT] Underwriting rejected for {transaction_id}. Reason: {decision['reason']}")

    ch.basic_ack(delivery_tag=method.delivery_tag)

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='underwriting_decisions')
channel.queue_declare(queue='commit_to_pas')

print("[Issuer Agent OUT] Waiting for underwriting decisions. To exit press CTRL+C")
channel.basic_consume(queue='underwriting_decisions', on_message_callback=handle_underwriting_decision, auto_ack=False)
channel.start_consuming()