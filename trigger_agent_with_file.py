import pika
import json
import uuid
import sys

try:
    connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
    channel = connection.channel()
    channel.queue_declare(queue='unstructured_documents')

    file_path = "sample_application.txt"

    message_payload = {
        "transactionId": str(uuid.uuid4()),
        "filePath": file_path
    }

    channel.basic_publish(exchange='', routing_key='unstructured_documents', body=json.dumps(message_payload))
    print(f"[Trigger Agent] Published file path '{file_path}' to the queue.")

    connection.process_data_events()
    connection.close()

except pika.exceptions.AMQPConnectionError as e:
    print("Error: Failed to connect to RabbitMQ server.")
    print(f"Details: {e}")
    sys.exit(1)