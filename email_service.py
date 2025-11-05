# email_service.py (Python Consumer)
# Install dependencies: pip install pika python-dotenv

import pika
import json
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import os
from datetime import datetime

# Email Configuration (using Gmail as example)
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SENDER_EMAIL = ""  # Your email
SENDER_PASSWORD = "" # This should be an App Password, not your account password!

def send_order_confirmation_email(order_data):
    """Send order confirmation email to customer"""
    try:
        receiver_email = order_data['email']
        
        # Create message
        message = MIMEMultipart("alternative")
        message["Subject"] = f"Order Confirmation - Order #{order_data['orderId'][:8]}"
        message["From"] = SENDER_EMAIL
        message["To"] = receiver_email

        # Email body
        items_list = "\n".join([f"  - {item}" for item in order_data['items']])
        
        text = f"""
Hello {order_data['customerName']},

Your order has been placed successfully! 🎉

Order Details:
--------------
Order ID: {order_data['orderId']}
Items:
{items_list}

Total Amount: ${order_data['totalAmount']}
Order Time: {order_data['createdAt']}

Thank you for ordering with us! We'll start preparing your food right away.

Best regards,
Restaurant Team
        """

        html = f"""
        <html>
          <body style="font-family: Arial, sans-serif; line-height: 1.6; color: #333;">
            <div style="max-width: 600px; margin: 0 auto; padding: 20px; border: 1px solid #ddd; border-radius: 10px;">
              <h2 style="color: #4CAF50;">Order Confirmation ✅</h2>
              <p>Hello <strong>{order_data['customerName']}</strong>,</p>
              <p>Your order has been placed successfully! 🎉</p>
              
              <div style="background-color: #f9f9f9; padding: 15px; border-radius: 5px; margin: 20px 0;">
                <h3 style="margin-top: 0; color: #555;">Order Details</h3>
                <p><strong>Order ID:</strong> {order_data['orderId'][:8]}</p>
                <p><strong>Items:</strong></p>
                <ul>
                  {''.join([f"<li>{item}</li>" for item in order_data['items']])}
                </ul>
                <p><strong>Total Amount:</strong> <span style="color: #4CAF50; font-size: 18px;">${order_data['totalAmount']}</span></p>
                <p><strong>Order Time:</strong> {order_data['createdAt']}</p>
              </div>
              
              <p>Thank you for ordering with us! We'll start preparing your food right away.</p>
              <p style="color: #888; font-size: 12px; margin-top: 30px;">Best regards,<br>Restaurant Team</p>
            </div>
          </body>
        </html>
        """

        # Attach both plain text and HTML versions
        part1 = MIMEText(text, "plain")
        part2 = MIMEText(html, "html")
        message.attach(part1)
        message.attach(part2)

        # Send email
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.starttls()
            server.login(SENDER_EMAIL, SENDER_PASSWORD)
            server.sendmail(SENDER_EMAIL, receiver_email, message.as_string())
        
        print(f"✅ Email sent successfully to {receiver_email}")
        return True
        
    except Exception as e:
        print(f"❌ Failed to send email: {str(e)}")
        return False


def callback(ch, method, properties, body):
    """Callback function to process messages from RabbitMQ"""
    try:
        # Parse the message
        order_data = json.loads(body)
        print(f"\n📨 Received order: {order_data['orderId']}")
        print(f"   Customer: {order_data['customerName']}")
        print(f"   Email: {order_data['email']}")
        print(f"   Items: {', '.join(order_data['items'])}")
        print(f"   Total: ${order_data['totalAmount']}")
        
        # Send confirmation email
        if send_order_confirmation_email(order_data):
            # Acknowledge the message (remove from queue)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            print(f"✅ Order {order_data['orderId'][:8]} processed successfully\n")
        else:
            # Reject and requeue if email sending failed
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
            print(f"⚠️ Order {order_data['orderId'][:8]} will be retried\n")
            
    except Exception as e:
        print(f"❌ Error processing message: {str(e)}")
        # Reject and requeue on error
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


def main():
    """Main function to start consuming messages"""
    try:
        # Connect to RabbitMQ
        connection = pika.BlockingConnection(
            pika.ConnectionParameters('localhost')
        )
        channel = connection.channel()
        
        # Declare the queue (must match the producer)
        queue_name = 'order_queue'
        channel.queue_declare(queue=queue_name, durable=True)
        
        # Set prefetch count to process one message at a time
        channel.basic_qos(prefetch_count=1)
        
        # Start consuming
        channel.basic_consume(
            queue=queue_name,
            on_message_callback=callback,
            auto_ack=False  # Manual acknowledgment
        )
        
        print('🐰 Email Service started. Waiting for orders...')
        print('📧 Press CTRL+C to exit\n')
        
        channel.start_consuming()
        
    except KeyboardInterrupt:
        print('\n👋 Shutting down gracefully...')
        connection.close()
    except Exception as e:
        print(f'❌ Error: {str(e)}')


if __name__ == '__main__':
    main()