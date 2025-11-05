// order-service.js (Node.js Producer)
// Install dependencies: npm install express mongoose amqplib

const express = require('express');
const mongoose = require('mongoose');
const amqp = require('amqplib');

const app = express();
app.use(express.json());

// MongoDB Connection
mongoose.connect('mongodb://localhost:27017/restaurant', {
  useNewUrlParser: true,
  useUnifiedTopology: true
});

// Order Schema
const orderSchema = new mongoose.Schema({
  customerName: String,
  email: String,
  items: [String],
  totalAmount: Number,
  status: { type: String, default: 'pending' },
  createdAt: { type: Date, default: Date.now }
});

const Order = mongoose.model('Order', orderSchema);

// RabbitMQ Connection
let channel, connection;

async function connectRabbitMQ() {
  try {
    connection = await amqp.connect('amqp://localhost');
    channel = await connection.createChannel();
    
    const queue = 'order_queue';
    await channel.assertQueue(queue, { durable: true });
    
    console.log('✅ Connected to RabbitMQ');
  } catch (error) {
    console.error('❌ RabbitMQ connection error:', error);
    setTimeout(connectRabbitMQ, 5000);
  }
}

connectRabbitMQ();

// POST endpoint to place order
app.post('/api/orders', async (req, res) => {
  try {
    const { customerName, email, items, totalAmount } = req.body;

    // 1. Save to MongoDB
    const order = new Order({
      customerName,
      email,
      items,
      totalAmount
    });
    
    await order.save();
    console.log(`📦 Order saved to MongoDB: ${order._id}`);

    // 2. Publish to RabbitMQ
    const message = {
      orderId: order._id.toString(),
      customerName: order.customerName,
      email: order.email,
      items: order.items,
      totalAmount: order.totalAmount,
      createdAt: order.createdAt
    };

    channel.sendToQueue(
      'order_queue',
      Buffer.from(JSON.stringify(message)),
      { persistent: true }
    );
    
    console.log(`🐰 Order published to RabbitMQ: ${order._id}`);

    res.status(201).json({
      success: true,
      message: 'Order placed successfully',
      orderId: order._id
    });

  } catch (error) {
    console.error('Error placing order:', error);
    res.status(500).json({
      success: false,
      message: 'Failed to place order'
    });
  }
});

// GET endpoint to fetch all orders
app.get('/api/orders', async (req, res) => {
  try {
    const orders = await Order.find().sort({ createdAt: -1 });
    res.json(orders);
  } catch (error) {
    res.status(500).json({ error: 'Failed to fetch orders' });
  }
});

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`🚀 Order Service running on port ${PORT}`);
});

// Graceful shutdown
process.on('SIGINT', async () => {
  await connection.close();
  await mongoose.connection.close();
  process.exit(0);
});