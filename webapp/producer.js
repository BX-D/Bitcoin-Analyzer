/**
 * Kafka Producer for Bitcoin Trade Data
 * Fetches real-time BTC/USDT trades from Binance WebSocket
 * and publishes to Kafka topic
 */

const WebSocket = require('ws');
const { Kafka } = require('kafkajs');
const fs = require('fs');
const path = require('path');

// Configuration
// Use Binance.US for US-based servers (Binance.com blocks US IPs with 451)
const BINANCE_WS_URL = 'wss://stream.binance.us:9443/ws/btcusd@trade';
const KAFKA_TOPIC = 'boxuanduan_btc_trades';
const KAFKA_BROKER = 'boot-public-byg.mpcs53014kafka.2siu49.c2.kafka.us-east-1.amazonaws.com:9196';

// Load Kafka credentials from properties file
function loadKafkaConfig() {
    const propsPath = process.env.KAFKA_PROPS_PATH || '/home/hadoop/kafka.client.properties';

    try {
        const content = fs.readFileSync(propsPath, 'utf8');
        const props = {};

        content.split('\n').forEach(line => {
            const trimmed = line.trim();
            if (trimmed && !trimmed.startsWith('#')) {
                const eqIndex = trimmed.indexOf('=');
                if (eqIndex > 0) {
                    const key = trimmed.substring(0, eqIndex).trim();
                    const value = trimmed.substring(eqIndex + 1).trim();
                    props[key] = value;
                }
            }
        });

        return props;
    } catch (err) {
        console.error('Error loading kafka.client.properties:', err.message);
        console.log('Please set KAFKA_PROPS_PATH environment variable or ensure file exists at:', propsPath);
        process.exit(1);
    }
}

// Parse SASL JAAS config to extract username and password
function parseSaslConfig(jaasConfig) {
    // Support both single and double quotes
    const usernameMatch = jaasConfig.match(/username=["']([^"']+)["']/);
    const passwordMatch = jaasConfig.match(/password=["']([^"']+)["']/);

    return {
        username: usernameMatch ? usernameMatch[1] : '',
        password: passwordMatch ? passwordMatch[1] : ''
    };
}

async function main() {
    console.log('=== Bitcoin Trade Producer Started ===');

    // Load Kafka configuration
    const kafkaProps = loadKafkaConfig();
    const saslCreds = parseSaslConfig(kafkaProps['sasl.jaas.config'] || '');

    console.log('Kafka Broker:', KAFKA_BROKER);
    console.log('Kafka Topic:', KAFKA_TOPIC);
    console.log('SASL Mechanism:', kafkaProps['sasl.mechanism'] || 'SCRAM-SHA-512');

    // Initialize Kafka client
    const kafka = new Kafka({
        clientId: 'btc-producer',
        brokers: [KAFKA_BROKER],
        ssl: true,
        sasl: {
            mechanism: (kafkaProps['sasl.mechanism'] || 'scram-sha-512').toLowerCase(),
            username: saslCreds.username,
            password: saslCreds.password
        },
        connectionTimeout: 10000,
        requestTimeout: 30000
    });

    const producer = kafka.producer();

    // Connect to Kafka
    console.log('Connecting to Kafka...');
    await producer.connect();
    console.log('Connected to Kafka successfully!');

    // Statistics
    let messageCount = 0;
    let lastLogTime = Date.now();

    // Connect to Binance WebSocket
    console.log('Connecting to Binance WebSocket...');
    const ws = new WebSocket(BINANCE_WS_URL);

    ws.on('open', () => {
        console.log('Connected to Binance WebSocket!');
        console.log('Streaming BTC/USDT trades to Kafka...\n');
    });

    ws.on('message', async (data) => {
        try {
            const trade = JSON.parse(data.toString());

            // Transform Binance trade format to our schema
            const message = {
                symbol: 'BTCUSDT',          // Normalize to BTCUSDT for consistency
                price: trade.p,             // Price
                quantity: trade.q,          // Quantity
                timestamp: trade.T,         // Trade time
                tradeId: trade.t            // Trade ID
            };

            // Send to Kafka
            await producer.send({
                topic: KAFKA_TOPIC,
                messages: [
                    {
                        key: message.symbol,
                        value: JSON.stringify(message)
                    }
                ]
            });

            messageCount++;

            // Log statistics every 10 seconds
            const now = Date.now();
            if (now - lastLogTime >= 10000) {
                console.log(`[${new Date().toISOString()}] Sent ${messageCount} trades | Last price: $${parseFloat(trade.p).toFixed(2)}`);
                lastLogTime = now;
            }

        } catch (err) {
            console.error('Error processing trade:', err.message);
        }
    });

    ws.on('error', (err) => {
        console.error('WebSocket error:', err.message);
    });

    ws.on('close', () => {
        console.log('WebSocket connection closed. Reconnecting in 5 seconds...');
        setTimeout(() => {
            main();
        }, 5000);
    });

    // Handle graceful shutdown
    process.on('SIGINT', async () => {
        console.log('\nShutting down...');
        ws.close();
        await producer.disconnect();
        console.log(`Total trades sent: ${messageCount}`);
        process.exit(0);
    });
}

// Run the producer
main().catch(err => {
    console.error('Fatal error:', err);
    process.exit(1);
});
