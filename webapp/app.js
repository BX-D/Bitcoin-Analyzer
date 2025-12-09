/**
 * Bitcoin Trend Analyzer - Serving Layer
 * Express.js web server that reads from HDFS and serves the dashboard
 */

const express = require('express');
const { exec } = require('child_process');
const path = require('path');
const util = require('util');

const execPromise = util.promisify(exec);

const app = express();
const PORT = process.argv[2] || 3024; // Use argument or default

// View engine setup
app.set('view engine', 'ejs');
app.set('views', path.join(__dirname, 'views'));
app.use(express.static(path.join(__dirname, 'public')));

// ==========================================
// CLUSTER CONNECTION CONFIGURATION
// ==========================================
const SSH_KEY_PATH = '/home/ec2-user/boxuanduan/cluster_key.pem';
const HADOOP_USER = 'hadoop';
const HADOOP_HOST = 'ec2-34-230-47-10.compute-1.amazonaws.com'; // The EMR Master Node

// HDFS paths
const HDFS_BATCH_PATH = '/user/boxuanduan/final_project/batch_output';
const HDFS_SPEED_PATH = '/user/boxuanduan/final_project/speed_output';

// Cache variables
let batchDataCache = null;
let speedDataCache = null;
let lastBatchUpdate = 0;
let lastSpeedUpdate = 0;
const CACHE_DURATION = 60000; // 1 minute cache

/**
 * Read JSON data from HDFS path via SSH Bridge
 * Replaces the local 'hdfs dfs -cat' command with a remote SSH command
 */
async function readHdfsJson(hdfsPath) {
    try {
        console.log(`Fetching data from: ${hdfsPath} on remote cluster...`);

        // Construct the SSH command
        // -o StrictHostKeyChecking=no: Prevents prompt for "Are you sure you want to connect?"
        // "hdfs dfs -cat ...": The command to run on the OTHER machine
        const cmd = `ssh -o StrictHostKeyChecking=no -i ${SSH_KEY_PATH} ${HADOOP_USER}@${HADOOP_HOST} "hdfs dfs -cat ${hdfsPath}/*.json 2>/dev/null || hdfs dfs -cat ${hdfsPath}/part-*.json 2>/dev/null"`;

        const { stdout, stderr } = await execPromise(
            cmd,
            { maxBuffer: 50 * 1024 * 1024 } // 50MB buffer
        );

        if (!stdout || stdout.trim() === '') {
            return [];
        }

        // Parse newline-delimited JSON
        const lines = stdout.trim().split('\n');
        const data = [];

        for (const line of lines) {
            if (line.trim()) {
                try {
                    data.push(JSON.parse(line));
                } catch (parseErr) {
                    // Ignore empty lines or connection warnings
                }
            }
        }

        return data;
    } catch (err) {
        console.error(`Error reading remote HDFS path ${hdfsPath}:`, err.message);
        return [];
    }
}

/**
 * Get batch layer data (with caching)
 */
async function getBatchData() {
    const now = Date.now();
    if (batchDataCache && (now - lastBatchUpdate) < CACHE_DURATION) {
        return batchDataCache;
    }

    console.log('Refreshing batch data from HDFS...');
    batchDataCache = await readHdfsJson(HDFS_BATCH_PATH);
    lastBatchUpdate = now;
    console.log(`Loaded ${batchDataCache.length} batch records`);

    return batchDataCache;
}

/**
 * Get speed layer data (with caching)
 */
async function getSpeedData() {
    const now = Date.now();
    if (speedDataCache && (now - lastSpeedUpdate) < CACHE_DURATION) {
        return speedDataCache;
    }

    console.log('Refreshing speed data from HDFS...');
    speedDataCache = await readHdfsJson(HDFS_SPEED_PATH);
    lastSpeedUpdate = now;
    console.log(`Loaded ${speedDataCache.length} speed records`);

    return speedDataCache;
}

// Routes

/**
 * Main dashboard page
 */
app.get('/', async (req, res) => {
    try {
        const batchData = await getBatchData();
        const speedData = await getSpeedData();

        // Get recent batch data for display (last 365 days)
        const recentBatch = batchData
            .sort((a, b) => new Date(b.trade_date) - new Date(a.trade_date))
            .slice(0, 365)
            .reverse();

        // Get recent speed data (last 60 minutes)
        const recentSpeed = speedData
            .sort((a, b) => new Date(b.window_end) - new Date(a.window_end))
            .slice(0, 60)
            .reverse();

        res.render('index', {
            batchData: recentBatch,
            speedData: recentSpeed,
            lastUpdate: new Date().toISOString()
        });
    } catch (err) {
        console.error('Error rendering dashboard:', err);
        res.status(500).send('Error loading dashboard');
    }
});

/**
 * API: Get batch layer data
 */
app.get('/api/batch', async (req, res) => {
    try {
        const limit = parseInt(req.query.limit) || 365;
        const data = await getBatchData();

        // Sort by date descending and limit
        const result = data
            .sort((a, b) => new Date(b.trade_date) - new Date(a.trade_date))
            .slice(0, limit)
            .reverse();

        res.json({
            success: true,
            count: result.length,
            data: result
        });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

/**
 * API: Get speed layer data
 */
app.get('/api/realtime', async (req, res) => {
    try {
        const limit = parseInt(req.query.limit) || 60;
        const data = await getSpeedData();

        // Sort by window end descending and limit
        const result = data
            .sort((a, b) => new Date(b.window_end) - new Date(a.window_end))
            .slice(0, limit)
            .reverse();

        res.json({
            success: true,
            count: result.length,
            data: result
        });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

/**
 * API: Get combined view (batch + recent real-time)
 */
app.get('/api/combined', async (req, res) => {
    try {
        const batchData = await getBatchData();
        const speedData = await getSpeedData();

        // Get latest batch summary
        const latestBatch = batchData
            .sort((a, b) => new Date(b.trade_date) - new Date(a.trade_date))[0];

        // Get latest speed data
        const latestSpeed = speedData
            .sort((a, b) => new Date(b.window_end) - new Date(a.window_end))[0];

        // Calculate combined metrics
        const combined = {
            historical: {
                lastDate: latestBatch?.trade_date,
                close: latestBatch?.close,
                ma7: latestBatch?.ma_7,
                ma30: latestBatch?.ma_30,
                volatility: latestBatch?.volatility
            },
            realtime: {
                windowEnd: latestSpeed?.window_end,
                price: latestSpeed?.close,
                avgPrice: latestSpeed?.avg_price,
                volume: latestSpeed?.volume,
                tradeCount: latestSpeed?.trade_count
            },
            totalBatchDays: batchData.length,
            totalSpeedWindows: speedData.length,
            updatedAt: new Date().toISOString()
        };

        res.json({
            success: true,
            data: combined
        });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

/**
 * API: Force refresh cache
 */
app.post('/api/refresh', async (req, res) => {
    try {
        batchDataCache = null;
        speedDataCache = null;

        const batchData = await getBatchData();
        const speedData = await getSpeedData();

        res.json({
            success: true,
            message: 'Cache refreshed',
            batchCount: batchData.length,
            speedCount: speedData.length
        });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

/**
 * Health check endpoint
 */
app.get('/health', (req, res) => {
    res.json({
        status: 'healthy',
        timestamp: new Date().toISOString(),
        cacheStatus: {
            batchCached: batchDataCache !== null,
            speedCached: speedDataCache !== null
        }
    });
});

// Start server
app.listen(PORT, '0.0.0.0', () => {
    console.log('=================================');
    console.log('  Bitcoin Trend Analyzer');
    console.log('  Serving Layer');
    console.log('=================================');
    console.log(`Server running on port ${PORT}`);
    console.log(`Dashboard: http://0.0.0.0:${PORT}`);
    console.log(`API endpoints:`);
    console.log(`  - GET /api/batch`);
    console.log(`  - GET /api/realtime`);
    console.log(`  - GET /api/combined`);
    console.log(`  - POST /api/refresh`);
    console.log('=================================');
});
