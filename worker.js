const http = require('http')
const promClient = require('prom-client')

console.log("args:", process.argv)
console.log("worker started...")

// Test metrics
promClient.collectDefaultMetrics()

const jobsProcessed = new promClient.Counter({
	name: 'worker_jobs_processed_total',
	help: 'Total jobs processed by the worker',
	labelNames: ['status'],
})

const jobDuration = new promClient.Histogram({
	name: 'worker_job_duration_seconds',
	help: 'Job processing duration in seconds',
	buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1],
})

const queueDepth = new promClient.Gauge({
	name: 'worker_queue_depth',
	help: 'Simulated number of jobs waiting in the queue',
})

const lastJobTimestamp = new promClient.Gauge({
	name: 'worker_last_job_timestamp_seconds',
	help: 'Unix timestamp of the last processed job',
})

setInterval(() => {
	console.log("working...", new Date().toISOString())
	const end = jobDuration.startTimer()
	// Simulate work: ~10% failure rate, random queue depth
	jobsProcessed.inc({ status: Math.random() < 0.1 ? 'failure' : 'success' })
	queueDepth.set(Math.floor(Math.random() * 50))
	lastJobTimestamp.set(Date.now() / 1000)
	setTimeout(end, Math.random() * 500)
}, 2000)

// Metrics server on port 9090, as declared in ops.json
http.createServer(async (req, res) => {
	if (req.url === '/metrics') {
		res.setHeader('Content-Type', promClient.register.contentType)
		res.end(await promClient.register.metrics())
		return
	}
	res.statusCode = 404
	res.end()
}).listen(9090, () => console.log('Metrics on port 9090'))
